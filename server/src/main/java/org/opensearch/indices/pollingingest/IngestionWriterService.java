/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateListener;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IngestionSource;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ConcurrentCollections;
import org.opensearch.core.index.Index;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IngestionWriter;
import org.opensearch.index.IngestionWriterFactory;

import java.io.Closeable;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Holds one {@link IngestionWriter} per write-enabled pull-based index that this node writes to. A writer is created
 * on first use and closed when its index is deleted, stops being write-enabled, or changes its source type or writer
 * params; the next write then creates a new one.
 */
public class IngestionWriterService implements ClusterStateListener, Closeable {

    private static final Logger logger = LogManager.getLogger(IngestionWriterService.class);

    /** How long a failed writer creation is remembered before a request tries again. */
    static final TimeValue CREATE_RETRY_DELAY = TimeValue.timeValueSeconds(5);

    private final Map<String, IngestionWriterFactory> factories;
    private final Supplier<ClusterState> clusterState;
    // closing can wait for pending writes, so it must not run on the cluster applier thread
    private final Executor closeExecutor;
    // keyed by index UUID, so a recreated index never gets the old index's writer
    private final Map<String, WriterHolder> writers = ConcurrentCollections.newConcurrentMap();
    private final LongSupplier nanoTime;
    private volatile boolean closed;

    /**
     * @param factories     the writer factories of the installed plugins, by source type
     * @param clusterState  the current cluster state, which writers are built from
     * @param closeExecutor runs the closing of replaced writers
     */
    public IngestionWriterService(
        Map<String, IngestionWriterFactory> factories,
        Supplier<ClusterState> clusterState,
        Executor closeExecutor
    ) {
        this(factories, clusterState, closeExecutor, System::nanoTime);
    }

    IngestionWriterService(
        Map<String, IngestionWriterFactory> factories,
        Supplier<ClusterState> clusterState,
        Executor closeExecutor,
        LongSupplier nanoTime
    ) {
        this.factories = Map.copyOf(factories);
        this.clusterState = clusterState;
        this.closeExecutor = closeExecutor;
        this.nanoTime = nanoTime;
    }

    /**
     * Returns the writer for an index, creating it on first use. The writer is built from the index's metadata in the
     * current cluster state, not from the given metadata, which may predate the index being deleted, its writes being
     * disabled or its writer settings changing.
     *
     * @param indexMetadata the index to write to
     * @return the index's writer
     * @throws IndexNotFoundException   if the index no longer exists
     * @throws IllegalArgumentException if the index is not a write-enabled pull-based index or its source has no writer
     */
    public IngestionWriter getWriter(IndexMetadata indexMetadata) {
        Index index = indexMetadata.getIndex();
        while (true) {
            IngestionWriter writer = holder(index).writer();
            if (writer != null) {
                return writer;
            }
            // a cluster change dropped the holder while its writer was being created; check the current state again
        }
    }

    /** Returns the holder for the index's current writer settings, adding it if needed. */
    private WriterHolder holder(Index index) {
        while (true) {
            if (closed) {
                throw new IllegalStateException("ingestion writer service is closed");
            }
            IndexMetadata current = clusterState.get().metadata().index(index);
            if (current == null) {
                throw new IndexNotFoundException(index);
            }
            IngestionWriterFactory factory = factory(current);
            WriterConfig config = WriterConfig.of(current);
            WriterHolder holder = writers.get(index.getUUID());
            if (holder != null && holder.config.equals(config)) {
                return holder;
            }
            // only adds the holder; the writer is created outside the map, so a slow stream never blocks other indices
            WriterHolder added = new WriterHolder(index, config, current, factory);
            holder = writers.compute(index.getUUID(), (uuid, existing) -> {
                if (closed) {
                    throw new IllegalStateException("ingestion writer service is closed");
                }
                if (existing != null && existing.config.equals(config)) {
                    return existing;
                }
                if (existing != null) {
                    closeAsync(existing);
                }
                return added;
            });
            // clusterChanged may have run between reading the state and adding the holder, and missed it, so check the
            // current state again; a change applied after this check runs clusterChanged, which then sees the holder
            IndexMetadata latest = clusterState.get().metadata().index(index);
            if (latest != null && holder.config.equals(WriterConfig.of(latest))) {
                return holder;
            }
            if (writers.remove(index.getUUID(), holder)) {
                closeAsync(holder);
            }
        }
    }

    /**
     * Checks that writes to an index can be accepted, without creating its writer.
     *
     * @param indexMetadata the index to write to
     * @throws IllegalArgumentException if the index is not a write-enabled pull-based index or its source has no writer
     */
    public void checkWritable(IndexMetadata indexMetadata) {
        factory(indexMetadata);
    }

    private IngestionWriterFactory factory(IndexMetadata indexMetadata) {
        String name = indexMetadata.getIndex().getName();
        IngestionSource source = indexMetadata.getIngestionSource();
        if (source == null) {
            throw new IllegalArgumentException("index [" + name + "] is not a pull-based index");
        }
        if (source.isWriteEnabled() == false) {
            throw new IllegalArgumentException(
                "index ["
                    + name
                    + "] does not accept writes; set ["
                    + IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey()
                    + "] to true to enable them"
            );
        }
        IngestionWriterFactory factory = factories.get(source.getType().toUpperCase(Locale.ROOT));
        if (factory == null) {
            throw new IllegalArgumentException(
                "ingestion source type [" + source.getType() + "] of index [" + name + "] does not support writes"
            );
        }
        return factory;
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (writers.isEmpty() || event.metadataChanged() == false) {
            return;
        }
        for (WriterHolder holder : writers.values()) {
            // null if the index was deleted, or recreated with a new UUID
            IndexMetadata current = event.state().metadata().index(holder.index);
            boolean valid = current != null && holder.config.equals(WriterConfig.of(current));
            if (valid == false && writers.remove(holder.index.getUUID(), holder)) {
                closeAsync(holder);
            }
        }
    }

    private void closeAsync(WriterHolder holder) {
        closeExecutor.execute(holder::close);
    }

    private static void closeQuietly(Index index, IngestionWriter writer) {
        try {
            writer.close();
        } catch (Exception e) {
            logger.warn(new ParameterizedMessage("failed to close the ingestion writer of index {}", index), e);
        }
    }

    @Override
    public void close() {
        closed = true;
        for (String uuid : writers.keySet()) {
            WriterHolder holder = writers.remove(uuid);
            if (holder != null) {
                holder.close();
            }
        }
    }

    /**
     * Holds the writer of one index for one writer config. The first request creates the writer; requests for the same
     * index wait for it, while closing only marks the holder closed, so it never waits for a creation in progress.
     */
    private final class WriterHolder {
        private final Index index;
        private final WriterConfig config;
        private final IndexMetadata indexMetadata;
        private final IngestionWriterFactory factory;
        private final Object creating = new Object();
        private volatile IngestionWriter writer;
        // guarded by this
        private boolean closed;
        // the last failed creation, so requests right after it fail fast instead of each waiting for the stream
        private CreateFailure failure;

        WriterHolder(Index index, WriterConfig config, IndexMetadata indexMetadata, IngestionWriterFactory factory) {
            this.index = index;
            this.config = config;
            this.indexMetadata = indexMetadata;
            this.factory = factory;
        }

        /** Returns the writer, creating it on first use, or {@code null} if the holder was closed. */
        IngestionWriter writer() {
            IngestionWriter current = writer;
            if (current != null) {
                return current;
            }
            synchronized (creating) {
                synchronized (this) {
                    if (closed || writer != null) {
                        return writer;
                    }
                    if (failure != null && nanoTime.getAsLong() - failure.atNanos < CREATE_RETRY_DELAY.nanos()) {
                        throw failure.exception;
                    }
                }
                IngestionWriter created;
                try {
                    created = factory.createWriter(indexMetadata);
                } catch (RuntimeException e) {
                    synchronized (this) {
                        failure = new CreateFailure(e, nanoTime.getAsLong());
                    }
                    throw e;
                }
                synchronized (this) {
                    if (closed == false) {
                        writer = created;
                        failure = null;
                        return created;
                    }
                }
                // closed while the writer was being created; it has no pending writes, so closing it is quick
                closeQuietly(index, created);
                return null;
            }
        }

        void close() {
            IngestionWriter toClose;
            synchronized (this) {
                closed = true;
                toClose = writer;
                writer = null;
            }
            if (toClose != null) {
                closeQuietly(index, toClose);
            }
        }
    }

    private record CreateFailure(RuntimeException exception, long atNanos) {
    }

    /** What a writer is built from: a change to any of these needs a new writer. */
    private record WriterConfig(String type, boolean writeEnabled, Map<String, Object> writerParams) {

        static WriterConfig of(IndexMetadata indexMetadata) {
            IngestionSource source = indexMetadata.getIngestionSource();
            if (source == null) {
                return new WriterConfig(null, false, Map.of());
            }
            return new WriterConfig(source.getType().toUpperCase(Locale.ROOT), source.isWriteEnabled(), source.getWriterParams());
        }
    }
}
