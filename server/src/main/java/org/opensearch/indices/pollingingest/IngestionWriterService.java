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
    private final Map<String, IndexWriter> writers = ConcurrentCollections.newConcurrentMap();
    // the last failed creation per index UUID, so requests right after it fail fast instead of each waiting for the stream
    private final Map<String, CreateFailure> failures = ConcurrentCollections.newConcurrentMap();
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
        // most writes find a cached writer for the current settings, without taking the lock compute holds per index
        IndexWriter cached = writers.get(index.getUUID());
        if (cached != null && closed == false) {
            IndexMetadata current = clusterState.get().metadata().index(index);
            if (current != null && current.getIngestionSource() != null && cached.config.sameWriter(WriterConfig.of(current))) {
                return cached.writer;
            }
        }
        IndexWriter result = writers.compute(index.getUUID(), (uuid, existing) -> {
            if (closed) {
                throw new IllegalStateException("ingestion writer service is closed");
            }
            IndexMetadata current = clusterState.get().metadata().index(index);
            if (current == null) {
                throw new IndexNotFoundException(index);
            }
            IngestionWriterFactory factory = factory(current);
            WriterConfig config = WriterConfig.of(current);
            if (existing != null && existing.config.sameWriter(config)) {
                return existing;
            }
            CreateFailure failure = failures.get(uuid);
            if (failure != null
                && failure.config.sameWriter(config)
                && nanoTime.getAsLong() - failure.atNanos < CREATE_RETRY_DELAY.nanos()) {
                throw failure.exception;
            }
            // a failed creation caches no writer; requests within the retry delay get the same error
            IndexWriter created;
            try {
                created = new IndexWriter(index, config, factory.createWriter(current));
            } catch (RuntimeException e) {
                failures.put(uuid, new CreateFailure(index, config, e, nanoTime.getAsLong()));
                throw e;
            }
            failures.remove(uuid);
            if (existing != null) {
                closeAsync(existing);
            }
            return created;
        });
        // clusterChanged may have run while compute was creating the writer and missed it, so check against the current
        // state again; a change applied after this check runs clusterChanged, which then sees the writer
        IndexMetadata current = clusterState.get().metadata().index(index);
        if (current == null || result.config.sameWriter(WriterConfig.of(current)) == false) {
            if (writers.remove(index.getUUID(), result)) {
                closeAsync(result);
            }
            if (current == null) {
                throw new IndexNotFoundException(index);
            }
            // throws if the index no longer accepts writes; otherwise build a writer for its new settings
            factory(current);
            return getWriter(indexMetadata);
        }
        return result.writer;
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
        if ((writers.isEmpty() && failures.isEmpty()) || event.metadataChanged() == false) {
            return;
        }
        failures.values().removeIf(failure -> event.state().metadata().index(failure.index) == null);
        for (IndexWriter indexWriter : writers.values()) {
            // null if the index was deleted, or recreated with a new UUID
            IndexMetadata current = event.state().metadata().index(indexWriter.index);
            boolean valid = current != null && indexWriter.config.sameWriter(WriterConfig.of(current));
            if (valid == false && writers.remove(indexWriter.index.getUUID(), indexWriter)) {
                closeAsync(indexWriter);
            }
        }
    }

    private void closeAsync(IndexWriter indexWriter) {
        closeExecutor.execute(() -> closeQuietly(indexWriter));
    }

    private static void closeQuietly(IndexWriter indexWriter) {
        try {
            indexWriter.writer.close();
        } catch (Exception e) {
            logger.warn(new ParameterizedMessage("failed to close the ingestion writer of index {}", indexWriter.index), e);
        }
    }

    @Override
    public void close() {
        closed = true;
        for (String uuid : writers.keySet()) {
            IndexWriter indexWriter = writers.remove(uuid);
            if (indexWriter != null) {
                closeQuietly(indexWriter);
            }
        }
    }

    private record IndexWriter(Index index, WriterConfig config, IngestionWriter writer) {
    }

    private record CreateFailure(Index index, WriterConfig config, RuntimeException exception, long atNanos) {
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

        boolean sameWriter(WriterConfig other) {
            return writeEnabled == other.writeEnabled && type.equals(other.type) && writerParams.equals(other.writerParams);
        }
    }
}
