/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.action.ActionRunnable;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.node.remotestore.RemoteStoreNodeAttribute;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Reclaims the remote segment and translog data of deleted remote-store indexes.
 * <p>
 * With pinned timestamps enabled, the normal cleanup of a deleted index always keeps its newest commit and last translog generation,
 * and nothing runs cleanup for that index again. This service writes a {@link DeletedIndexMarker} for every delete of a remote-store
 * index, before the delete is applied. The marker records everything needed to find and safely reclaim the index's remote data later,
 * after the index has left the cluster state.
 * <p>
 * All log lines start with {@value #LOG_PREFIX} so the whole lifecycle of a marker can be found with one search.
 *
 * @opensearch.internal
 */
public class DeletedIndexRemoteCleanupService {

    private static final Logger logger = LogManager.getLogger(DeletedIndexRemoteCleanupService.class);

    static final String LOG_PREFIX = "[deleted-index-cleanup]";

    /**
     * Enables writing markers when remote-store indexes are deleted. Disabled by default: while disabled no marker is written, so deletes
     * behave exactly as before.
     */
    public static final Setting<Boolean> ENABLED_SETTING = Setting.boolSetting(
        "cluster.remote_store.deleted_index_cleanup.enabled",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * How long a marker is kept for an index that is still in the cluster, i.e. whose delete did not complete. Within the grace period
     * the index may still be on its way out of the cluster state; after it the delete is considered failed and only the marker is
     * removed.
     */
    public static final Setting<TimeValue> GRACE_PERIOD_SETTING = Setting.positiveTimeSetting(
        "cluster.remote_store.deleted_index_cleanup.grace_period",
        TimeValue.timeValueHours(1),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private final ClusterService clusterService;
    private final RepositoriesService repositoriesService;
    private final ThreadPool threadPool;
    private final NamedXContentRegistry namedXContentRegistry;
    private final LongSupplier currentTimeMillis;

    private volatile boolean enabled;
    private volatile TimeValue gracePeriod;

    @Inject
    public DeletedIndexRemoteCleanupService(
        ClusterService clusterService,
        RepositoriesService repositoriesService,
        ThreadPool threadPool,
        NamedXContentRegistry namedXContentRegistry
    ) {
        this(clusterService, repositoriesService, threadPool, namedXContentRegistry, System::currentTimeMillis);
    }

    DeletedIndexRemoteCleanupService(
        ClusterService clusterService,
        RepositoriesService repositoriesService,
        ThreadPool threadPool,
        NamedXContentRegistry namedXContentRegistry,
        LongSupplier currentTimeMillis
    ) {
        this.clusterService = clusterService;
        this.repositoriesService = repositoriesService;
        this.threadPool = threadPool;
        this.namedXContentRegistry = namedXContentRegistry;
        this.currentTimeMillis = currentTimeMillis;
        this.enabled = ENABLED_SETTING.get(clusterService.getSettings());
        this.gracePeriod = GRACE_PERIOD_SETTING.get(clusterService.getSettings());
        clusterService.getClusterSettings().addSettingsUpdateConsumer(ENABLED_SETTING, this::setEnabled);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(GRACE_PERIOD_SETTING, this::setGracePeriod);
        logger.info("{} initialized: enabled [{}], grace period [{}]", LOG_PREFIX, enabled, gracePeriod);
    }

    public boolean isEnabled() {
        return enabled;
    }

    private void setEnabled(boolean enabled) {
        logger.info("{} [{}] changed from [{}] to [{}]", LOG_PREFIX, ENABLED_SETTING.getKey(), this.enabled, enabled);
        this.enabled = enabled;
    }

    private void setGracePeriod(TimeValue gracePeriod) {
        logger.info("{} [{}] changed from [{}] to [{}]", LOG_PREFIX, GRACE_PERIOD_SETTING.getKey(), this.gracePeriod, gracePeriod);
        this.gracePeriod = gracePeriod;
    }

    /**
     * Whether a delete of this index must be recorded with a marker: a delete of a remote-store index while pinned timestamps are
     * enabled. Without pinned timestamps the normal delete already removes all remote data.
     */
    boolean requiresMarker(IndexMetadata indexMetadata) {
        final String reason = noMarkerReason(indexMetadata);
        if (reason != null) {
            logger.debug(
                "{} no marker needed for index [{}] uuid [{}]: {}",
                LOG_PREFIX,
                indexMetadata.getIndex().getName(),
                indexMetadata.getIndexUUID(),
                reason
            );
            return false;
        }
        return true;
    }

    /** Why a delete of this index needs no marker, or {@code null} if it needs one. */
    @Nullable
    private String noMarkerReason(IndexMetadata indexMetadata) {
        if (enabled == false) {
            return "feature disabled";
        }
        if (RemoteStoreSettings.isPinnedTimestampsEnabled() == false) {
            return "pinned timestamps disabled";
        }
        if (indexMetadata.getSettings().getAsBoolean(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, false) == false) {
            return "not a remote-store index";
        }
        if (segmentRepositoryName(indexMetadata) == null) {
            return "no remote segment repository";
        }
        return null;
    }

    /**
     * Writes a marker for each index that requires one, off the calling thread, then completes the listener. The listener fails if any
     * marker could not be written, so the delete is not applied without its marker.
     * <p>
     * The marker is written before the delete, not after: once the index has left the cluster state its metadata is gone, and a crash
     * between the delete and the marker write would leak the remote data with no record of it. A marker for a delete that then fails is
     * harmless: the sweep finds the index still present and removes only the marker after the grace period.
     *
     * @param state cluster state the indices are resolved against
     * @param indices indices about to be deleted
     * @param deleteTimeout longest time the delete may take to be applied after this call
     * @param listener completed once every marker is written
     */
    public void writeMarkersBeforeDelete(
        ClusterState state,
        Collection<Index> indices,
        TimeValue deleteTimeout,
        ActionListener<Void> listener
    ) {
        final List<IndexMetadata> targets = new ArrayList<>();
        for (Index index : indices) {
            final IndexMetadata indexMetadata = state.metadata().index(index);
            if (indexMetadata != null && requiresMarker(indexMetadata)) {
                targets.add(indexMetadata);
            }
        }
        if (targets.isEmpty()) {
            listener.onResponse(null);
            return;
        }
        final String clusterName = state.getClusterName().value();
        final long timeoutMillis = deleteTimeout == null ? 0 : Math.max(0, deleteTimeout.millis());
        // Writing to remote storage blocks, so it must not run on the thread that handles the delete request.
        threadPool.generic().execute(ActionRunnable.run(listener, () -> {
            final long now = currentTimeMillis.getAsLong();
            for (IndexMetadata indexMetadata : targets) {
                final DeletedIndexMarker marker = new DeletedIndexMarker(clusterName, now, timeoutMillis, false, indexMetadata);
                final long startNanos = System.nanoTime();
                try {
                    final BlobStoreRepository repository = blobStoreRepository(segmentRepositoryName(indexMetadata));
                    DeletedIndexMarker.FORMAT.write(
                        marker,
                        markerContainer(repository, clusterName),
                        marker.indexUUID(),
                        repository.getCompressor()
                    );
                } catch (Exception e) {
                    logger.error(
                        () -> new ParameterizedMessage(
                            "{} failed to write marker for index [{}] uuid [{}] cluster [{}]; the delete will be rejected",
                            LOG_PREFIX,
                            marker.indexName(),
                            marker.indexUUID(),
                            clusterName
                        ),
                        e
                    );
                    throw e;
                }
                logger.info(
                    "{} wrote marker for deleted index [{}] uuid [{}] cluster [{}] shards [{}] last primary term [{}] in [{}ms]",
                    LOG_PREFIX,
                    marker.indexName(),
                    marker.indexUUID(),
                    clusterName,
                    marker.shardCount(),
                    marker.lastPrimaryTerm(),
                    TimeValue.nsecToMSec(System.nanoTime() - startNanos)
                );
            }
        }));
    }

    /**
     * Lists and reads every marker of a cluster, sorted by delete time. Unreadable markers are logged and left out.
     *
     * @param clusterName cluster whose markers are listed
     */
    public List<DeletedIndexMarker> listMarkers(String clusterName) throws IOException {
        final BlobContainer container = markerContainer(blobStoreRepository(localSegmentRepositoryName()), clusterName);
        final List<DeletedIndexMarker> markers = new ArrayList<>();
        for (String blobName : container.listBlobs().keySet()) {
            readMarker(container, blobName).ifPresent(markers::add);
        }
        markers.sort(Comparator.comparingLong(DeletedIndexMarker::deleteTime));
        logger.debug("{} listed [{}] markers for cluster [{}]", LOG_PREFIX, markers.size(), clusterName);
        return markers;
    }

    /** Reads the marker of one index, if present and readable. */
    public Optional<DeletedIndexMarker> readMarker(String clusterName, String indexUUID) throws IOException {
        return readMarker(markerContainer(blobStoreRepository(localSegmentRepositoryName()), clusterName), indexUUID);
    }

    private Optional<DeletedIndexMarker> readMarker(BlobContainer container, String blobName) {
        try {
            return Optional.of(DeletedIndexMarker.FORMAT.read(container, blobName, namedXContentRegistry));
        } catch (NoSuchFileException e) {
            // deleted by a concurrent sweep between listing and reading
            return Optional.empty();
        } catch (Exception e) {
            logger.warn(new ParameterizedMessage("{} failed to read marker [{}]", LOG_PREFIX, blobName), e);
            return Optional.empty();
        }
    }

    /**
     * Name of this node's remote segment repository. Markers are always read from it, because a marker is written to the segment
     * repository of its index and all indexes of a cluster share the node's segment repository.
     */
    private String localSegmentRepositoryName() {
        final String repository = RemoteStoreNodeAttribute.getRemoteStoreSegmentRepo(clusterService.getSettings());
        if (repository == null) {
            throw new IllegalStateException("remote segment store repository is not configured on this node");
        }
        return repository;
    }

    private static String segmentRepositoryName(IndexMetadata indexMetadata) {
        return IndexMetadata.INDEX_REMOTE_SEGMENT_STORE_REPOSITORY_SETTING.get(indexMetadata.getSettings());
    }

    private BlobStoreRepository blobStoreRepository(String name) {
        final Repository repository = repositoriesService.repository(name);
        if (repository instanceof BlobStoreRepository == false) {
            throw new IllegalStateException("repository [" + name + "] is not a blob store repository");
        }
        return (BlobStoreRepository) repository;
    }

    /** Container holding the markers of one cluster: {@code <base-path>/pending-remote-cleanup/<cluster-name>/}. */
    static BlobContainer markerContainer(BlobStoreRepository repository, String clusterName) {
        final BlobPath path = repository.basePath().add(DeletedIndexMarker.MARKER_DIRECTORY).add(clusterName);
        return repository.blobStore().blobContainer(path);
    }
}
