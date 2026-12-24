/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.remote.RemoteStoreEnums;

/**
 * Settings for remote store
 *
 * @opensearch.api
 */
@PublicApi(since = "2.14.0")
public class RemoteStoreSettings {
    private static final int MIN_CLUSTER_REMOTE_MAX_TRANSLOG_READERS = 100;
    private static final int MIN_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD = 100;
    private static final int MAX_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD = 100000;
    private static final int DEFAULT_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD = 1000;

    /**
     * Used to specify the default translog buffer interval for remote store backed indexes.
     */
    public static final Setting<TimeValue> CLUSTER_REMOTE_TRANSLOG_BUFFER_INTERVAL_SETTING = Setting.timeSetting(
        "cluster.remote_store.translog.buffer_interval",
        IndexSettings.DEFAULT_REMOTE_TRANSLOG_BUFFER_INTERVAL,
        IndexSettings.MINIMUM_REMOTE_TRANSLOG_BUFFER_INTERVAL,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls minimum number of metadata files to keep in remote segment store.
     * {@code value < 1} will disable deletion of stale segment metadata files.
     */
    public static final Setting<Integer> CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING = Setting.intSetting(
        "cluster.remote_store.index.segment_metadata.retention.max_count",
        10,
        -1,
        v -> {
            if (v == 0) {
                throw new IllegalArgumentException(
                    "Value 0 is not allowed for this setting as it would delete all the data from remote segment store"
                );
            }
        },
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls timeout value while uploading translog and checkpoint files to remote translog
     */
    public static final Setting<TimeValue> CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING = Setting.timeSetting(
        "cluster.remote_store.translog.transfer_timeout",
        TimeValue.timeValueSeconds(30),
        TimeValue.timeValueSeconds(30),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * This setting is used to set the remote store blob store path type strategy. This setting is effective only for
     * remote store enabled cluster.
     */
    @ExperimentalApi
    public static final Setting<RemoteStoreEnums.PathType> CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING = new Setting<>(
        "cluster.remote_store.index.path.type",
        RemoteStoreEnums.PathType.HASHED_PREFIX.toString(),
        RemoteStoreEnums.PathType::parseString,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * This setting is used to disable uploading translog.ckp file as metadata to translog.tlog. This setting is effective only for
     * repositories that supports metadata read and write with metadata and is applicable for only remote store enabled clusters.
     */
    @ExperimentalApi
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_TRANSLOG_METADATA = Setting.boolSetting(
        "cluster.remote_store.index.translog.translog_metadata",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * This setting is used to set the remote store blob store path hash algorithm strategy. This setting is effective only for
     * remote store enabled cluster. This setting will come to effect if the {@link #CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING}
     * is either {@code HASHED_PREFIX} or {@code HASHED_INFIX}.
     */
    @ExperimentalApi
    public static final Setting<RemoteStoreEnums.PathHashAlgorithm> CLUSTER_REMOTE_STORE_PATH_HASH_ALGORITHM_SETTING = new Setting<>(
        "cluster.remote_store.index.path.hash_algorithm",
        RemoteStoreEnums.PathHashAlgorithm.FNV_1A_COMPOSITE_1.toString(),
        RemoteStoreEnums.PathHashAlgorithm::parseString,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls the maximum referenced remote translog files. If breached the shard will be flushed.
     */
    public static final Setting<Integer> CLUSTER_REMOTE_MAX_TRANSLOG_READERS = Setting.intSetting(
        "cluster.remote_store.translog.max_readers",
        1000,
        -1,
        v -> {
            if (v != -1 && v < MIN_CLUSTER_REMOTE_MAX_TRANSLOG_READERS) {
                throw new IllegalArgumentException("Cannot set value lower than " + MIN_CLUSTER_REMOTE_MAX_TRANSLOG_READERS);
            }
        },
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Controls timeout value while uploading segment files to remote segment store
     */
    public static final Setting<TimeValue> CLUSTER_REMOTE_SEGMENT_TRANSFER_TIMEOUT_SETTING = Setting.timeSetting(
        "cluster.remote_store.segment.transfer_timeout",
        TimeValue.timeValueMinutes(30),
        TimeValue.timeValueMinutes(10),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls pinned timestamp feature enablement
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED = Setting.boolSetting(
        "cluster.remote_store.pinned_timestamps.enabled",
        false,
        Setting.Property.NodeScope
    );

    /**
     * Controls pinned timestamp scheduler interval
     */
    public static final Setting<TimeValue> CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_SCHEDULER_INTERVAL = Setting.timeSetting(
        "cluster.remote_store.pinned_timestamps.scheduler_interval",
        TimeValue.timeValueMinutes(3),
        TimeValue.timeValueMinutes(1),
        Setting.Property.NodeScope
    );

    /**
     * Controls allowed timestamp values to be pinned from past
     */
    public static final Setting<TimeValue> CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_LOOKBACK_INTERVAL = Setting.timeSetting(
        "cluster.remote_store.pinned_timestamps.lookback_interval",
        TimeValue.timeValueMinutes(1),
        TimeValue.timeValueMinutes(1),
        TimeValue.timeValueMinutes(5),
        Setting.Property.NodeScope
    );

    /**
     * Controls the fixed prefix for the translog path on remote store.
     */
    public static final Setting<String> CLUSTER_REMOTE_STORE_TRANSLOG_PATH_PREFIX = Setting.simpleString(
        "cluster.remote_store.translog.path.prefix",
        "",
        Property.NodeScope,
        Property.Final
    );

    /**
     * Dynamic cluster-level default for {@code index.remote_store.fencing.enabled}. Applied to
     * remote-store-backed indices <b>at creation time only</b>: the per-index setting is final, because the fence is
     * the primary's write witness and toggling it on a live index would leave a window in which a stale primary is
     * checked against neither the fence nor the replicas. Flipping this setting therefore affects only indices created
     * afterwards; an explicit {@code index.remote_store.fencing.enabled} in the create request always wins.
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_FENCING_ENABLED = Setting.boolSetting(
        "cluster.remote_store.fencing.enabled",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Dynamic cluster-level switch that sizes a new remote-store-backed, segment-replicated index by the data-node
     * count rather than by the fixed {@code index.number_of_shards} default. The count is
     * {@code min(joined data-role nodes, cluster.routing.allocation.load_awareness.provisioned_capacity)}, the
     * capacity being ignored while unset. When enabled and the request leaves {@code index.number_of_shards} unset,
     * the index gets one primary per data node. In both the implicit and the explicit shard-count case,
     * {@code index.routing.allocation.total_primary_shards_per_node} is stamped to
     * {@code ceil(number_of_shards / data_nodes)} unless the request or template sets it, so primaries spread evenly
     * across the fleet. Resize targets and warm (remote-capable) indices are left untouched. Applied at creation time
     * only; an explicit value in the create request or template always wins.
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_NODE_AWARE_SHARDING_ENABLED = Setting.boolSetting(
        "cluster.remote_store.index.node_aware_sharding.enabled",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls the threshold for the number of segments uploaded to remote store map.
     * When the map size exceeds this threshold, stale segment cleanup is triggered even without a flush/commit.
     * {@code -1} disables threshold-based cleanup.
     */
    public static final Setting<Integer> CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING = Setting.intSetting(
        "cluster.remote_store.uploaded_segments_cleanup_threshold",
        DEFAULT_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD,
        -1,
        v -> {
            if (v != -1 && (v < MIN_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD || v > MAX_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD)) {
                throw new IllegalArgumentException(
                    "Value must be -1 or between "
                        + MIN_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD
                        + " and "
                        + MAX_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD
                );
            }
        },
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls the fixed prefix for the segments path on remote store.
     */
    public static final Setting<String> CLUSTER_REMOTE_STORE_SEGMENTS_PATH_PREFIX = Setting.simpleString(
        "cluster.remote_store.segments.path.prefix",
        "",
        Property.NodeScope,
        Property.Final
    );

    /**
     * Cluster-wide switch for the periodic flush condition driven by uncommitted segment bytes on remote-store shards,
     * disabled by default. There is deliberately no per-index counterpart: enablement is an operational decision about
     * the whole cluster, and only the threshold
     * ({@code index.remote_store.flush_on_uncommitted_segments.threshold_size}, see
     * {@link #CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE}) is worth tuning per index. Unlike
     * {@link #CLUSTER_REMOTE_STORE_FENCING_ENABLED} this is resolved live rather than stamped at index creation, so
     * flipping it takes effect on every remote-store index immediately, in both directions.
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED = Setting.boolSetting(
        "cluster.remote_store.flush_on_uncommitted_segments.enabled",
        // opt-in, so that enabling it is a deliberate operator decision on a cluster which is actually affected by the
        // suppressed translog-size flush
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Dynamic cluster-level default for {@code index.remote_store.flush_on_uncommitted_segments.threshold_size},
     * resolved live in the same way as {@link #CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED}. An
     * explicit {@code index.remote_store.flush_on_uncommitted_segments.threshold_size} always wins.
     */
    public static final Setting<ByteSizeValue> CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE = Setting.byteSizeSetting(
        "cluster.remote_store.flush_on_uncommitted_segments.threshold_size",
        IndexSettings.DEFAULT_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE,
        IndexSettings.MINIMUM_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE,
        new ByteSizeValue(Long.MAX_VALUE, ByteSizeUnit.BYTES),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * When enabled, remote-store cleanup tasks that snapshot deletion submits to the {@code remote_purge} thread pool
     * for shards of already-deleted indices are coalesced: at most one such task per shard is kept queued at a time.
     * Each snapshot deletion otherwise re-submits the same per-shard cleanup for every deleted index the snapshot
     * still references, which on high-churn clusters lets the queue grow without bound and exhaust the
     * cluster-manager heap. Coalescing is safe because the task recomputes which blobs are unreferenced at run time.
     * Cleanup for an index that is no longer referenced by any snapshot (force clean) is never coalesced.
     * <p>
     * This setting only controls whether duplicate submissions are skipped. Building the translog transfer manager
     * when the task runs rather than when it is queued, holding a shard's cleanup marks until its asynchronous
     * deletes have finished, and submitting force clean once per index per deletion request are not affected by it.
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_COALESCE_ENABLED = Setting.boolSetting(
        "cluster.remote_store.snapshot_cleanup.coalesce.enabled",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Whether the remote segment cleanup of a deleted index lists the metadata files page by page, where the repository supports it.
     * When false, it lists them all at once. Read when each cleanup task starts.
     */
    public static final Setting<Boolean> CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_PAGED_LISTING_ENABLED = Setting.boolSetting(
        "cluster.remote_store.snapshot_cleanup.paged_listing.enabled",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Controls the ServerSideEncryption Settings.
     */
    public static final Setting<Boolean> CLUSTER_SERVER_SIDE_ENCRYPTION_ENABLED = Setting.boolSetting(
        "cluster.remote_store.server_side_encryption",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private volatile TimeValue clusterRemoteTranslogBufferInterval;
    private volatile int minRemoteSegmentMetadataFiles;
    private volatile TimeValue clusterRemoteTranslogTransferTimeout;
    private volatile TimeValue clusterRemoteSegmentTransferTimeout;
    private volatile RemoteStoreEnums.PathType pathType;
    private volatile RemoteStoreEnums.PathHashAlgorithm pathHashAlgorithm;
    private volatile int maxRemoteTranslogReaders;
    private volatile boolean isClusterServerSideEncryptionRepoEnabled;
    private volatile boolean isTranslogMetadataEnabled;
    private static volatile boolean isPinnedTimestampsEnabled;
    private static volatile TimeValue pinnedTimestampsSchedulerInterval;
    private static volatile TimeValue pinnedTimestampsLookbackInterval;
    /** Seeded once from the node settings, then updated by cluster settings; later RemoteStoreSettings objects must not reset it. */
    private static volatile Boolean snapshotCleanupPagedListingEnabled;
    private final String translogPathFixedPrefix;
    private final String segmentsPathFixedPrefix;
    private volatile int uploadedSegmentsCleanupThreshold;
    private volatile boolean flushOnUncommittedSegmentsEnabled;
    private volatile boolean snapshotCleanupCoalesceEnabled;
    private volatile ByteSizeValue flushOnUncommittedSegmentsThresholdSize;

    public RemoteStoreSettings(Settings settings, ClusterSettings clusterSettings) {
        clusterRemoteTranslogBufferInterval = CLUSTER_REMOTE_TRANSLOG_BUFFER_INTERVAL_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_TRANSLOG_BUFFER_INTERVAL_SETTING,
            this::setClusterRemoteTranslogBufferInterval
        );

        minRemoteSegmentMetadataFiles = CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING,
            this::setMinRemoteSegmentMetadataFiles
        );

        clusterRemoteTranslogTransferTimeout = CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING,
            this::setClusterRemoteTranslogTransferTimeout
        );

        pathType = clusterSettings.get(CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING, this::setPathType);

        isTranslogMetadataEnabled = clusterSettings.get(CLUSTER_REMOTE_STORE_TRANSLOG_METADATA);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_REMOTE_STORE_TRANSLOG_METADATA, this::setTranslogMetadataEnabled);

        pathHashAlgorithm = clusterSettings.get(CLUSTER_REMOTE_STORE_PATH_HASH_ALGORITHM_SETTING);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_REMOTE_STORE_PATH_HASH_ALGORITHM_SETTING, this::setPathHashAlgorithm);

        maxRemoteTranslogReaders = CLUSTER_REMOTE_MAX_TRANSLOG_READERS.get(settings);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_REMOTE_MAX_TRANSLOG_READERS, this::setMaxRemoteTranslogReaders);

        clusterRemoteSegmentTransferTimeout = CLUSTER_REMOTE_SEGMENT_TRANSFER_TIMEOUT_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_SEGMENT_TRANSFER_TIMEOUT_SETTING,
            this::setClusterRemoteSegmentTransferTimeout
        );

        isClusterServerSideEncryptionRepoEnabled = CLUSTER_SERVER_SIDE_ENCRYPTION_ENABLED.get(settings);
        clusterSettings.addSettingsUpdateConsumer(CLUSTER_SERVER_SIDE_ENCRYPTION_ENABLED, this::setClusterServerSideEncryptionEnabled);

        pinnedTimestampsSchedulerInterval = CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_SCHEDULER_INTERVAL.get(settings);
        pinnedTimestampsLookbackInterval = CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_LOOKBACK_INTERVAL.get(settings);
        isPinnedTimestampsEnabled = CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.get(settings);

        translogPathFixedPrefix = CLUSTER_REMOTE_STORE_TRANSLOG_PATH_PREFIX.get(settings);
        segmentsPathFixedPrefix = CLUSTER_REMOTE_STORE_SEGMENTS_PATH_PREFIX.get(settings);

        uploadedSegmentsCleanupThreshold = CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING,
            this::setUploadedSegmentsCleanupThreshold
        );

        snapshotCleanupCoalesceEnabled = CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_COALESCE_ENABLED.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_COALESCE_ENABLED,
            this::setSnapshotCleanupCoalesceEnabled
        );

        if (snapshotCleanupPagedListingEnabled == null) {
            snapshotCleanupPagedListingEnabled = CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_PAGED_LISTING_ENABLED.get(settings);
        }
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_PAGED_LISTING_ENABLED,
            RemoteStoreSettings::setSnapshotCleanupPagedListingEnabled
        );

        flushOnUncommittedSegmentsEnabled = CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED,
            this::setFlushOnUncommittedSegmentsEnabled
        );

        flushOnUncommittedSegmentsThresholdSize = CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.get(settings);
        clusterSettings.addSettingsUpdateConsumer(
            CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE,
            this::setFlushOnUncommittedSegmentsThresholdSize
        );
    }

    public TimeValue getClusterRemoteTranslogBufferInterval() {
        return clusterRemoteTranslogBufferInterval;
    }

    private void setClusterRemoteTranslogBufferInterval(TimeValue clusterRemoteTranslogBufferInterval) {
        this.clusterRemoteTranslogBufferInterval = clusterRemoteTranslogBufferInterval;
    }

    private void setMinRemoteSegmentMetadataFiles(int minRemoteSegmentMetadataFiles) {
        this.minRemoteSegmentMetadataFiles = minRemoteSegmentMetadataFiles;
    }

    public int getMinRemoteSegmentMetadataFiles() {
        return this.minRemoteSegmentMetadataFiles;
    }

    public TimeValue getClusterRemoteTranslogTransferTimeout() {
        return clusterRemoteTranslogTransferTimeout;
    }

    public TimeValue getClusterRemoteSegmentTransferTimeout() {
        return clusterRemoteSegmentTransferTimeout;
    }

    private void setClusterRemoteTranslogTransferTimeout(TimeValue clusterRemoteTranslogTransferTimeout) {
        this.clusterRemoteTranslogTransferTimeout = clusterRemoteTranslogTransferTimeout;
    }

    private void setClusterRemoteSegmentTransferTimeout(TimeValue clusterRemoteSegmentTransferTimeout) {
        this.clusterRemoteSegmentTransferTimeout = clusterRemoteSegmentTransferTimeout;
    }

    @ExperimentalApi
    public RemoteStoreEnums.PathType getPathType() {
        return pathType;
    }

    @ExperimentalApi
    public RemoteStoreEnums.PathHashAlgorithm getPathHashAlgorithm() {
        return pathHashAlgorithm;
    }

    private void setPathType(RemoteStoreEnums.PathType pathType) {
        this.pathType = pathType;
    }

    private void setTranslogMetadataEnabled(boolean isTranslogMetadataEnabled) {
        this.isTranslogMetadataEnabled = isTranslogMetadataEnabled;
    }

    public boolean isTranslogMetadataEnabled() {
        return isTranslogMetadataEnabled;
    }

    private void setPathHashAlgorithm(RemoteStoreEnums.PathHashAlgorithm pathHashAlgorithm) {
        this.pathHashAlgorithm = pathHashAlgorithm;
    }

    public int getMaxRemoteTranslogReaders() {
        return maxRemoteTranslogReaders;
    }

    private void setMaxRemoteTranslogReaders(int maxRemoteTranslogReaders) {
        this.maxRemoteTranslogReaders = maxRemoteTranslogReaders;
    }

    public boolean isClusterServerSideEncryptionEnabled() {
        return isClusterServerSideEncryptionRepoEnabled;
    }

    private void setClusterServerSideEncryptionEnabled(boolean clusterServerSideEncryptionEnabled) {
        isClusterServerSideEncryptionRepoEnabled = clusterServerSideEncryptionEnabled;
    }

    public static TimeValue getPinnedTimestampsSchedulerInterval() {
        return pinnedTimestampsSchedulerInterval;
    }

    public static TimeValue getPinnedTimestampsLookbackInterval() {
        return pinnedTimestampsLookbackInterval;
    }

    // Visible for testing
    public static void setPinnedTimestampsLookbackInterval(TimeValue pinnedTimestampsLookbackInterval) {
        RemoteStoreSettings.pinnedTimestampsLookbackInterval = pinnedTimestampsLookbackInterval;
    }

    public static boolean isPinnedTimestampsEnabled() {
        return isPinnedTimestampsEnabled;
    }

    public String getTranslogPathFixedPrefix() {
        return translogPathFixedPrefix;
    }

    public String getSegmentsPathFixedPrefix() {
        return segmentsPathFixedPrefix;
    }

    public int getUploadedSegmentsCleanupThreshold() {
        return uploadedSegmentsCleanupThreshold;
    }

    private void setUploadedSegmentsCleanupThreshold(int uploadedSegmentsCleanupThreshold) {
        this.uploadedSegmentsCleanupThreshold = uploadedSegmentsCleanupThreshold;
    }

    public boolean isSnapshotCleanupCoalesceEnabled() {
        return snapshotCleanupCoalesceEnabled;
    }

    private void setSnapshotCleanupCoalesceEnabled(boolean snapshotCleanupCoalesceEnabled) {
        this.snapshotCleanupCoalesceEnabled = snapshotCleanupCoalesceEnabled;
    }

    public static boolean isSnapshotCleanupPagedListingEnabled() {
        return Boolean.TRUE.equals(snapshotCleanupPagedListingEnabled);
    }

    private static void setSnapshotCleanupPagedListingEnabled(boolean snapshotCleanupPagedListingEnabled) {
        RemoteStoreSettings.snapshotCleanupPagedListingEnabled = snapshotCleanupPagedListingEnabled;
    }

    public boolean isFlushOnUncommittedSegmentsEnabled() {
        return flushOnUncommittedSegmentsEnabled;
    }

    private void setFlushOnUncommittedSegmentsEnabled(boolean flushOnUncommittedSegmentsEnabled) {
        this.flushOnUncommittedSegmentsEnabled = flushOnUncommittedSegmentsEnabled;
    }

    public ByteSizeValue getFlushOnUncommittedSegmentsThresholdSize() {
        return flushOnUncommittedSegmentsThresholdSize;
    }

    private void setFlushOnUncommittedSegmentsThresholdSize(ByteSizeValue flushOnUncommittedSegmentsThresholdSize) {
        this.flushOnUncommittedSegmentsThresholdSize = flushOnUncommittedSegmentsThresholdSize;
    }
}
