/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.IndexSettings;
import org.opensearch.test.OpenSearchTestCase;

import static org.opensearch.indices.RemoteStoreSettings.CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING;

public class RemoteStoreSettingsDynamicUpdateTests extends OpenSearchTestCase {
    private final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    private final RemoteStoreSettings remoteStoreSettings = new RemoteStoreSettings(Settings.EMPTY, clusterSettings);

    public void testSegmentMetadataRetention() {
        // Default value
        assertEquals(10, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());

        // Setting value < default (10)
        clusterSettings.applySettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), 5)
                .build()
        );
        assertEquals(5, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());

        // Setting min value
        clusterSettings.applySettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), -1)
                .build()
        );
        assertEquals(-1, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());

        // Setting value > default (10)
        clusterSettings.applySettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), 15)
                .build()
        );
        assertEquals(15, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());

        // Setting value to 0 should fail and retain the existing value
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), 0)
                    .build()
            )
        );
        assertEquals(15, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());

        // Setting value < -1 should fail and retain the existing value
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), -5)
                    .build()
            )
        );
        assertEquals(15, remoteStoreSettings.getMinRemoteSegmentMetadataFiles());
    }

    public void testClusterRemoteTranslogTransferTimeout() {
        // Test default value
        assertEquals(TimeValue.timeValueSeconds(30), remoteStoreSettings.getClusterRemoteTranslogTransferTimeout());

        // Test override with valid value
        clusterSettings.applySettings(Settings.builder().put(CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING.getKey(), "40s").build());
        assertEquals(TimeValue.timeValueSeconds(40), remoteStoreSettings.getClusterRemoteTranslogTransferTimeout());

        // Test override with value less than minimum
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING.getKey(), "10s").build()
            )
        );
        assertEquals(TimeValue.timeValueSeconds(40), remoteStoreSettings.getClusterRemoteTranslogTransferTimeout());

        // Test override with invalid time value
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(CLUSTER_REMOTE_TRANSLOG_TRANSFER_TIMEOUT_SETTING.getKey(), "123").build()
            )
        );
        assertEquals(TimeValue.timeValueSeconds(40), remoteStoreSettings.getClusterRemoteTranslogTransferTimeout());
    }

    public void testMaxRemoteReferencedTranslogFiles() {
        // Test default value
        assertEquals(1000, remoteStoreSettings.getMaxRemoteTranslogReaders());

        // Test override with valid value
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_MAX_TRANSLOG_READERS.getKey(), "500").build()
        );
        assertEquals(500, remoteStoreSettings.getMaxRemoteTranslogReaders());

        // Test override with value less than minimum
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_MAX_TRANSLOG_READERS.getKey(), "99").build()
            )
        );
        assertEquals(500, remoteStoreSettings.getMaxRemoteTranslogReaders());
    }

    public void testDisableMaxRemoteReferencedTranslogFiles() {
        // Test default value
        assertEquals(1000, remoteStoreSettings.getMaxRemoteTranslogReaders());

        // Test override with valid value
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_MAX_TRANSLOG_READERS.getKey(), "-1").build()
        );
        assertEquals(-1, remoteStoreSettings.getMaxRemoteTranslogReaders());
    }

    public void testUploadedSegmentsCleanupThreshold() {
        // Test default value
        assertEquals(1000, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        // Test override with valid value
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 5000).build()
        );
        assertEquals(5000, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        // Test disable with -1
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), -1).build()
        );
        assertEquals(-1, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        // Test value below -1 should fail
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), -5).build()
            )
        );
        assertEquals(-1, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        // Test value below minimum (but not -1) should fail
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 50).build()
            )
        );

        // Test value above maximum should fail
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 200000)
                    .build()
            )
        );

        // Test boundary values
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 100).build()
        );
        assertEquals(100, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 100000).build()
        );
        assertEquals(100000, remoteStoreSettings.getUploadedSegmentsCleanupThreshold());

        // Test 0 should fail (not -1 and below minimum)
        assertThrows(
            IllegalArgumentException.class,
            () -> clusterSettings.applySettings(
                Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_UPLOADED_SEGMENTS_CLEANUP_THRESHOLD_SETTING.getKey(), 0).build()
            )
        );
    }

    public void testFlushOnUncommittedSegmentsEnabled() {
        // opt-in: disabled unless the operator turns it on
        assertFalse(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());

        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), true).build()
        );
        assertTrue(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());

        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), false).build()
        );
        assertFalse(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());
    }

    public void testFlushOnUncommittedSegmentsThresholdSize() {
        assertEquals(
            IndexSettings.DEFAULT_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE,
            remoteStoreSettings.getFlushOnUncommittedSegmentsThresholdSize()
        );

        clusterSettings.applySettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.getKey(), "128mb")
                .build()
        );
        assertEquals(new ByteSizeValue(128, ByteSizeUnit.MB), remoteStoreSettings.getFlushOnUncommittedSegmentsThresholdSize());

        // the minimum is one byte: a zero or negative threshold would flush on every successful segments sync
        clusterSettings.applySettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.getKey(), "1b")
                .build()
        );
        assertEquals(new ByteSizeValue(1, ByteSizeUnit.BYTES), remoteStoreSettings.getFlushOnUncommittedSegmentsThresholdSize());

        for (String invalid : new String[] { "0b", "-1" }) {
            assertThrows(
                IllegalArgumentException.class,
                () -> clusterSettings.applySettings(
                    Settings.builder()
                        .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.getKey(), invalid)
                        .build()
                )
            );
            assertEquals(new ByteSizeValue(1, ByteSizeUnit.BYTES), remoteStoreSettings.getFlushOnUncommittedSegmentsThresholdSize());
        }
    }

    public void testSnapshotCleanupPagedListingEnabled() {
        assertTrue(RemoteStoreSettings.isSnapshotCleanupPagedListingEnabled());
        clusterSettings.applySettings(
            Settings.builder().put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_SNAPSHOT_CLEANUP_PAGED_LISTING_ENABLED.getKey(), false).build()
        );
        assertFalse(RemoteStoreSettings.isSnapshotCleanupPagedListingEnabled());
        new RemoteStoreSettings(Settings.EMPTY, clusterSettings);
        assertFalse("a settings object created after the update keeps it", RemoteStoreSettings.isSnapshotCleanupPagedListingEnabled());
        clusterSettings.applySettings(Settings.EMPTY);
        assertTrue(RemoteStoreSettings.isSnapshotCleanupPagedListingEnabled());
    }
}
