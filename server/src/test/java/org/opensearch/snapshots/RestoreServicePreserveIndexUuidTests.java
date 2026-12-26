/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.snapshots;

import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.IndexGraveyard;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.node.remotestore.RemoteStoreNodeService;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import static org.opensearch.node.remotestore.RemoteStoreNodeService.MIGRATION_DIRECTION_SETTING;
import static org.opensearch.node.remotestore.RemoteStoreNodeService.REMOTE_STORE_COMPATIBILITY_MODE_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class RestoreServicePreserveIndexUuidTests extends OpenSearchSingleNodeTestCase {
    private static final String INDEX = "test-idx";
    private static final String REPO = "test-repo";
    private static final String SNAPSHOT = "test-snap";

    public void testRestoreWithPreserveIndexUuidKeepsSnapshotUuid() {
        final String originalUuid = createIndexAndSnapshot();
        assertAcked(client().admin().indices().prepareDelete(INDEX));
        clearIndexGraveyard();

        final RestoreSnapshotResponse response = client().admin()
            .cluster()
            .prepareRestoreSnapshot(REPO, SNAPSHOT)
            .setIndices(INDEX)
            .setPreserveIndexUuid(true)
            .setWaitForCompletion(true)
            .get();
        assertThat(response.getRestoreInfo().failedShards(), equalTo(0));
        assertThat(getIndexUuid(INDEX), equalTo(originalUuid));
    }

    public void testRestoreWithPreserveIndexUuidGeneratesNewHistoryUuid() {
        final String originalUuid = createIndexAndSnapshot();
        final String originalHistoryUuid = getIndexHistoryUuid(INDEX);
        assertAcked(client().admin().indices().prepareDelete(INDEX));
        clearIndexGraveyard();

        final RestoreSnapshotResponse response = client().admin()
            .cluster()
            .prepareRestoreSnapshot(REPO, SNAPSHOT)
            .setIndices(INDEX)
            .setPreserveIndexUuid(true)
            .setWaitForCompletion(true)
            .get();
        assertThat(response.getRestoreInfo().failedShards(), equalTo(0));
        assertThat(getIndexUuid(INDEX), equalTo(originalUuid));
        final String restoredHistoryUuid = getIndexHistoryUuid(INDEX);
        assertNotNull(restoredHistoryUuid);
        assertThat(restoredHistoryUuid, not(equalTo(originalHistoryUuid)));
    }

    public void testRestoreWithoutPreserveIndexUuidGeneratesNewUuid() {
        final String originalUuid = createIndexAndSnapshot();
        assertAcked(client().admin().indices().prepareDelete(INDEX));

        final RestoreSnapshotResponse response = client().admin()
            .cluster()
            .prepareRestoreSnapshot(REPO, SNAPSHOT)
            .setIndices(INDEX)
            .setWaitForCompletion(true)
            .get();
        assertThat(response.getRestoreInfo().failedShards(), equalTo(0));
        assertThat(getIndexUuid(INDEX), not(equalTo(originalUuid)));
    }

    public void testRestoreWithPreserveIndexUuidRejectsUuidInIndexGraveyard() {
        final String originalUuid = createIndexAndSnapshot();
        assertAcked(client().admin().indices().prepareDelete(INDEX));

        // the delete leaves a tombstone with the snapshot's index uuid
        final SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> client().admin()
                .cluster()
                .prepareRestoreSnapshot(REPO, SNAPSHOT)
                .setIndices(INDEX)
                .setPreserveIndexUuid(true)
                .setWaitForCompletion(true)
                .get()
        );
        assertThat(e.getMessage(), containsString("index graveyard"));
        assertThat(e.getMessage(), containsString(originalUuid));
        assertFalse(client().admin().indices().prepareExists(INDEX).get().isExists());
    }

    public void testRestoreWithPreserveIndexUuidRejectsDuplicateUuid() {
        final String originalUuid = createIndexAndSnapshot();

        // restoring under a new name while the original index exists would duplicate its uuid
        final SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> client().admin()
                .cluster()
                .prepareRestoreSnapshot(REPO, SNAPSHOT)
                .setIndices(INDEX)
                .setRenamePattern(INDEX)
                .setRenameReplacement(INDEX + "-copy")
                .setPreserveIndexUuid(true)
                .setWaitForCompletion(true)
                .get()
        );
        assertThat(e.getMessage(), containsString("preserve_index_uuid"));
        assertThat(e.getMessage(), containsString(originalUuid));
        assertThat(e.getMessage(), containsString("[" + INDEX + "]"));
        assertFalse(client().admin().indices().prepareExists(INDEX + "-copy").get().isExists());
    }

    public void testRestoreWithPreserveIndexUuidRejectedWhileMigratingToRemoteStore() {
        createIndexAndSnapshot();
        assertAcked(client().admin().indices().prepareDelete(INDEX));

        // mixed mode with remote_store direction marks the cluster as migrating to remote store
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(
                    Settings.builder()
                        .put(REMOTE_STORE_COMPATIBILITY_MODE_SETTING.getKey(), RemoteStoreNodeService.CompatibilityMode.MIXED.mode)
                        .put(MIGRATION_DIRECTION_SETTING.getKey(), RemoteStoreNodeService.Direction.REMOTE_STORE.direction)
                )
        );
        try {
            final SnapshotRestoreException e = expectThrows(
                SnapshotRestoreException.class,
                () -> client().admin()
                    .cluster()
                    .prepareRestoreSnapshot(REPO, SNAPSHOT)
                    .setIndices(INDEX)
                    .setPreserveIndexUuid(true)
                    .setWaitForCompletion(true)
                    .get()
            );
            assertThat(e.getMessage(), containsString("not supported for remote-store backed indices"));
            assertFalse(client().admin().indices().prepareExists(INDEX).get().isExists());
        } finally {
            assertAcked(
                client().admin()
                    .cluster()
                    .prepareUpdateSettings()
                    .setPersistentSettings(
                        Settings.builder()
                            .putNull(MIGRATION_DIRECTION_SETTING.getKey())
                            .putNull(REMOTE_STORE_COMPATIBILITY_MODE_SETTING.getKey())
                    )
            );
        }
    }

    private String createIndexAndSnapshot() {
        createIndex(INDEX);
        final String uuid = getIndexUuid(INDEX);
        assertAcked(
            client().admin()
                .cluster()
                .preparePutRepository(REPO)
                .setType(FsRepository.TYPE)
                .setSettings(Settings.builder().put("location", randomAlphaOfLength(10)))
        );
        client().admin().cluster().prepareCreateSnapshot(REPO, SNAPSHOT).setIndices(INDEX).setWaitForCompletion(true).get();
        return uuid;
    }

    private void clearIndexGraveyard() {
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        clusterService.submitStateUpdateTask("clear-index-graveyard", new ClusterStateUpdateTask() {
            @Override
            public ClusterState execute(ClusterState currentState) {
                return ClusterState.builder(currentState)
                    .metadata(Metadata.builder(currentState.metadata()).indexGraveyard(IndexGraveyard.builder().build()))
                    .build();
            }

            @Override
            public void onFailure(String source, Exception e) {
                future.onFailure(e);
            }

            @Override
            public void clusterStateProcessed(String source, ClusterState oldState, ClusterState newState) {
                future.onResponse(null);
            }
        });
        future.actionGet();
    }

    private String getIndexHistoryUuid(String index) {
        return client().admin()
            .cluster()
            .prepareState()
            .get()
            .getState()
            .metadata()
            .index(index)
            .getSettings()
            .get(IndexMetadata.SETTING_HISTORY_UUID);
    }

    private String getIndexUuid(String index) {
        return client().admin().cluster().prepareState().get().getState().metadata().index(index).getIndexUUID();
    }
}
