/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.snapshots;

import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

public class RestoreServiceResizeSettingsTests extends OpenSearchSingleNodeTestCase {

    public void testRestoreStripsResizeSourceSettingsFromShrunkenIndex() {
        final String sourceIndex = "source-idx";
        final String shrunkenIndex = "shrunken-idx";
        final String restoredIndex = "restored-idx";
        final String repo = "test-repo";
        final String snapshot = "test-snap";

        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(sourceIndex)
                .setSettings(
                    Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                )
        );
        ensureGreen(sourceIndex);
        client().prepareIndex(sourceIndex).setId("1").setSource("field", "value").get();
        client().admin().indices().prepareRefresh(sourceIndex).get();

        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(sourceIndex)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_BLOCKS_WRITE, true))
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareResizeIndex(sourceIndex, shrunkenIndex)
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put(IndexMetadata.SETTING_BLOCKS_WRITE, false)
                        .build()
                )
        );
        ensureGreen(shrunkenIndex);

        IndexMetadata shrunkenMetadata = getInstanceFromNode(ClusterService.class).state().metadata().index(shrunkenIndex);
        assertNotNull(shrunkenMetadata.getResizeSourceIndex());
        assertEquals(sourceIndex, shrunkenMetadata.getSettings().get(IndexMetadata.INDEX_RESIZE_SOURCE_NAME_KEY));

        assertAcked(
            client().admin()
                .cluster()
                .preparePutRepository(repo)
                .setType(FsRepository.TYPE)
                .setSettings(Settings.builder().put("location", randomAlphaOfLength(10)))
        );
        assertEquals(
            SnapshotState.SUCCESS,
            client().admin()
                .cluster()
                .prepareCreateSnapshot(repo, snapshot)
                .setIndices(shrunkenIndex)
                .setIncludeGlobalState(false)
                .setWaitForCompletion(true)
                .get()
                .getSnapshotInfo()
                .state()
        );

        assertAcked(client().admin().indices().prepareDelete(sourceIndex, shrunkenIndex));

        RestoreSnapshotResponse restoreResponse = client().admin()
            .cluster()
            .prepareRestoreSnapshot(repo, snapshot)
            .setIndices(shrunkenIndex)
            .setRenamePattern(shrunkenIndex)
            .setRenameReplacement(restoredIndex)
            .setWaitForCompletion(true)
            .get();
        assertThat(restoreResponse.getRestoreInfo().failedShards(), equalTo(0));
        ensureGreen(restoredIndex);

        IndexMetadata restoredMetadata = getInstanceFromNode(ClusterService.class).state().metadata().index(restoredIndex);
        assertNull(restoredMetadata.getResizeSourceIndex());
        assertNull(restoredMetadata.getSettings().get(IndexMetadata.INDEX_RESIZE_SOURCE_NAME_KEY));
        assertNull(restoredMetadata.getSettings().get(IndexMetadata.INDEX_RESIZE_SOURCE_UUID_KEY));
    }
}
