/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.admin.indices.scale.searchonly;

import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import static org.hamcrest.Matchers.containsString;

public class ScaleIndexOperationValidatorTests extends OpenSearchTestCase {

    private final ScaleIndexOperationValidator validator = new ScaleIndexOperationValidator();

    public void testValidateScaleDown_NullIndexMetadata() {
        // When index metadata is null, validation should fail.
        Exception e = expectThrows(IllegalArgumentException.class, () -> validator.validateScaleDown(null, "test-index"));
        assertEquals("Index [test-index] not found", e.getMessage());
    }

    public void testValidateScaleDown_AlreadySearchOnly() {
        // For scale-down, if the index is already marked as search-only, validation should fail.
        Settings settings = Settings.builder().put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), true).build();
        IndexMetadata indexMetadata = createTestIndexMetadata("test-index", settings, 1);
        Exception e = expectThrows(IllegalStateException.class, () -> validator.validateScaleDown(indexMetadata, "test-index"));
        assertThat(e.getMessage(), containsString("already in search-only mode"));
    }

    public void testValidateScaleDown_NoSearchOnlyReplicas() {
        // An index with zero search-only replicas can still be scaled down.
        Settings settings = Settings.builder()
            .put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
            .build();
        // Pass zero for the number of search-only replicas.
        validator.validateScaleDown(createTestIndexMetadata("test-index", settings, 0), "test-index");
    }

    public void testValidateScaleDown_RemoteStoreNotEnabled() {
        // If remote store is not enabled, validation should fail.
        Settings settings = Settings.builder()
            .put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, false)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
            .build();
        IndexMetadata indexMetadata = createTestIndexMetadata("test-index", settings, 1);
        Exception e = expectThrows(IllegalArgumentException.class, () -> validator.validateScaleDown(indexMetadata, "test-index"));
        assertThat(e.getMessage(), containsString(IndexMetadata.SETTING_REMOTE_STORE_ENABLED));
    }

    public void testValidateScaleDown_InvalidReplicationType() {
        // If the replication type is not SEGMENT, validation should fail.
        Settings settings = Settings.builder()
            .put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, "OTHER")
            .build();
        IndexMetadata indexMetadata = createTestIndexMetadata("test-index", settings, 1);
        Exception e = expectThrows(IllegalArgumentException.class, () -> validator.validateScaleDown(indexMetadata, "test-index"));
        assertThat(e.getMessage(), containsString("segment replication must be enabled"));
    }

    public void testValidateScaleDown_Valid() {
        // All prerequisites for scaling down are met.
        Settings settings = Settings.builder()
            .put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false)
            .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, "SEGMENT")
            .build();
        validator.validateScaleDown(createTestIndexMetadata("test-index", settings, 1), "test-index");
    }

    public void testValidateScaleUp_NullIndexMetadata() {
        // When index metadata is null, validation should fail.
        Exception e = expectThrows(IllegalArgumentException.class, () -> validator.validateScaleUp(null, "test-index"));
        assertEquals("Index [test-index] not found", e.getMessage());
    }

    public void testValidateScaleUp_NotSearchOnly() {
        // For scale-up, the index must be in search-only mode.
        Settings settings = Settings.builder().put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false).build();
        IndexMetadata indexMetadata = createTestIndexMetadata("test-index", settings, 1);
        Exception e = expectThrows(IllegalStateException.class, () -> validator.validateScaleUp(indexMetadata, "test-index"));
        assertThat(e.getMessage(), containsString("not in search-only mode"));
    }

    public void testValidateScaleUp_Valid() {
        // Valid scale-up: the index is in search-only mode.
        Settings settings = Settings.builder().put(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), true).build();
        validator.validateScaleUp(createTestIndexMetadata("test-index", settings, 1), "test-index");
    }

    /**
     * Helper method to create a dummy IndexMetadata.
     */
    private IndexMetadata createTestIndexMetadata(String indexName, Settings settings, int searchOnlyReplicas) {
        Settings updatedSettings = Settings.builder().put(settings).put("index.version.created", Version.CURRENT).build();
        return IndexMetadata.builder(indexName)
            .settings(updatedSettings)
            .numberOfShards(1)
            .numberOfReplicas(1)
            .numberOfSearchReplicas(searchOnlyReplicas)
            .build();
    }
}
