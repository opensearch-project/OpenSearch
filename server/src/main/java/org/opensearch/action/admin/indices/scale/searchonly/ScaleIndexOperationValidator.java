/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.admin.indices.scale.searchonly;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.indices.replication.common.ReplicationType;

/**
 * Validates that indices meet the prerequisites for search-only scale operations.
 * <p>
 * This validator ensures that indexes being scaled up or down satisfy all the
 * necessary conditions for a safe scaling operation. It checks for required settings,
 * index state compatibility, and configuration prerequisites such as remote store
 * and segment replication settings.
 * <p>
 * The validator only validates: it reports a failed check by throwing, and leaves it
 * to the caller to notify whoever is waiting for the result of the operation.
 */
class ScaleIndexOperationValidator {

    /**
     * Validates that the given index can be scaled down to search-only mode.
     * <p>
     * This method verifies:
     * <ul>
     *   <li>The index exists</li>
     *   <li>The index is not already in search-only mode</li>
     *   <li>Remote store is enabled for the index</li>
     *   <li>Segment replication is enabled for the index</li>
     * </ul>
     *
     * @param indexMetadata the metadata of the index to validate, or null if the index does not exist
     * @param index         the name of the index being validated
     * @throws IllegalArgumentException if the index does not exist or lacks a required setting
     * @throws IllegalStateException    if the index is already in search-only mode
     */
    void validateScaleDown(IndexMetadata indexMetadata, String index) {
        validateIndexExists(indexMetadata, index);
        if (isSearchOnly(indexMetadata)) {
            throw new IllegalStateException("Index [" + index + "] is already in search-only mode");
        }
        if (indexMetadata.getSettings().getAsBoolean(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, false) == false) {
            throw new IllegalArgumentException(
                "To scale to zero, " + IndexMetadata.SETTING_REMOTE_STORE_ENABLED + " must be enabled for index: " + index
            );
        }
        if (ReplicationType.SEGMENT.toString().equals(indexMetadata.getSettings().get(IndexMetadata.SETTING_REPLICATION_TYPE)) == false) {
            throw new IllegalArgumentException("To scale to zero, segment replication must be enabled for index: " + index);
        }
    }

    /**
     * Validates that the given index can be scaled up from search-only mode.
     * <p>
     * This method verifies:
     * <ul>
     *   <li>The index exists</li>
     *   <li>The index is currently in search-only mode</li>
     * </ul>
     *
     * @param indexMetadata the metadata of the index to validate, or null if the index does not exist
     * @param index         the name of the index being validated
     * @throws IllegalArgumentException if the index does not exist
     * @throws IllegalStateException    if the index is not in search-only mode
     */
    void validateScaleUp(IndexMetadata indexMetadata, String index) {
        validateIndexExists(indexMetadata, index);
        if (isSearchOnly(indexMetadata) == false) {
            throw new IllegalStateException("Index [" + index + "] is not in search-only mode");
        }
    }

    private static void validateIndexExists(IndexMetadata indexMetadata, String index) {
        if (indexMetadata == null) {
            throw new IllegalArgumentException("Index [" + index + "] not found");
        }
    }

    private static boolean isSearchOnly(IndexMetadata indexMetadata) {
        return indexMetadata.getSettings().getAsBoolean(IndexMetadata.INDEX_BLOCKS_SEARCH_ONLY_SETTING.getKey(), false);
    }
}
