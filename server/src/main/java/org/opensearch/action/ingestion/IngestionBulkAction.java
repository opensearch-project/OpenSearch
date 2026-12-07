/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.action.ActionType;
import org.opensearch.common.annotation.ExperimentalApi;

/**
 * Writes index and delete operations to the stream of a write-enabled pull-based index. Both operations, on the bulk
 * and the single-document endpoints, use this one action, so a security role allows both or neither.
 */
@ExperimentalApi
public class IngestionBulkAction extends ActionType<IngestionBulkResponse> {

    public static final IngestionBulkAction INSTANCE = new IngestionBulkAction();
    public static final String NAME = "indices:data/write/ingestion/bulk";

    private IngestionBulkAction() {
        super(NAME, IngestionBulkResponse::new);
    }
}
