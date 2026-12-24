/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.action.search.SearchShardTask;
import org.opensearch.action.search.SearchTransportService;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Collections;

public class SearchServiceResourceUsageTests extends OpenSearchTestCase {

    public void testScrollActionsDoNotReportResourceUsage() {
        assertFalse(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.QUERY_SCROLL_ACTION_NAME)));
        assertFalse(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.QUERY_FETCH_SCROLL_ACTION_NAME)));
        assertFalse(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.FETCH_ID_SCROLL_ACTION_NAME)));
    }

    public void testSearchActionsReportResourceUsage() {
        assertTrue(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.DFS_ACTION_NAME)));
        assertTrue(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.QUERY_ACTION_NAME)));
        assertTrue(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.QUERY_ID_ACTION_NAME)));
        assertTrue(SearchService.shouldReportResourceUsage(shardTask(SearchTransportService.FETCH_ID_ACTION_NAME)));
    }

    public void testNullActionReportsResourceUsage() {
        assertTrue(SearchService.shouldReportResourceUsage(shardTask(null)));
    }

    private static SearchShardTask shardTask(String action) {
        return new SearchShardTask(123L, "transport", action, "", null, Collections.emptyMap());
    }
}
