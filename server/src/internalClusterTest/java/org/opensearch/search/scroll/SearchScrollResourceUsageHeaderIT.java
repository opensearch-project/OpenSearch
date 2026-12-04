/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.scroll;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollAction;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.opensearch.tasks.TaskResourceTrackingService.TASK_RESOURCE_USAGE;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Shard-level resource usages are piggybacked on the response headers of every search phase. They must not be handed back
 * to the caller of a scroll: a caller that keeps its thread context across pages, such as delete-by-query, would otherwise
 * accumulate one set of them per page.
 */
public class SearchScrollResourceUsageHeaderIT extends OpenSearchSingleNodeTestCase {

    public void testScrollDoesNotReturnShardResourceUsageHeaders() throws Exception {
        createIndex("test", Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 2).build());
        for (int i = 0; i < 20; i++) {
            client().prepareIndex("test").setId(Integer.toString(i)).setSource("field", i).get();
        }
        client().admin().indices().prepareRefresh("test").get();

        ThreadContext threadContext = client().threadPool().getThreadContext();
        // The same context is used for every page, like a scrolling task would.
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            SearchResponse response = executeAndAssertNoResourceUsageHeader(
                SearchAction.INSTANCE,
                new SearchRequest("test").source(new SearchSourceBuilder().size(3)).scroll(TimeValue.timeValueMinutes(1))
            );
            int pages = 0;
            try {
                while (response.getHits().getHits().length > 0) {
                    pages++;
                    response = executeAndAssertNoResourceUsageHeader(
                        SearchScrollAction.INSTANCE,
                        new SearchScrollRequest(response.getScrollId()).scroll(TimeValue.timeValueMinutes(1))
                    );
                }
            } finally {
                ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
                clearScrollRequest.addScrollId(response.getScrollId());
                client().clearScroll(clearScrollRequest).get();
            }
            assertThat("the test must page through the scroll", pages, greaterThan(1));
            assertFalse(threadContext.getResponseHeaders().containsKey(TASK_RESOURCE_USAGE));
        }
    }

    private <Request extends ActionRequest> SearchResponse executeAndAssertNoResourceUsageHeader(
        ActionType<SearchResponse> action,
        Request request
    ) throws Exception {
        ThreadContext threadContext = client().threadPool().getThreadContext();
        AtomicReference<Map<String, List<String>>> headersAtCompletion = new AtomicReference<>();
        PlainActionFuture<SearchResponse> future = PlainActionFuture.newFuture();
        client().execute(
            action,
            request,
            ActionListener.runBefore(future, () -> headersAtCompletion.set(threadContext.getResponseHeaders()))
        );
        SearchResponse response = future.get(30, TimeUnit.SECONDS);
        assertNoFailures(response);
        assertFalse(
            "unexpected headers " + headersAtCompletion.get().get(TASK_RESOURCE_USAGE),
            headersAtCompletion.get().containsKey(TASK_RESOURCE_USAGE)
        );
        return response;
    }
}
