/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.scroll;

import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchTransportService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS;
import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.opensearch.tasks.TaskResourceTrackingService.TASK_RESOURCE_USAGE;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Data nodes piggyback the shard task's resource usage on the response headers of the search phases, where the
 * coordinating node reads it. Nothing reads it for the scroll phases, so data nodes must not send it there.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class ScrollShardResourceUsageHeaderIT extends OpenSearchIntegTestCase {

    private static final List<String> SEARCH_ACTIONS = List.of(
        SearchTransportService.QUERY_ACTION_NAME,
        SearchTransportService.FETCH_ID_ACTION_NAME
    );
    private static final List<String> SCROLL_ACTIONS = List.of(
        SearchTransportService.QUERY_SCROLL_ACTION_NAME,
        SearchTransportService.FETCH_ID_SCROLL_ACTION_NAME,
        SearchTransportService.QUERY_FETCH_SCROLL_ACTION_NAME
    );

    private final Map<String, AtomicInteger> responses = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> responsesWithResourceUsage = new ConcurrentHashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    public void testScrollPhasesDoNotSendShardResourceUsage() throws Exception {
        internalCluster().startClusterManagerOnlyNode();
        List<String> dataNodes = internalCluster().startDataOnlyNodes(2);
        // Search from a node that holds no shards, so that every shard request goes over the transport layer.
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        for (String dataNode : dataNodes) {
            recordShardResponses(dataNode);
        }

        // Two shards scroll with query/scroll followed by fetch/id/scroll, a single shard scrolls with query+fetch/scroll.
        createIndex("two_shards", Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 2).put(SETTING_NUMBER_OF_REPLICAS, 0).build());
        createIndex("one_shard", Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 1).put(SETTING_NUMBER_OF_REPLICAS, 0).build());
        for (int i = 0; i < 20; i++) {
            client().prepareIndex("two_shards").setId(Integer.toString(i)).setSource("field", i).get();
            client().prepareIndex("one_shard").setId(Integer.toString(i)).setSource("field", i).get();
        }
        refresh("two_shards", "one_shard");

        scrollThrough(coordinator, "two_shards");
        scrollThrough(coordinator, "one_shard");

        // The regular search phases must still report their resource usage, which also shows the header is observable here.
        for (String action : SEARCH_ACTIONS) {
            assertThat(action, responsesWithResourceUsage.getOrDefault(action, new AtomicInteger()).get(), greaterThan(0));
        }
        for (String action : SCROLL_ACTIONS) {
            assertThat(action, responses.getOrDefault(action, new AtomicInteger()).get(), greaterThan(0));
            assertEquals(action, 0, responsesWithResourceUsage.getOrDefault(action, new AtomicInteger()).get());
        }
    }

    private void scrollThrough(String coordinator, String index) throws Exception {
        SearchResponse response = client(coordinator).prepareSearch(index).setSize(3).setScroll(TimeValue.timeValueMinutes(1)).get();
        int pages = 0;
        try {
            while (response.getHits().getHits().length > 0) {
                assertNoFailures(response);
                pages++;
                response = client(coordinator).prepareSearchScroll(response.getScrollId()).setScroll(TimeValue.timeValueMinutes(1)).get();
            }
        } finally {
            ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
            clearScrollRequest.addScrollId(response.getScrollId());
            client(coordinator).clearScroll(clearScrollRequest).get();
        }
        assertThat("the test must page through the scroll", pages, greaterThan(1));
    }

    /**
     * Counts the responses that the given node sends for the search and scroll phases, and how many of them carry the
     * resource usage header at the time they are sent.
     */
    private void recordShardResponses(String node) {
        MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, node);
        ThreadContext threadContext = internalCluster().getInstance(ThreadPool.class, node).getThreadContext();
        for (String action : SEARCH_ACTIONS) {
            recordShardResponses(transportService, threadContext, action);
        }
        for (String action : SCROLL_ACTIONS) {
            recordShardResponses(transportService, threadContext, action);
        }
    }

    private void recordShardResponses(MockTransportService transportService, ThreadContext threadContext, String action) {
        transportService.addRequestHandlingBehavior(
            action,
            (handler, request, channel, task) -> handler.messageReceived(request, new TransportChannel() {
                @Override
                public String getProfileName() {
                    return channel.getProfileName();
                }

                @Override
                public String getChannelType() {
                    return channel.getChannelType();
                }

                @Override
                public void sendResponse(TransportResponse response) throws IOException {
                    responses.computeIfAbsent(action, k -> new AtomicInteger()).incrementAndGet();
                    if (threadContext.getResponseHeaders().containsKey(TASK_RESOURCE_USAGE)) {
                        responsesWithResourceUsage.computeIfAbsent(action, k -> new AtomicInteger()).incrementAndGet();
                    }
                    channel.sendResponse(response);
                }

                @Override
                public void sendResponse(Exception exception) throws IOException {
                    channel.sendResponse(exception);
                }
            }, task)
        );
    }
}
