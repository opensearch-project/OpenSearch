/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.pit;

import org.opensearch.OpenSearchException;
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.SearchTransportService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;

/**
 * Integration tests for failures in the update phase of create PIT
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class CreatePitUpdateFailureIT extends OpenSearchIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * A failed update fails the request, and every context that phase 1 opened is freed right away by its id. Without the
     * cleanup they would stay open until their initial keep alive of 30 seconds ran out.
     */
    public void testFailedUpdateFreesAllContexts() throws Exception {
        createIndex("index", Settings.builder().put("index.number_of_shards", 4).put("index.number_of_replicas", 0).build());
        ensureGreen("index");

        AtomicInteger freesById = new AtomicInteger();
        AtomicInteger freesByPitId = new AtomicInteger();
        for (String nodeName : internalCluster().getDataNodeNames()) {
            MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, nodeName);
            transportService.addRequestHandlingBehavior(
                SearchTransportService.UPDATE_READER_CONTEXT_ACTION_NAME,
                (handler, request, channel, task) -> channel.sendResponse(new OpenSearchException("injected update failure"))
            );
            transportService.addRequestHandlingBehavior(
                SearchTransportService.FREE_CONTEXT_SCROLL_ACTION_NAME,
                (handler, request, channel, task) -> {
                    freesById.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
            transportService.addRequestHandlingBehavior(
                SearchTransportService.FREE_PIT_CONTEXT_ACTION_NAME,
                (handler, request, channel, task) -> {
                    freesByPitId.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
        }

        CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
        request.setIndices(new String[] { "index" });
        ExecutionException e = expectThrows(ExecutionException.class, () -> client().execute(CreatePitAction.INSTANCE, request).get());
        assertThat(e.getMessage(), containsString("injected update failure"));

        assertBusy(() -> {
            IndicesStatsResponse stats = client().admin().indices().prepareStats("index").setSearch(true).get();
            assertEquals(0, stats.getIndex("index").getTotal().search.getTotal().getPitCurrent());
            assertEquals(0, stats.getIndex("index").getTotal().search.getOpenContexts());
        });
        // One free per context, sent by context id. Freeing through the PIT id would resend the whole id for every context.
        assertEquals(4, freesById.get());
        assertEquals(0, freesByPitId.get());
    }
}
