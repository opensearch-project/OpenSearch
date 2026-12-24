/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http;

import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.SearchTransportService;
import org.opensearch.client.Cancellable;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseListener;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.index.search.stats.SearchStats;
import org.opensearch.plugins.Plugin;
import org.opensearch.tasks.TaskInfo;
import org.opensearch.test.OpenSearchIntegTestCase.ClusterScope;
import org.opensearch.test.OpenSearchIntegTestCase.Scope;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests that a create PIT request made over HTTP is cancelled when the client disconnects
 */
@ClusterScope(scope = Scope.TEST, numDataNodes = 2)
public class CreatePitRestCancellationIT extends HttpSmokeTestCase {

    private static final int NUM_SHARDS = 4;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    /**
     * Closing the connection while phase 1 is opening contexts cancels the task. Once phase 1 returns, the request frees
     * every context instead of sending the PIT id to them.
     */
    public void testClientDisconnectCancelsCreatePit() throws Exception {
        createIndex("index", Settings.builder().put("index.number_of_shards", NUM_SHARDS).put("index.number_of_replicas", 0).build());
        ensureGreen("index");
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger heldCreates = new AtomicInteger();
        for (String nodeName : internalCluster().getDataNodeNames()) {
            holdCreateRequests(nodeName, heldCreates, release);
        }
        try {
            Request request = new Request("POST", "/index/_search/point_in_time");
            request.addParameter("keep_alive", "1d");
            // Only the server side is checked. On the client the cancelled request fails with a CancellationException.
            Cancellable cancellable = getRestClient().performRequestAsync(request, new ResponseListener() {
                @Override
                public void onSuccess(Response response) {}

                @Override
                public void onFailure(Exception exception) {}
            });
            assertBusy(() -> assertEquals(NUM_SHARDS, heldCreates.get()));
            cancellable.cancel();
            assertBusy(() -> {
                List<TaskInfo> tasks = client().admin().cluster().prepareListTasks().setActions(CreatePitAction.NAME).get().getTasks();
                assertEquals(1, tasks.size());
                assertTrue(tasks.get(0).isCancelled());
            });
        } finally {
            release.countDown();
        }
        // The cleanup frees the contexts well before their initial keep alive of 30 seconds would let the reaper free them.
        // The PIT count only grows when a PIT context is freed, so it shows that every context was opened and then freed.
        assertBusy(() -> {
            IndicesStatsResponse stats = client().admin().indices().prepareStats("index").setSearch(true).get();
            SearchStats searchStats = stats.getIndex("index").getTotal().getSearch();
            assertEquals(NUM_SHARDS, searchStats.getTotal().getPitCount());
            assertEquals(0, searchStats.getTotal().getPitCurrent());
            assertEquals(0, searchStats.getOpenContexts());
        }, 10, TimeUnit.SECONDS);
    }

    /**
     * Makes the node hold every request that opens a PIT context until the latch is released. The requests wait on a
     * generic thread, so that no network thread is blocked while the client disconnects and the task is cancelled.
     */
    private void holdCreateRequests(String nodeName, AtomicInteger held, CountDownLatch release) {
        MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, nodeName);
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, nodeName);
        transportService.addRequestHandlingBehavior(
            SearchTransportService.CREATE_READER_CONTEXT_ACTION_NAME,
            (handler, request, channel, task) -> {
                held.incrementAndGet();
                threadPool.generic().execute(new AbstractRunnable() {
                    @Override
                    protected void doRun() throws Exception {
                        assertTrue(release.await(30, TimeUnit.SECONDS));
                        handler.messageReceived(request, channel, task);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        try {
                            channel.sendResponse(e);
                        } catch (Exception inner) {
                            inner.addSuppressed(e);
                            throw new AssertionError(inner);
                        }
                    }
                });
            }
        );
    }
}
