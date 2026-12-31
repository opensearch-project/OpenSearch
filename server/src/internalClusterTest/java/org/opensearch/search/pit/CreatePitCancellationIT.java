/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.pit;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.ExceptionsHelper;
import org.opensearch.action.admin.indices.stats.IndicesStatsResponse;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.SearchTransportService;
import org.opensearch.action.search.TransportCreatePitAction;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.plugins.Plugin;
import org.opensearch.tasks.TaskInfo;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Integration tests for cancelling a create PIT request through the tasks API
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class CreatePitCancellationIT extends OpenSearchIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * Cancelling while updates are in flight fails the request once they return, and frees every context
     */
    public void testCancelDuringUpdatePhase() throws Exception {
        createIndex("index", Settings.builder().put("index.number_of_shards", 4).put("index.number_of_replicas", 0).build());
        ensureGreen("index");
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger heldUpdates = new AtomicInteger();
        String heldNode = randomFrom(internalCluster().getDataNodeNames());
        holdRequests(heldNode, SearchTransportService.UPDATE_READER_CONTEXT_ACTION_NAME, heldUpdates, release);
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(TransportCreatePitAction.class))) {
            appender.addExpectation(
                new MockLogAppender.UnseenEventExpectation(
                    "a cancelled create is not logged as an error",
                    TransportCreatePitAction.class.getCanonicalName(),
                    Level.ERROR,
                    "*"
                )
            );
            ActionFuture<CreatePitResponse> future = client().execute(CreatePitAction.INSTANCE, newCreatePitRequest());
            assertBusy(() -> assertTrue(heldUpdates.get() > 0));
            cancelCreatePit();
            release.countDown();
            assertCancelled(future);
            appender.assertAllExpectationsMatched();
        } finally {
            release.countDown();
        }
        assertAllContextsFreed();
    }

    /**
     * Cancelling while phase 1 is still opening contexts fails the request without sending any update, and frees every context
     */
    public void testCancelDuringCreatePhase() throws Exception {
        createIndex("index", Settings.builder().put("index.number_of_shards", 4).put("index.number_of_replicas", 0).build());
        ensureGreen("index");
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger heldCreates = new AtomicInteger();
        AtomicInteger updates = new AtomicInteger();
        String heldNode = randomFrom(internalCluster().getDataNodeNames());
        holdRequests(heldNode, SearchTransportService.CREATE_READER_CONTEXT_ACTION_NAME, heldCreates, release);
        for (String nodeName : internalCluster().getDataNodeNames()) {
            MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, nodeName);
            transportService.addRequestHandlingBehavior(
                SearchTransportService.UPDATE_READER_CONTEXT_ACTION_NAME,
                (handler, request, channel, task) -> {
                    updates.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
        }
        try {
            ActionFuture<CreatePitResponse> future = client().execute(CreatePitAction.INSTANCE, newCreatePitRequest());
            assertBusy(() -> assertTrue(heldCreates.get() > 0));
            cancelCreatePit();
            release.countDown();
            assertCancelled(future);
        } finally {
            release.countDown();
        }
        assertAllContextsFreed();
        assertEquals(0, updates.get());
    }

    private static CreatePitRequest newCreatePitRequest() {
        CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
        request.setIndices(new String[] { "index" });
        return request;
    }

    /**
     * Makes the node hold every request of the action until the latch is released. The requests wait on a generic thread, so
     * that the transport thread stays free for the cancellation.
     */
    private void holdRequests(String nodeName, String action, AtomicInteger held, CountDownLatch release) {
        MockTransportService transportService = (MockTransportService) internalCluster().getInstance(TransportService.class, nodeName);
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, nodeName);
        transportService.addRequestHandlingBehavior(action, (handler, request, channel, task) -> {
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
        });
    }

    private void cancelCreatePit() {
        List<TaskInfo> tasks = client().admin().cluster().prepareListTasks().setActions(CreatePitAction.NAME).get().getTasks();
        assertEquals(1, tasks.size());
        client().admin().cluster().prepareCancelTasks().setTaskId(tasks.get(0).getTaskId()).get();
    }

    private static void assertCancelled(ActionFuture<CreatePitResponse> future) {
        ExecutionException e = expectThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
        assertNotNull("expected a task cancellation but got " + e, ExceptionsHelper.unwrap(e, TaskCancelledException.class));
    }

    private void assertAllContextsFreed() throws Exception {
        // The cleanup frees the contexts. Without it they would stay open for at least their initial keep alive of 30 seconds.
        assertBusy(() -> {
            IndicesStatsResponse stats = client().admin().indices().prepareStats("index").setSearch(true).get();
            assertEquals(0, stats.getIndex("index").getTotal().search.getTotal().getPitCurrent());
            assertEquals(0, stats.getIndex("index").getTotal().search.getOpenContexts());
        }, 10, TimeUnit.SECONDS);
    }
}
