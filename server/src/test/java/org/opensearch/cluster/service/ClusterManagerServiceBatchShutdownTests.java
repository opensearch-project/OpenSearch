/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.service;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateTaskConfig;
import org.opensearch.cluster.ClusterStateTaskExecutor;
import org.opensearch.cluster.ClusterStateTaskListener;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.common.Priority;
import org.opensearch.common.lifecycle.Lifecycle;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.PrioritizedOpenSearchThreadPoolExecutor;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class ClusterManagerServiceBatchShutdownTests extends OpenSearchTestCase {
    private enum StopMode {
        GRACEFUL,
        TIMEOUT,
        INTERRUPTED
    }

    private static class TestClusterManagerService extends ClusterManagerService {
        private PrioritizedOpenSearchThreadPoolExecutor executor;

        TestClusterManagerService(Settings settings, ThreadPool pool) {
            super(settings, new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS), pool);
        }

        @Override
        protected PrioritizedOpenSearchThreadPoolExecutor createThreadPoolExecutor() {
            return executor = super.createThreadPoolExecutor();
        }
    }

    public void testGracefulStopCompletesBufferedListener() throws Exception {
        checkStop(StopMode.GRACEFUL);
    }

    public void testTimedOutStopEventuallyCompletesBufferedListener() throws Exception {
        checkStop(StopMode.TIMEOUT);
    }

    public void testInterruptedStopEventuallyCompletesBufferedListener() throws Exception {
        checkStop(StopMode.INTERRUPTED);
    }

    private void checkStop(StopMode stopMode) throws Exception {
        final TestThreadPool pool = new TestThreadPool("batch-shutdown-test");
        final Settings settings = Settings.builder()
            .put("node.name", "batch-shutdown-test")
            .put(ClusterManagerService.CLUSTER_MANAGER_BATCH_PENDING_TASKS_ENABLED_SETTING.getKey(), true)
            .put(ClusterManagerService.CLUSTER_MANAGER_BATCH_PENDING_TASKS_MAX_WAIT_SETTING.getKey(), TimeValue.ZERO)
            .build();
        final TestClusterManagerService service = new TestClusterManagerService(settings, pool);
        final CountDownLatch gateEntered = new CountDownLatch(1);
        final CountDownLatch releaseGate = new CountDownLatch(1);
        final CountDownLatch failureCallbackEntered = new CountDownLatch(1);
        final CountDownLatch releaseFailureCallback = new CountDownLatch(1);
        final AtomicInteger bufferedFailures = new AtomicInteger();
        final AtomicInteger bufferedSuccesses = new AtomicInteger();
        final AtomicReference<ClusterState> stateOnFailure = new AtomicReference<>();
        final AtomicBoolean stopInterrupted = new AtomicBoolean();
        final AtomicBoolean terminatedOnFailure = new AtomicBoolean();
        final AtomicBoolean restartRejectedOnFailure = new AtomicBoolean();
        final DiscoveryNode node = new DiscoveryNode("n", buildNewFakeTransportAddress(), Map.of(), Set.of(), Version.CURRENT);
        final ClusterState initial = ClusterState.builder(new ClusterName("audit"))
            .nodes(DiscoveryNodes.builder().add(node).localNodeId(node.getId()).clusterManagerNodeId(node.getId()))
            .build();
        final AtomicReference<ClusterState> published = new AtomicReference<>(initial);
        service.setClusterStateSupplier(published::get);
        service.setClusterStatePublisher((event, listener, acks) -> {
            published.set(event.state());
            listener.onResponse(null);
        });
        Thread stopper = null;
        try {
            service.start();
            service.submitStateUpdateTask("gate", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState state) throws Exception {
                    gateEntered.countDown();
                    releaseGate.await();
                    return state;
                }

                @Override
                public void onFailure(String source, Exception e) {}
            });
            assertTrue(gateEntered.await(5, TimeUnit.SECONDS));

            final Object success = new Object();
            final Object failure = new Object();
            final ClusterStateTaskListener bufferedListener = new ClusterStateTaskListener() {
                @Override
                public void onFailure(String source, Exception e) {
                    stateOnFailure.set(service.state());
                    terminatedOnFailure.set(service.executor.isTerminated());
                    // Re-entering lifecycle methods must not deadlock with the stopping thread or the executor's lock.
                    service.stop();
                    try {
                        service.start();
                    } catch (IllegalStateException expected) {
                        restartRejectedOnFailure.set(true);
                    }
                    bufferedFailures.incrementAndGet();
                }

                @Override
                public void clusterStateProcessed(String source, ClusterState oldState, ClusterState newState) {
                    bufferedSuccesses.incrementAndGet();
                }
            };
            final ClusterStateTaskListener slowFailureListener = (source, e) -> {
                failureCallbackEntered.countDown();
                boolean interrupted = false;
                for (;;) {
                    try {
                        releaseFailureCallback.await();
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                }
                if (interrupted) Thread.currentThread().interrupt();
            };
            final ClusterStateTaskExecutor<Object> executor = (state, tasks) -> {
                ClusterState changed = ClusterState.builder(state)
                    .metadata(Metadata.builder(state.metadata()).persistentSettings(Settings.builder().put("audit.buffered", true).build()))
                    .build();
                return ClusterStateTaskExecutor.ClusterTasksResult.builder()
                    .success(success)
                    .failure(failure, new IllegalStateException("expected execution failure"))
                    .build(changed);
            };
            service.submitStateUpdateTasks(
                "mixed",
                Map.of(success, bufferedListener, failure, slowFailureListener),
                ClusterStateTaskConfig.build(Priority.NORMAL),
                executor
            );
            service.submitStateUpdateTask("tail", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState state) {
                    return state;
                }

                @Override
                public void onFailure(String source, Exception e) {}
            });
            releaseGate.countDown();
            assertTrue(failureCallbackEntered.await(5, TimeUnit.SECONDS));
            assertEquals(0, bufferedFailures.get());
            assertEquals(0, bufferedSuccesses.get());

            stopper = new Thread(() -> {
                if (stopMode == StopMode.INTERRUPTED) Thread.currentThread().interrupt();
                try {
                    service.stop();
                    stopInterrupted.set(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
            }, "batch-shutdown-stopper");
            stopper.start();
            assertBusy(() -> assertEquals(Lifecycle.State.STOPPED, service.lifecycleState()));
            if (stopMode == StopMode.GRACEFUL) releaseFailureCallback.countDown();
            stopper.join(30_000);
            assertFalse("stop must have returned", stopper.isAlive());
            assertEquals(stopMode == StopMode.INTERRUPTED, stopInterrupted.get());
            if (stopMode != StopMode.GRACEFUL) {
                assertFalse("worker must still be blocked", service.executor.isTerminated());
                assertEquals("must not fail buffered tasks concurrently with the worker", 0, bufferedFailures.get());
                assertEquals(0, bufferedSuccesses.get());
                // A replacement worker must not start until the old executor has completed its buffer cleanup.
                expectThrows(IllegalStateException.class, service::start);
                assertEquals(Lifecycle.State.STOPPED, service.lifecycleState());
            }
            releaseFailureCallback.countDown();
            assertTrue(service.executor.awaitTermination(5, TimeUnit.SECONDS));
            assertBusy(
                () -> assertEquals("buffered task was never published and must receive a shutdown failure", 1, bufferedFailures.get())
            );
            assertTrue("callbacks must run after termination, outside its internal lock", terminatedOnFailure.get());
            assertTrue("restart must wait for all shutdown callbacks to finish", restartRejectedOnFailure.get());
            assertEquals(0, bufferedSuccesses.get());
            assertSame("stopped service must not retain unpublished state", published.get(), service.state());
            assertSame("detach unpublished states before notifying listeners", published.get(), stateOnFailure.get());
            service.stop();
            assertEquals("repeated stop must not repeat failure notifications", 1, bufferedFailures.get());

            // Restart after complete termination, without carrying the old unpublished state into the new lifecycle.
            assertBusy(() -> {
                try {
                    service.start();
                } catch (IllegalStateException e) {
                    throw new AssertionError("shutdown cleanup has not finished yet", e);
                }
            });
            final CountDownLatch processed = new CountDownLatch(1);
            final AtomicInteger restartFailures = new AtomicInteger();
            final AtomicInteger restartSuccesses = new AtomicInteger();
            service.submitStateUpdateTask("after-restart", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState state) {
                    assertSame(published.get(), state);
                    assertNull(state.metadata().persistentSettings().get("audit.buffered"));
                    return ClusterState.builder(state)
                        .metadata(
                            Metadata.builder(state.metadata())
                                .persistentSettings(Settings.builder().put("test.after_restart", true).build())
                        )
                        .build();
                }

                @Override
                public void clusterStateProcessed(String source, ClusterState oldState, ClusterState newState) {
                    restartSuccesses.incrementAndGet();
                    processed.countDown();
                }

                @Override
                public void onFailure(String source, Exception e) {
                    restartFailures.incrementAndGet();
                    processed.countDown();
                }
            });
            assertTrue(processed.await(5, TimeUnit.SECONDS));
            service.close();
            assertEquals(1, bufferedFailures.get());
            assertEquals(1, restartSuccesses.get());
            assertEquals("published batches must not receive a shutdown failure", 0, restartFailures.get());
        } finally {
            releaseGate.countDown();
            releaseFailureCallback.countDown();
            if (stopper != null) stopper.join(30_000);
            service.close();
            if (service.executor != null) ThreadPool.terminate(service.executor, 5, TimeUnit.SECONDS);
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }
}
