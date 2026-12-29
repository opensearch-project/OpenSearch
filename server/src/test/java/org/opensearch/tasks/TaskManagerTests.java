/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.tasks;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.Version;
import org.opensearch.action.admin.cluster.node.tasks.TransportTasksActionTests;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ConcurrentCollections;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.threadpool.RunnableTaskExecutionListener;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.FakeTcpChannel;
import org.opensearch.transport.TcpChannel;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.in;
import static org.mockito.Mockito.mock;

public class TaskManagerTests extends OpenSearchTestCase {
    private ThreadPool threadPool;
    private AtomicReference<RunnableTaskExecutionListener> runnableTaskListener;

    @Before
    public void setupThreadPool() {
        runnableTaskListener = new AtomicReference<>();
        threadPool = new TestThreadPool(TransportTasksActionTests.class.getSimpleName(), runnableTaskListener);
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    /**
     * Makes sure that tasks that attempt to store themselves on completion retry if
     * they don't succeed at first.
     */
    public void testResultsServiceRetryTotalTime() {
        Iterator<TimeValue> times = TaskResultsService.STORE_BACKOFF_POLICY.iterator();
        long total = 0;
        while (times.hasNext()) {
            total += times.next().millis();
        }
        assertEquals(600000L, total);
    }

    public void testTrackingChannelTask() throws Exception {
        final TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        Set<Task> cancelledTasks = ConcurrentCollections.newConcurrentSet();
        taskManager.setTaskCancellationService(new TaskCancellationService(mock(TransportService.class)) {
            @Override
            void cancelTaskAndDescendants(CancellableTask task, String reason, boolean waitForCompletion, ActionListener<Void> listener) {
                assertThat(reason, equalTo("channel was closed"));
                assertFalse(waitForCompletion);
                assertTrue("task [" + task + "] was cancelled already", cancelledTasks.add(task));
            }
        });
        Map<TcpChannel, Set<Task>> pendingTasks = new HashMap<>();
        Set<Task> expectedCancelledTasks = new HashSet<>();
        FakeTcpChannel[] channels = new FakeTcpChannel[randomIntBetween(1, 10)];
        List<Releasable> stopTrackingTasks = new ArrayList<>();
        for (int i = 0; i < channels.length; i++) {
            channels[i] = new SingleThreadedTcpChannel();
        }
        int iterations = randomIntBetween(1, 200);
        for (int i = 0; i < iterations; i++) {
            final List<Releasable> subset = randomSubsetOf(stopTrackingTasks);
            stopTrackingTasks.removeAll(subset);
            Releasables.close(subset);
            final FakeTcpChannel channel = randomFrom(channels);
            final Task task = taskManager.register("transport", "test", new CancellableRequest(Integer.toString(i)));
            if (channel.isOpen() && randomBoolean()) {
                channel.close();
                expectedCancelledTasks.addAll(pendingTasks.getOrDefault(channel, Collections.emptySet()));
            }
            final Releasable stopTracking = taskManager.startTrackingCancellableChannelTask(channel, (CancellableTask) task);
            if (channel.isOpen()) {
                pendingTasks.computeIfAbsent(channel, k -> new HashSet<>()).add(task);
                stopTrackingTasks.add(() -> {
                    stopTracking.close();
                    assertTrue(pendingTasks.get(channel).remove(task));
                    expectedCancelledTasks.remove(task);
                });
            } else {
                expectedCancelledTasks.add(task);
            }
        }
        assertBusy(() -> assertThat(expectedCancelledTasks, everyItem(in(cancelledTasks))), 30, TimeUnit.SECONDS);
        for (FakeTcpChannel channel : channels) {
            channel.close();
        }
        assertThat(taskManager.numberOfChannelPendingTaskTrackers(), equalTo(0));
    }

    public void testTrackingTaskAndCloseChannelConcurrently() throws Exception {
        final TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        Set<CancellableTask> cancelledTasks = ConcurrentCollections.newConcurrentSet();
        taskManager.setTaskCancellationService(new TaskCancellationService(mock(TransportService.class)) {
            @Override
            void cancelTaskAndDescendants(CancellableTask task, String reason, boolean waitForCompletion, ActionListener<Void> listener) {
                assertTrue("task [" + task + "] was cancelled already", cancelledTasks.add(task));
            }
        });
        Set<Task> expectedCancelledTasks = ConcurrentCollections.newConcurrentSet();
        FakeTcpChannel[] channels = new FakeTcpChannel[randomIntBetween(1, 10)];
        for (int i = 0; i < channels.length; i++) {
            channels[i] = new FakeTcpChannel();
        }
        Thread[] threads = new Thread[randomIntBetween(2, 8)];
        Phaser phaser = new Phaser(threads.length);
        for (int t = 0; t < threads.length; t++) {
            String threadName = "thread-" + t;
            threads[t] = new Thread(() -> {
                phaser.arriveAndAwaitAdvance();
                int iterations = randomIntBetween(50, 500);
                for (int i = 0; i < iterations; i++) {
                    final FakeTcpChannel channel = randomFrom(channels);
                    final Task task = taskManager.register("transport", "test", new CancellableRequest(threadName + ":" + i));
                    expectedCancelledTasks.add(task);
                    taskManager.startTrackingCancellableChannelTask(channel, (CancellableTask) task);
                    if (randomInt(100) < 5) {
                        randomFrom(channels).close();
                    }
                }
            });
            threads[t].start();
        }
        for (FakeTcpChannel channel : channels) {
            channel.close();
        }
        for (Thread thread : threads) {
            thread.join();
        }
        assertBusy(() -> assertThat(cancelledTasks, equalTo(expectedCancelledTasks)), 1, TimeUnit.MINUTES);
        assertThat(taskManager.numberOfChannelPendingTaskTrackers(), equalTo(0));
    }

    static class CancellableRequest extends TransportRequest {
        private final String requestId;

        CancellableRequest(String requestId) {
            this.requestId = requestId;
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "request-" + requestId, parentTaskId, headers) {
                @Override
                public boolean shouldCancelChildrenOnCancellation() {
                    return false;
                }

                @Override
                public String toString() {
                    return getDescription();
                }
            };
        }
    }

    static class SingleThreadedTcpChannel extends FakeTcpChannel {
        private boolean registeredListener = false;

        @Override
        public void addCloseListener(ActionListener<Void> listener) {
            if (isOpen()) {
                assertFalse("listener was registered already", registeredListener);
                registeredListener = true;
            }
            super.addCloseListener(listener);
        }
    }

    public void testGetLocalTaskFindsATaskOnThisNode() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));

        assertSame(task, taskManager.getLocalTask(new TaskId("local", task.getId())));
    }

    // Task numbers are only unique per node: a task on another node with a number that this node also uses
    // must not be matched to the unrelated local task.
    public void testGetLocalTaskDoesNotMatchATaskOfAnotherNodeWithTheSameNumber() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final Task localTask = taskManager.register("transport", "test", new CancellableRequest("1"));

        assertNull(taskManager.getLocalTask(new TaskId("another-node", localTask.getId())));
    }

    public void testGetLocalTaskOfATaskNoLongerRegistered() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task);

        assertNull(taskManager.getLocalTask(new TaskId("local", task.getId())));
    }

    public void testGetLocalTaskWithoutATaskId() {
        final TaskManager taskManager = taskManagerOnNode("local");

        assertNull(taskManager.getLocalTask(null));
        assertNull(taskManager.getLocalTask(TaskId.EMPTY_TASK_ID));
    }

    // Before the node has applied a cluster state it does not know its own id, so no task id can be
    // confirmed as local.
    public void testGetLocalTaskBeforeTheNodeJoinedTheCluster() {
        final TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));

        assertNull(taskManager.getLocalTask(new TaskId("local", task.getId())));
    }

    public void testUnregisterCarriesOutcomeToListener() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicReference<TaskOutcome> seen = new AtomicReference<>();
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> { seen.set(outcome); }, "test"));
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        final Exception failure = new IllegalStateException("boom");
        taskManager.unregister(task, TaskOutcome.failure(failure));

        assertNotNull(seen.get());
        assertFalse(seen.get().isSuccess());
        assertSame(failure, seen.get().getFailure());
    }

    public void testUnregisterWithoutOutcomeNotifiesTaskEventListener() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean legacyCalled = new AtomicBoolean(false);
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task) {
                legacyCalled.set(true);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task);

        assertTrue(legacyCalled.get());
    }

    public void testUnregisterWithOutcomeNotifiesTaskEventListener() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean legacyCalled = new AtomicBoolean(false);
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task) {
                legacyCalled.set(true);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);

        assertTrue(legacyCalled.get());
    }

    public void testOnTaskResponseDeliveredNotifiesListeners() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicReference<Task> delivered = new AtomicReference<>();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.set(task);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);
        taskManager.onTaskResponseDelivered(task);

        assertSame(task, delivered.get());
    }

    public void testOnTaskResponseDeliveredSwallowsListenerException() {
        final TaskManager taskManager = taskManagerOnNode("local");
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                throw new RuntimeException("listener boom");
            }
        });
        final AtomicBoolean nextCalled = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                nextCalled.set(true);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);
        // Must not propagate: the delegate listener has already returned.
        taskManager.onTaskResponseDelivered(task);

        assertTrue("a later listener is still notified", nextCalled.get());
    }

    public void testCompletionListenerExceptionDoesNotSkipUnregistration() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final TaskResourceTrackingService trackingService = new TaskResourceTrackingService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool
        );
        assumeTrue("thread allocated memory tracking is unsupported on this JVM", trackingService.isTaskResourceTrackingSupported());
        trackingService.setTaskResourceTrackingEnabled(true);
        taskManager.setTaskResourceTrackingService(trackingService);
        final AtomicBoolean secondListenerCalled = new AtomicBoolean(false);
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> { throw new RuntimeException("listener boom"); }, "test"));
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> { secondListenerCalled.set(true); }, "test"));
        final Task task = taskManager.register("transport", "test", new TransportRequest() {
            @Override
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                return new SearchTask(id, type, action, () -> "test", parentTaskId, headers);
            }
        });
        trackingService.startTracking(task);
        assertTrue(trackingService.getResourceAwareTasks().containsKey(task.getId()));

        assertSame(task, taskManager.unregister(task, TaskOutcome.SUCCESS));

        assertTrue(secondListenerCalled.get());
        assertNull(taskManager.getTask(task.getId()));
        assertFalse(trackingService.getResourceAwareTasks().containsKey(task.getId()));
    }

    public void testCancellationListenerExceptionDoesNotSkipCancellation() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean secondListenerCalled = new AtomicBoolean(false);
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCancelled(CancellableTask task) {
                throw new RuntimeException("listener boom");
            }
        });
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCancelled(CancellableTask task) {
                secondListenerCalled.set(true);
            }
        });
        final CancellableTask task = (CancellableTask) taskManager.register("transport", "test", new CancellableRequest("1"));
        final AtomicBoolean cancellationNotified = new AtomicBoolean(false);

        taskManager.cancel(task, "test", () -> cancellationNotified.set(true));

        assertTrue(secondListenerCalled.get());
        assertTrue(task.isCancelled());
        taskManager.unregister(task);
        assertTrue(cancellationNotified.get());
    }

    public void testUnregisterWithoutOutcomeGivesOutcomeListenerNull() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicReference<TaskOutcome> seen = new AtomicReference<>(TaskOutcome.SUCCESS);
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> seen.set(outcome), "test"));
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task);

        assertNull(seen.get());
    }

    @TestLogging(value = "org.opensearch.tasks.TaskManager:DEBUG", reason = "checks the level of repeated listener failures")
    public void testRepeatedListenerFailureLoggedAtErrorOnce() throws Exception {
        final TaskManager taskManager = taskManagerOnNode("local");
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCancelled(CancellableTask task) {
                throw new RuntimeException("listener boom");
            }

            @Override
            public void onTaskCompleted(Task task) {
                throw new RuntimeException("listener boom");
            }
        });
        final CancellableTask task = (CancellableTask) taskManager.register("transport", "test", new CancellableRequest("1"));
        final Logger taskManagerLogger = LogManager.getLogger(TaskManager.class);

        try (MockLogAppender appender = MockLogAppender.createForLoggers(taskManagerLogger)) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation("first", TaskManager.class.getName(), Level.ERROR, "*failed on task cancelled*")
            );
            taskManager.cancel(task, "test", () -> {});
            appender.assertAllExpectationsMatched();
        }
        try (MockLogAppender appender = MockLogAppender.createForLoggers(taskManagerLogger)) {
            appender.addExpectation(
                new MockLogAppender.UnseenEventExpectation("later", TaskManager.class.getName(), Level.ERROR, "*failed on task completed*")
            );
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation("later", TaskManager.class.getName(), Level.DEBUG, "*failed on task completed*")
            );
            taskManager.unregister(task);
            appender.assertAllExpectationsMatched();
        }
    }

    @TestLogging(value = "org.opensearch.tasks.TaskManager:DEBUG", reason = "checks the level of repeated listener failures")
    public void testRepeatedResponseDeliveredFailureLoggedAtErrorOnce() throws Exception {
        final TaskManager taskManager = taskManagerOnNode("local");
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                throw new RuntimeException("listener boom");
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);
        final Logger taskManagerLogger = LogManager.getLogger(TaskManager.class);

        try (MockLogAppender appender = MockLogAppender.createForLoggers(taskManagerLogger)) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "first",
                    TaskManager.class.getName(),
                    Level.ERROR,
                    "*failed on response delivered*"
                )
            );
            taskManager.onTaskResponseDelivered(task);
            appender.assertAllExpectationsMatched();
        }
        try (MockLogAppender appender = MockLogAppender.createForLoggers(taskManagerLogger)) {
            appender.addExpectation(
                new MockLogAppender.UnseenEventExpectation(
                    "later",
                    TaskManager.class.getName(),
                    Level.ERROR,
                    "*failed on response delivered*"
                )
            );
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "later",
                    TaskManager.class.getName(),
                    Level.DEBUG,
                    "*failed on response delivered*"
                )
            );
            taskManager.onTaskResponseDelivered(task);
            appender.assertAllExpectationsMatched();
        }
    }

    public void testOutcomeListenerReceivesTaskOfEnabledAction() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final List<String> seen = new CopyOnWriteArrayList<>();
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> seen.add(task.getAction()), "action-a"));
        taskManager.unregister(taskManager.register("transport", "action-a", new CancellableRequest("1")), TaskOutcome.SUCCESS);

        assertEquals(List.of("action-a"), seen);
    }

    public void testOutcomeListenerSkipsTaskOfOtherAction() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final List<String> asked = new CopyOnWriteArrayList<>();
        final AtomicBoolean completed = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                asked.add(action);
                return "action-a".equals(action);
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                completed.set(true);
            }
        });
        final Task task = taskManager.register("transport", "action-b", new CancellableRequest("1"));

        assertSame(task, taskManager.unregister(task, TaskOutcome.SUCCESS));
        assertEquals(List.of("action-b"), asked);
        assertFalse(completed.get());
    }

    public void testUnregisterWithoutOutcomeListenerDoesNotReadAction() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicInteger actionReads = new AtomicInteger();
        final Task task = new Task(1, "transport", "action-a", "", TaskId.EMPTY_TASK_ID, Collections.emptyMap()) {
            @Override
            public String getAction() {
                actionReads.incrementAndGet();
                return super.getAction();
            }
        };

        taskManager.unregister(task, TaskOutcome.SUCCESS);

        assertEquals(0, actionReads.get());
    }

    public void testOutcomeListenersReceiveOnlyTheirActions() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final List<String> first = new CopyOnWriteArrayList<>();
        final List<String> second = new CopyOnWriteArrayList<>();
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> first.add(task.getAction()), "action-a", "action-b"));
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> second.add(task.getAction()), "action-b"));
        for (String action : List.of("action-a", "action-b", "action-c")) {
            taskManager.unregister(taskManager.register("transport", action, new CancellableRequest(action)), TaskOutcome.SUCCESS);
        }

        assertEquals(List.of("action-a", "action-b"), first);
        assertEquals(List.of("action-b"), second);
    }

    public void testOutcomeListenerFollowsActionsChangedAtRuntime() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicReference<Set<String>> enabled = new AtomicReference<>(Set.of());
        final List<String> seen = new CopyOnWriteArrayList<>();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return enabled.get().contains(action);
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                seen.add(task.getAction());
            }
        });

        taskManager.unregister(taskManager.register("transport", "action-a", new CancellableRequest("1")), TaskOutcome.SUCCESS);
        enabled.set(Set.of("action-a"));
        taskManager.unregister(taskManager.register("transport", "action-a", new CancellableRequest("2")), TaskOutcome.SUCCESS);
        enabled.set(Set.of());
        taskManager.unregister(taskManager.register("transport", "action-a", new CancellableRequest("3")), TaskOutcome.SUCCESS);

        assertEquals(List.of("action-a"), seen);
    }

    public void testOutcomeListenerEnabledCheckFailureDoesNotSkipOtherListeners() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean secondCalled = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                throw new RuntimeException("listener boom");
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}
        });
        taskManager.addTaskOutcomeListener(outcomeListener((task, outcome) -> secondCalled.set(true), "test"));
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));

        assertSame(task, taskManager.unregister(task, TaskOutcome.SUCCESS));
        assertTrue(secondCalled.get());
        assertNull(taskManager.getTask(task.getId()));
    }

    public void testOnTaskResponseDeliveredSkipsListenerNotEnabledForAction() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final List<String> delivered = new CopyOnWriteArrayList<>();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return "action-a".equals(action);
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.add(task.getAction());
            }
        });
        for (String action : List.of("action-a", "action-b")) {
            final Task task = taskManager.register("transport", action, new CancellableRequest(action));
            taskManager.unregister(task, TaskOutcome.SUCCESS);
            taskManager.onTaskResponseDelivered(task);
        }

        assertEquals(List.of("action-a"), delivered);
    }

    public void testOnTaskResponseDeliveredFollowsCompletionWhenEnabledAnswerChanges() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean enabled = new AtomicBoolean();
        final List<String> events = new CopyOnWriteArrayList<>();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return enabled.get();
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                events.add("completed-" + task.getId());
            }

            @Override
            public void onTaskResponseDelivered(Task task) {
                events.add("delivered-" + task.getId());
            }
        });

        enabled.set(true);
        final Task first = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(first, TaskOutcome.SUCCESS);
        enabled.set(false);
        taskManager.onTaskResponseDelivered(first);

        final Task second = taskManager.register("transport", "test", new CancellableRequest("2"));
        taskManager.unregister(second, TaskOutcome.SUCCESS);
        enabled.set(true);
        taskManager.onTaskResponseDelivered(second);

        assertEquals(List.of("completed-" + first.getId(), "delivered-" + first.getId()), events);
    }

    public void testOnTaskResponseDeliveredSkipsTaskWithoutCompletion() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean delivered = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.set(true);
            }
        });
        taskManager.onTaskResponseDelivered(taskManager.register("transport", "test", new CancellableRequest("1")));

        assertFalse(delivered.get());
    }

    public void testOnTaskResponseDeliveredReachesListenerWhoseCompletionThrew() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean delivered = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                throw new RuntimeException("listener boom");
            }

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.set(true);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);
        taskManager.onTaskResponseDelivered(task);

        assertTrue("a listener whose onTaskCompleted threw still gets the delivered event to clean up", delivered.get());
    }

    public void testOnTaskResponseDeliveredEnabledCheckFailureDoesNotSkipOtherListeners() {
        final TaskManager taskManager = taskManagerOnNode("local");
        final AtomicBoolean secondDelivered = new AtomicBoolean();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                throw new RuntimeException("listener boom");
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}
        });
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                secondDelivered.set(true);
            }
        });
        final Task task = taskManager.register("transport", "test", new CancellableRequest("1"));
        taskManager.unregister(task, TaskOutcome.SUCCESS);
        taskManager.onTaskResponseDelivered(task);

        assertTrue(secondDelivered.get());
    }

    /** A {@link TaskOutcomeListener} enabled for {@code actions} that hands each completion to {@code onCompleted}. */
    public static TaskOutcomeListener outcomeListener(BiConsumer<Task, TaskOutcome> onCompleted, String... actions) {
        final Set<String> enabled = Set.of(actions);
        return new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return enabled.contains(action);
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                onCompleted.accept(task, outcome);
            }
        };
    }

    /** A task manager on a node with id {@code nodeId}, as it is once the node has applied a cluster state. */
    private TaskManager taskManagerOnNode(String nodeId) {
        final TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        final DiscoveryNode node = new DiscoveryNode(nodeId, buildNewFakeTransportAddress(), Version.CURRENT);
        final ClusterState state = ClusterState.builder(new ClusterName("test"))
            .nodes(DiscoveryNodes.builder().add(node).localNodeId(nodeId))
            .build();
        taskManager.applyClusterState(new ClusterChangedEvent("test", state, ClusterState.EMPTY_STATE));
        return taskManager;
    }
}
