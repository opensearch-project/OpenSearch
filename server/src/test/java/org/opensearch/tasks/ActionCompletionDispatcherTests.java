/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;

public class ActionCompletionDispatcherTests extends OpenSearchTestCase {

    private ThreadPool threadPool;

    @Before
    public void setUpThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void tearDownThreadPool() {
        terminate(threadPool);
    }

    private ActionCompletionDispatcher dispatcher() {
        return new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet()).actionCompletions();
    }

    public void testStartWithoutListenersReturnsNull() {
        assertNull(dispatcher().start(task("action-a")));
    }

    public void testStartReturnsNullWhenEveryListenerSkips() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final List<String> asked = new CopyOnWriteArrayList<>();
        dispatcher.addListener(listener(action -> {
            asked.add(action);
            return null;
        }, (event, state) -> fail("skipped action must not complete")));

        assertNull(dispatcher.start(task("action-a")));
        assertEquals(List.of("action-a"), asked);
    }

    public void testCompleteGivesEachListenerItsOwnState() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final List<String> completed = new CopyOnWriteArrayList<>();
        dispatcher.addListener(listener(action -> "first:" + action, (event, state) -> completed.add(state)));
        dispatcher.addListener(listener(action -> null, (event, state) -> completed.add("skipped")));
        dispatcher.addListener(listener(action -> "third:" + action, (event, state) -> completed.add(state)));

        dispatcher.start(task("action-a")).complete(task("action-a"), null);

        assertEquals(List.of("first:action-a", "third:action-a"), completed);
    }

    public void testListenerAddedAfterStartDoesNotCompleteThatAction() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final List<String> completed = new CopyOnWriteArrayList<>();
        dispatcher.addListener(listener(action -> "first", (event, state) -> completed.add(state)));
        final ActionCompletionDispatcher.Tracker tracker = dispatcher.start(task("action-a"));
        dispatcher.addListener(listener(action -> "second", (event, state) -> completed.add(state)));

        tracker.complete(task("action-a"), null);

        assertEquals(List.of("first"), completed);
    }

    public void testEventDescribesTheCompletedTask() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final AtomicReference<ActionCompletionEvent> seen = new AtomicReference<>();
        dispatcher.addListener(listener(action -> Boolean.TRUE, (event, state) -> seen.set(event)));
        final Map<String, String> headers = new HashMap<>(Map.of(Task.X_OPAQUE_ID, "opaque"));
        final TaskId parent = new TaskId("node", 7);
        final CancellableTask task = new CancellableTask(42, "transport", "action-a", "the description", parent, headers) {
            @Override
            public boolean shouldCancelChildrenOnCancellation() {
                return false;
            }
        };
        task.cancel("by test");
        final Exception failure = new IllegalStateException("boom");

        dispatcher.start(task).complete(task, failure);
        headers.put("later", "value");

        final ActionCompletionEvent event = seen.get();
        assertEquals("action-a", event.getAction());
        assertEquals(42, event.getTaskId());
        assertEquals(parent, event.getParentTaskId());
        assertEquals("the description", event.getDescription());
        assertEquals(task.getStartTime(), event.getStartTime());
        assertEquals(task.getStartTimeNanos(), event.getStartTimeNanos());
        assertTrue(event.getRunningTimeNanos() >= 0);
        assertEquals(Map.of(Task.X_OPAQUE_ID, "opaque"), event.getHeaders());
        expectThrows(UnsupportedOperationException.class, () -> event.getHeaders().put("k", "v"));
        assertTrue(event.isCancelled());
        assertEquals("by test", event.getCancellationReason());
        assertNotNull(event.getResourceUsage());
        assertFalse(event.getOutcome().isSuccess());
        assertSame(failure, event.getOutcome().getFailure());
    }

    public void testEventDoesNotFollowTheTaskAfterCompletion() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final AtomicReference<ActionCompletionEvent> seen = new AtomicReference<>();
        dispatcher.addListener(listener(action -> Boolean.TRUE, (event, state) -> seen.set(event)));
        final CancellableTask task = new CancellableTask(1, "transport", "action-a", "", TaskId.EMPTY_TASK_ID, Map.of()) {
            @Override
            public boolean shouldCancelChildrenOnCancellation() {
                return false;
            }
        };

        dispatcher.start(task).complete(task, null);
        task.cancel("after completion");

        assertFalse(seen.get().isCancelled());
        assertNull(seen.get().getCancellationReason());
    }

    public void testEventOfSuccessfulUncancelledTask() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final AtomicReference<ActionCompletionEvent> seen = new AtomicReference<>();
        dispatcher.addListener(listener(action -> Boolean.TRUE, (event, state) -> seen.set(event)));

        dispatcher.start(task("action-a")).complete(task("action-a"), null);

        assertSame(TaskOutcome.SUCCESS, seen.get().getOutcome());
        assertFalse(seen.get().isCancelled());
        assertNull(seen.get().getCancellationReason());
        assertEquals(TaskId.EMPTY_TASK_ID, seen.get().getParentTaskId());
    }

    public void testListenerFailuresDoNotSkipOtherListeners() {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        final List<String> completed = new CopyOnWriteArrayList<>();
        dispatcher.addListener(listener(action -> { throw new RuntimeException("start boom"); }, (event, state) -> completed.add("a")));
        dispatcher.addListener(listener(action -> "b", (event, state) -> { throw new RuntimeException("complete boom"); }));
        dispatcher.addListener(listener(action -> "c", (event, state) -> completed.add(state)));

        dispatcher.start(task("action-a")).complete(task("action-a"), null);

        assertEquals(List.of("c"), completed);
    }

    @TestLogging(value = "org.opensearch.tasks.TaskManager:DEBUG", reason = "checks the level of repeated listener failures")
    public void testRepeatedListenerFailureLoggedAtErrorOnce() throws Exception {
        final ActionCompletionDispatcher dispatcher = dispatcher();
        dispatcher.addListener(listener(action -> "s", (event, state) -> { throw new RuntimeException("complete boom"); }));
        final String loggerName = TaskManager.class.getName();

        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(loggerName))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation("first", loggerName, Level.ERROR, "*failed on action completed*")
            );
            dispatcher.start(task("action-a")).complete(task("action-a"), null);
            appender.assertAllExpectationsMatched();
        }
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(loggerName))) {
            appender.addExpectation(new MockLogAppender.UnseenEventExpectation("later", loggerName, Level.ERROR, "*"));
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation("later", loggerName, Level.DEBUG, "*failed on action completed*")
            );
            dispatcher.start(task("action-a")).complete(task("action-a"), null);
            appender.assertAllExpectationsMatched();
        }
    }

    private static Task task(String action) {
        return new Task(1, "transport", action, "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static <S> ActionCompletionListener<S> listener(
        Function<String, S> onStarted,
        BiConsumer<ActionCompletionEvent, S> onCompleted
    ) {
        return new ActionCompletionListener<>() {
            @Override
            public S onActionStarted(String action) {
                return onStarted.apply(action);
            }

            @Override
            public void onActionCompleted(ActionCompletionEvent event, S state) {
                onCompleted.accept(event, state);
            }
        };
    }
}
