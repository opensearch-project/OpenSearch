/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.support;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.node.Node;
import org.opensearch.tasks.ActionCompletionEvent;
import org.opensearch.tasks.ActionCompletionListener;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskAwareRequest;
import org.opensearch.tasks.TaskListener;
import org.opensearch.tasks.TaskManager;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Tests the action completion wiring {@link TransportAction#execute} adds: one start and one completion per
 * {@code execute(Request, ...)} call, after unregister and before the caller's listener, including on the path where the
 * delegate throws.
 */
public class TransportActionTests extends OpenSearchTestCase {

    private static final String ACTION = "internal:test";

    private ThreadPool threadPool;

    @Before
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new ThreadPool(Settings.builder().put(Node.NODE_NAME_SETTING.getKey(), "TransportActionTests").build());
    }

    @After
    public void tearDown() throws Exception {
        terminate(threadPool);
        super.tearDown();
    }

    static class TestRequest extends ActionRequest {
        @Override
        public ActionRequestValidationException validate() {
            return null;
        }
    }

    static class TestResponse extends ActionResponse {
        @Override
        public void writeTo(StreamOutput out) throws IOException {}
    }

    private TransportAction<TestRequest, TestResponse> action(TaskManager taskManager, boolean fail) {
        return new TransportAction<TestRequest, TestResponse>(ACTION, new ActionFilters(Collections.emptySet()), taskManager) {
            @Override
            protected void doExecute(Task task, TestRequest request, ActionListener<TestResponse> listener) {
                if (fail) {
                    listener.onFailure(new IllegalStateException("boom"));
                } else {
                    listener.onResponse(new TestResponse());
                }
            }
        };
    }

    private TaskManager taskManager() {
        return new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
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

    private static AtomicInteger countCompletions(TaskManager taskManager) {
        final AtomicInteger completed = new AtomicInteger();
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (event, state) -> completed.incrementAndGet()));
        return completed;
    }

    private static <T> ActionListener<T> noop() {
        return ActionListener.wrap(r -> {}, e -> {});
    }

    public void testSuccessReachesListenerWithItsState() {
        final TaskManager taskManager = taskManager();
        final AtomicReference<ActionCompletionEvent> event = new AtomicReference<>();
        final AtomicReference<String> state = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> "state:" + action, (e, s) -> {
            event.set(e);
            state.set(s);
        }));

        action(taskManager, false).execute(new TestRequest(), noop());

        assertEquals(ACTION, event.get().getAction());
        assertTrue(event.get().getOutcome().isSuccess());
        assertEquals("state:" + ACTION, state.get());
    }

    public void testFailureReachesListener() {
        final TaskManager taskManager = taskManager();
        final AtomicReference<ActionCompletionEvent> event = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> event.set(e)));

        action(taskManager, true).execute(new TestRequest(), noop());

        assertFalse(event.get().getOutcome().isSuccess());
        assertTrue(event.get().getOutcome().getFailure() instanceof IllegalStateException);
    }

    public void testTaskListenerOverloadStartsAndCompletesOnce() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger started = new AtomicInteger();
        final AtomicInteger completed = new AtomicInteger();
        taskManager.actionCompletions().addListener(listener(action -> {
            started.incrementAndGet();
            return Boolean.TRUE;
        }, (e, s) -> completed.incrementAndGet()));

        action(taskManager, false).execute(new TestRequest(), new TaskListener<TestResponse>() {
            @Override
            public void onResponse(Task task, TestResponse response) {}

            @Override
            public void onFailure(Task task, Exception e) {}
        });

        assertEquals(1, started.get());
        assertEquals(1, completed.get());
    }

    public void testNestedActionAlsoStarts() {
        final TaskManager taskManager = taskManager();
        final List<String> started = new CopyOnWriteArrayList<>();
        final List<String> completed = new CopyOnWriteArrayList<>();
        taskManager.actionCompletions().addListener(listener(action -> {
            started.add(action);
            return action;
        }, (e, s) -> completed.add(s)));
        final TransportAction<TestRequest, TestResponse> inner = action(taskManager, false);
        final TransportAction<TestRequest, TestResponse> outer = new TransportAction<TestRequest, TestResponse>(
            "internal:outer",
            new ActionFilters(Collections.emptySet()),
            taskManager
        ) {
            @Override
            protected void doExecute(Task task, TestRequest request, ActionListener<TestResponse> listener) {
                // What a NodeClient call from inside an action does: a new execute(Request, ...) on the same node.
                inner.execute(new TestRequest(), listener);
            }
        };

        outer.execute(new TestRequest(), noop());

        assertEquals(List.of("internal:outer", ACTION), started);
        assertEquals(List.of(ACTION, "internal:outer"), completed);
    }

    public void testEventCarriesTheRegisteredTaskId() {
        final TaskManager taskManager = taskManager();
        final AtomicReference<ActionCompletionEvent> event = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> event.set(e)));

        final Task task = action(taskManager, false).execute(new TestRequest(), noop());

        assertEquals(task.getId(), event.get().getTaskId());
    }

    public void testNothingStartsWhenRegisterThrows() {
        final TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet()) {
            @Override
            public Task register(String type, String action, TaskAwareRequest request) {
                throw new TaskCancelledException("Task cancelled before it started: banned");
            }
        };
        final AtomicInteger calls = new AtomicInteger();
        taskManager.actionCompletions().addListener(listener(action -> {
            calls.incrementAndGet();
            return Boolean.TRUE;
        }, (e, s) -> calls.incrementAndGet()));

        expectThrows(TaskCancelledException.class, () -> action(taskManager, false).execute(new TestRequest(), noop()));

        assertEquals(0, calls.get());
    }

    public void testFailureIsTheExceptionTheCallerGets() {
        final TaskManager taskManager = taskManager();
        final AtomicReference<ActionCompletionEvent> event = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> event.set(e)));
        final AtomicReference<Exception> callerFailure = new AtomicReference<>();

        action(taskManager, true).execute(new TestRequest(), ActionListener.wrap(r -> {}, callerFailure::set));

        assertNotNull(callerFailure.get());
        assertSame(callerFailure.get(), event.get().getOutcome().getFailure());
    }

    public void testValidationFailureIsRecorded() {
        final TaskManager taskManager = taskManager();
        final AtomicReference<ActionCompletionEvent> event = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> event.set(e)));
        final ActionRequestValidationException invalid = new ActionRequestValidationException();
        invalid.addValidationError("bad request");
        final AtomicReference<Exception> callerFailure = new AtomicReference<>();

        action(taskManager, false).execute(new TestRequest() {
            @Override
            public ActionRequestValidationException validate() {
                return invalid;
            }
        }, ActionListener.wrap(r -> {}, callerFailure::set));

        assertSame(invalid, callerFailure.get());
        assertFalse(event.get().getOutcome().isSuccess());
        assertSame(invalid, event.get().getOutcome().getFailure());
    }

    public void testStartedOnRequestThreadWithRequestContext() {
        final TaskManager taskManager = taskManager();
        final ThreadContext threadContext = threadPool.getThreadContext();
        final AtomicReference<String> seenHeader = new AtomicReference<>();
        taskManager.actionCompletions().addListener(listener(action -> threadContext.getHeader("caller"), (e, s) -> seenHeader.set(s)));

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("caller", "request-thread");
            action(taskManager, false).execute(new TestRequest(), noop());
        }

        assertEquals("request-thread", seenHeader.get());
    }

    public void testCompletedAfterUnregisterAndBeforeCallerListener() {
        for (boolean fail : new boolean[] { false, true }) {
            final TaskManager taskManager = taskManager();
            final List<String> order = new CopyOnWriteArrayList<>();
            taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
                @Override
                public void onTaskCompleted(Task task) {
                    order.add("unregister");
                }
            });
            taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> {
                order.add(taskManager.getTask(e.getTaskId()) == null ? "completed" : "completed while registered");
            }));

            action(taskManager, fail).execute(
                new TestRequest(),
                ActionListener.wrap(r -> order.add("caller onResponse"), e -> order.add("caller onFailure"))
            );

            assertEquals(List.of("unregister", "completed", fail ? "caller onFailure" : "caller onResponse"), order);
        }
    }

    public void testSkippedActionIsNotCompleted() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger completed = new AtomicInteger();
        taskManager.actionCompletions().addListener(listener(action -> null, (e, s) -> completed.incrementAndGet()));

        action(taskManager, false).execute(new TestRequest(), noop());

        assertEquals(0, completed.get());
    }

    public void testActionRunInsideAnExistingTaskIsNotTracked() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger started = new AtomicInteger();
        taskManager.actionCompletions().addListener(listener(action -> {
            started.incrementAndGet();
            return Boolean.TRUE;
        }, (e, s) -> {}));
        final TransportAction<TestRequest, TestResponse> action = action(taskManager, false);
        final Task task = taskManager.register("transport", ACTION, new TestRequest());

        action.execute(task, new TestRequest(), noop());

        assertEquals(0, started.get());
    }

    /**
     * When the delegate's onResponse throws synchronously, RequestFilterChain.proceed re-invokes the wrapper's onFailure.
     * The task must still be unregistered and completed exactly once.
     */
    public void testCompletionFiresOnceWhenDelegateOnResponseThrows() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger completed = countCompletions(taskManager);
        final AtomicInteger unregistered = new AtomicInteger();
        final AtomicInteger forwarded = new AtomicInteger();
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task) {
                unregistered.incrementAndGet();
            }
        });

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                throw new RuntimeException("delegate onResponse failed");
            }

            @Override
            public void onFailure(Exception e) {
                forwarded.incrementAndGet();
            }
        });

        assertEquals(1, unregistered.get());
        assertEquals(1, completed.get());
        assertEquals(1, forwarded.get());
    }

    /** Same as above for the {@link TaskListener} execute overload. */
    public void testCompletionFiresOnceWhenDelegateOnResponseThrows_taskListener() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger completed = countCompletions(taskManager);
        final AtomicInteger unregistered = new AtomicInteger();
        final AtomicInteger forwarded = new AtomicInteger();
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task) {
                unregistered.incrementAndGet();
            }
        });

        action(taskManager, false).execute(new TestRequest(), new TaskListener<TestResponse>() {
            @Override
            public void onResponse(Task task, TestResponse response) {
                throw new RuntimeException("delegate onResponse failed");
            }

            @Override
            public void onFailure(Task task, Exception e) {
                forwarded.incrementAndGet();
            }
        });

        assertEquals(1, unregistered.get());
        assertEquals(1, completed.get());
        assertEquals(1, forwarded.get());
    }

    /** When the delegate's onFailure throws synchronously, the same re-entry occurs. */
    public void testCompletionFiresOnceWhenDelegateOnFailureThrows() {
        final TaskManager taskManager = taskManager();
        final AtomicInteger completed = countCompletions(taskManager);

        expectThrows(RuntimeException.class, () -> action(taskManager, true).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {}

            @Override
            public void onFailure(Exception e) {
                throw new RuntimeException("delegate onFailure failed");
            }
        }));

        assertEquals(1, completed.get());
    }

    public void testListenerExceptionsDoNotReachCaller() {
        final TaskManager taskManager = taskManager();
        taskManager.actionCompletions().addListener(listener(action -> { throw new RuntimeException("start boom"); }, (e, s) -> {}));
        taskManager.actionCompletions().addListener(listener(action -> Boolean.TRUE, (e, s) -> { throw new RuntimeException("boom"); }));
        final AtomicInteger responses = new AtomicInteger();
        final AtomicReference<Exception> failure = new AtomicReference<>();

        action(taskManager, false).execute(new TestRequest(), ActionListener.wrap(r -> responses.incrementAndGet(), failure::set));

        assertEquals(1, responses.get());
        assertNull(failure.get());
        assertTrue(taskManager.getTasks().isEmpty());
    }
}
