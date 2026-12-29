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
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.node.Node;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskListener;
import org.opensearch.tasks.TaskManager;
import org.opensearch.tasks.TaskManagerTests;
import org.opensearch.tasks.TaskOutcome;
import org.opensearch.tasks.TaskOutcomeListener;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests the task-event wiring {@link TransportAction#execute} adds: the outcome passed to
 * {@code unregister} and {@code onTaskResponseDelivered} fired after the delegate listener, including
 * on the path where the delegate throws.
 */
public class TransportActionTests extends OpenSearchTestCase {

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
        return new TransportAction<TestRequest, TestResponse>("internal:test", new ActionFilters(Collections.emptySet()), taskManager) {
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

    public void testResponseDeliveredFiresOnceAfterDelegateCarryingSuccessOutcome() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicReference<TaskOutcome> outcome = new AtomicReference<>();
        AtomicInteger delivered = new AtomicInteger();
        AtomicBoolean delegateRanBeforeEvent = new AtomicBoolean(false);
        AtomicBoolean delegateRan = new AtomicBoolean(false);
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                outcome.set(o);
            }

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.incrementAndGet();
                delegateRanBeforeEvent.set(delegateRan.get());
            }
        });

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                delegateRan.set(true);
            }

            @Override
            public void onFailure(Exception e) {}
        });

        assertEquals("response-delivered fires exactly once", 1, delivered.get());
        assertTrue("response-delivered fires after the delegate listener", delegateRanBeforeEvent.get());
        assertNotNull(outcome.get());
        assertTrue("success outcome is carried to completion", outcome.get().isSuccess());
    }

    public void testResponseDeliveredFiresOnceOnFailureOutcome() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicReference<TaskOutcome> outcome = new AtomicReference<>();
        AtomicInteger delivered = new AtomicInteger();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                outcome.set(o);
            }

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.incrementAndGet();
            }
        });

        action(taskManager, true).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {}

            @Override
            public void onFailure(Exception e) {}
        });

        assertEquals(1, delivered.get());
        assertNotNull(outcome.get());
        assertFalse(outcome.get().isSuccess());
        assertTrue(outcome.get().getFailure() instanceof IllegalStateException);
    }

    public void testResponseDeliveredFiresEvenWhenDelegateThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger delivered = new AtomicInteger();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.incrementAndGet();
            }
        });

        expectThrows(RuntimeException.class, () -> action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                throw new RuntimeException("delegate onResponse failed");
            }

            @Override
            public void onFailure(Exception e) {
                throw new RuntimeException("delegate onFailure failed");
            }
        }));

        assertEquals("response-delivered fires exactly once even when the delegate throws", 1, delivered.get());
    }

    /** Registers a listener counting onTaskCompleted(Task, TaskOutcome) and onTaskResponseDelivered. */
    private static void register(TaskManager taskManager, AtomicInteger completed, AtomicInteger delivered) {
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                completed.incrementAndGet();
            }

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.incrementAndGet();
            }
        });
    }

    /**
     * When the delegate's onResponse throws synchronously, RequestFilterChain.proceed re-invokes
     * the wrapper's onFailure. The task-manager side effects must still fire exactly once.
     */
    public void testCompletionAndDeliveredFireOnceWhenDelegateOnResponseThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();
        register(taskManager, completed, delivered);

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                throw new RuntimeException("delegate onResponse failed");
            }

            @Override
            public void onFailure(Exception e) {
                // swallow the re-dispatched failure so execute returns normally
            }
        });

        assertEquals("onTaskCompleted fires once", 1, completed.get());
        assertEquals("onTaskResponseDelivered fires once", 1, delivered.get());
    }

    /** Same as above for the {@link TaskListener} execute overload. */
    public void testCompletionAndDeliveredFireOnceWhenDelegateOnResponseThrows_taskListener() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();
        register(taskManager, completed, delivered);

        action(taskManager, false).execute(new TestRequest(), new TaskListener<TestResponse>() {
            @Override
            public void onResponse(Task task, TestResponse response) {
                throw new RuntimeException("delegate onResponse failed");
            }

            @Override
            public void onFailure(Task task, Exception e) {
                // swallow the re-dispatched failure so execute returns normally
            }
        });

        assertEquals("onTaskCompleted fires once", 1, completed.get());
        assertEquals("onTaskResponseDelivered fires once", 1, delivered.get());
    }

    /**
     * Symmetric variant: when the delegate's onFailure throws synchronously, the same re-entry
     * occurs. The task-manager side effects must still fire exactly once.
     */
    public void testCompletionAndDeliveredFireOnceWhenDelegateOnFailureThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();
        register(taskManager, completed, delivered);

        try {
            action(taskManager, true).execute(new TestRequest(), new ActionListener<>() {
                @Override
                public void onResponse(TestResponse response) {}

                @Override
                public void onFailure(Exception e) {
                    throw new RuntimeException("delegate onFailure failed");
                }
            });
        } catch (RuntimeException expected) {
            // the re-dispatched delegate onFailure throw propagates out
        }

        assertEquals("onTaskCompleted fires once", 1, completed.get());
        assertEquals("onTaskResponseDelivered fires once", 1, delivered.get());
    }

    public void testCompletionListenerExceptionDoesNotReachCaller() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        taskManager.addTaskOutcomeListener(
            TaskManagerTests.outcomeListener((task, outcome) -> { throw new RuntimeException("listener boom"); }, "internal:test")
        );
        AtomicInteger responses = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                responses.incrementAndGet();
            }

            @Override
            public void onFailure(Exception e) {
                failure.set(e);
            }
        });

        assertEquals(1, responses.get());
        assertNull(failure.get());
        assertTrue(taskManager.getTasks().isEmpty());
    }

    public void testResponseDeliveredFiresOnceWhenUnregisterThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet()) {
            @Override
            public Task unregister(Task task, TaskOutcome outcome) {
                super.unregister(task, outcome);
                throw new RuntimeException("unregister boom");
            }
        };
        AtomicInteger delivered = new AtomicInteger();
        taskManager.addTaskOutcomeListener(new TaskOutcomeListener() {
            @Override
            public boolean isEnabled(String action) {
                return true;
            }

            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {}

            @Override
            public void onTaskResponseDelivered(Task task) {
                delivered.incrementAndGet();
            }
        });
        AtomicInteger responses = new AtomicInteger();

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {
                responses.incrementAndGet();
            }

            @Override
            public void onFailure(Exception e) {}
        });

        assertEquals(1, responses.get());
        assertEquals("onTaskResponseDelivered fires once", 1, delivered.get());
    }
}
