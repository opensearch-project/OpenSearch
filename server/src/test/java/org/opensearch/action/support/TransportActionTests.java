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
import org.opensearch.tasks.TaskOutcome;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests the task-event wiring {@link TransportAction#execute} adds: the outcome passed to
 * {@code unregister}, fired once including on the path where the delegate throws.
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

    public void testSuccessOutcomeIsCarriedToCompletion() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicReference<TaskOutcome> outcome = new AtomicReference<>();
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                outcome.set(o);
            }
        });

        action(taskManager, false).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {}

            @Override
            public void onFailure(Exception e) {}
        });

        assertNotNull(outcome.get());
        assertTrue("success outcome is carried to completion", outcome.get().isSuccess());
    }

    public void testFailureOutcomeIsCarriedToCompletion() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicReference<TaskOutcome> outcome = new AtomicReference<>();
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                outcome.set(o);
            }
        });

        action(taskManager, true).execute(new TestRequest(), new ActionListener<>() {
            @Override
            public void onResponse(TestResponse response) {}

            @Override
            public void onFailure(Exception e) {}
        });

        assertNotNull(outcome.get());
        assertFalse(outcome.get().isSuccess());
        assertTrue(outcome.get().getFailure() instanceof IllegalStateException);
    }

    /** Registers a listener counting onTaskCompleted(Task, TaskOutcome). */
    private static void register(TaskManager taskManager, AtomicInteger completed) {
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task, TaskOutcome o) {
                completed.incrementAndGet();
            }
        });
    }

    /**
     * M1: when the delegate's onResponse throws synchronously, RequestFilterChain.proceed re-invokes
     * the wrapper's onFailure. Completion must still fire exactly once.
     */
    public void testCompletionFiresOnceWhenDelegateOnResponseThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        register(taskManager, completed);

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
    }

    /** Same as above for the {@link TaskListener} execute overload. */
    public void testCompletionFiresOnceWhenDelegateOnResponseThrows_taskListener() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        register(taskManager, completed);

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
    }

    /**
     * M1 symmetric variant: when the delegate's onFailure throws synchronously, the same re-entry
     * occurs. Completion must still fire exactly once.
     */
    public void testCompletionFiresOnceWhenDelegateOnFailureThrows() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        AtomicInteger completed = new AtomicInteger();
        register(taskManager, completed);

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
    }

    public void testCompletionListenerExceptionDoesNotReachCaller() {
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        taskManager.addTaskEventListeners(new TaskManager.TaskEventListeners() {
            @Override
            public void onTaskCompleted(Task task, TaskOutcome outcome) {
                throw new RuntimeException("listener boom");
            }
        });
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
}
