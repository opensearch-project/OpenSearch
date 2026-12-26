/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.common.lease.Releasable;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class CancellableTaskTests extends OpenSearchTestCase {

    public void testCallbacksRunOnceWhenTheTaskIsCancelled() {
        CancellableTask task = newTask();
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        // A callback may take its own locks, so it must not run under the task's monitor.
        task.addOnCancelledCallback(() -> {
            assertFalse(Thread.holdsLock(task));
            first.incrementAndGet();
        });
        task.addOnCancelledCallback(second::incrementAndGet);
        assertEquals(0, first.get());

        task.cancel("test");
        task.cancel("again");
        assertEquals(1, first.get());
        assertEquals(1, second.get());
    }

    public void testCallbackRunsRightAwayWhenTheTaskIsAlreadyCancelled() {
        CancellableTask task = newTask();
        task.cancel("test");
        AtomicInteger runs = new AtomicInteger();
        task.addOnCancelledCallback(() -> {
            assertFalse(Thread.holdsLock(task));
            runs.incrementAndGet();
        });
        assertEquals(1, runs.get());
    }

    public void testRemovedCallbackDoesNotRun() {
        CancellableTask task = newTask();
        AtomicInteger removed = new AtomicInteger();
        AtomicInteger kept = new AtomicInteger();
        task.addOnCancelledCallback(kept::incrementAndGet);
        task.addOnCancelledCallback(removed::incrementAndGet).close();

        task.cancel("test");
        assertEquals(0, removed.get());
        assertEquals(1, kept.get());
    }

    public void testClosingACallbackThatCancellationPickedUpDoesNotStopIt() {
        CancellableTask task = newTask();
        AtomicReference<Releasable> second = new AtomicReference<>();
        AtomicInteger runs = new AtomicInteger();
        task.addOnCancelledCallback(() -> second.get().close());
        second.set(task.addOnCancelledCallback(runs::incrementAndGet));

        task.cancel("test");
        assertEquals(1, runs.get());
    }

    public void testCallbacksRunAfterOnCancelledEvenWhenItThrows() {
        List<String> calls = new ArrayList<>();
        CancellableTask task = new CancellableTask(1, "type", "action", "description", TaskId.EMPTY_TASK_ID, Collections.emptyMap()) {
            @Override
            public boolean shouldCancelChildrenOnCancellation() {
                return false;
            }

            @Override
            protected void onCancelled() {
                calls.add("onCancelled");
                throw new IllegalStateException("onCancelled failed");
            }
        };
        task.addOnCancelledCallback(() -> calls.add("callback"));

        expectThrows(IllegalStateException.class, () -> task.cancel("test"));
        assertEquals(List.of("onCancelled", "callback"), calls);
    }

    public void testFailingCallbackDoesNotStopTheOthers() {
        CancellableTask task = newTask();
        AtomicInteger runs = new AtomicInteger();
        task.addOnCancelledCallback(() -> { throw new IllegalStateException("callback failed"); });
        task.addOnCancelledCallback(runs::incrementAndGet);

        task.cancel("test");
        assertEquals(1, runs.get());
    }

    private static CancellableTask newTask() {
        return new CancellableTask(1, "type", "action", "description", TaskId.EMPTY_TASK_ID, Collections.emptyMap()) {
            @Override
            public boolean shouldCancelChildrenOnCancellation() {
                return false;
            }
        };
    }
}
