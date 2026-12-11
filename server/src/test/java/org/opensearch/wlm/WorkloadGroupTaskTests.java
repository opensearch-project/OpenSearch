/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.common.collect.Tuple;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.wlm.WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER;
import static org.opensearch.wlm.WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class WorkloadGroupTaskTests extends OpenSearchTestCase {
    private ThreadPool threadPool;
    private WorkloadGroupTask sut;

    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        sut = new WorkloadGroupTask(123, "transport", "Search", "test task", null, Collections.emptyMap());
    }

    public void tearDown() throws Exception {
        super.tearDown();
        threadPool.shutdown();
    }

    public void testSuccessfulSetWorkloadGroupId() {
        sut.setWorkloadGroupId(threadPool.getThreadContext());
        assertEquals(DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get(), sut.getWorkloadGroupId());

        threadPool.getThreadContext().putHeader(WORKLOAD_GROUP_ID_HEADER, "akfanglkaglknag2332");

        sut.setWorkloadGroupId(threadPool.getThreadContext());
        assertEquals("akfanglkaglknag2332", sut.getWorkloadGroupId());
    }

    @SuppressWarnings("unchecked")
    public void testWorkloadGroupIsNotSetBeforeItsIdIsAssigned() throws Exception {
        final String workloadGroupId = "workload_group_id";
        final CountDownLatch headerLookupStarted = new CountDownLatch(1);
        final CountDownLatch headerLookupReleased = new CountDownLatch(1);
        final Map<String, String> requestHeaders = mock(Map.class);
        when(requestHeaders.isEmpty()).thenReturn(false);
        when(requestHeaders.get(WORKLOAD_GROUP_ID_HEADER)).thenAnswer(invocation -> {
            headerLookupStarted.countDown();
            headerLookupReleased.await();
            return workloadGroupId;
        });
        final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        final Thread writer = new Thread(() -> {
            threadContext.setHeaders(new Tuple<>(requestHeaders, Collections.emptyMap()));
            sut.setWorkloadGroupId(threadContext);
        });
        writer.start();
        try {
            assertTrue("the writer never looked up the header", headerLookupStarted.await(10, TimeUnit.SECONDS));
            assertFalse("the task is marked as set before its workload group id is assigned", sut.isWorkloadGroupSet());
        } finally {
            headerLookupReleased.countDown();
            writer.join();
        }
        assertTrue(sut.isWorkloadGroupSet());
        assertEquals(workloadGroupId, sut.getWorkloadGroupId());
    }

    public void testThrottlePrincipalIsPerTaskAndNotAHeader() {
        assertNull("an absent principal must read as null so username/role throttling fails open", sut.getThrottlePrincipal());

        sut.setThrottlePrincipal("username|alice");
        assertEquals("username|alice", sut.getThrottlePrincipal());

        // _msearch sub-requests share a thread context, so the principal is per task to avoid cross-billing.
        WorkloadGroupTask other = new WorkloadGroupTask(124, "transport", "Search", "test task", null, Collections.emptyMap());
        assertNull(other.getThrottlePrincipal());

        // Not in the header maps, which are serialized to every shard and remote cluster.
        assertNull(sut.getHeader("workloadGroupPrincipal"));
        assertNull(threadPool.getThreadContext().getHeader("workloadGroupPrincipal"));
    }

    public void testAlreadyCancelledCallbackRunsOutsideTaskMonitor() {
        // The callback (the queue's eviction) takes a bucket lock and dispatches to an executor, so it must not run while
        // holding the task's monitor.
        sut.cancel("test");
        AtomicBoolean heldMonitor = new AtomicBoolean(true);
        sut.addOnCancelledCallback(() -> heldMonitor.set(Thread.holdsLock(sut)));
        assertFalse(heldMonitor.get());
    }

    public void testClosedCallbackHandleDoesNotFireOnCancel() {
        AtomicInteger fired = new AtomicInteger(0);
        sut.addOnCancelledCallback(fired::incrementAndGet).close();
        sut.cancel("test");
        assertEquals("a deregistered callback does not fire", 0, fired.get());
    }

    public void testCallbackFiresWhenASubclassOverridesOnCancelledWithoutSuper() {
        // The asynchronous search plugin's task overrides onCancelled() without calling super.
        AtomicInteger subclassHookRuns = new AtomicInteger(0);
        WorkloadGroupTask task = new WorkloadGroupTask(125, "transport", "Search", "test task", null, Collections.emptyMap()) {
            @Override
            protected void onCancelled() {
                subclassHookRuns.incrementAndGet();
            }
        };
        AtomicInteger fired = new AtomicInteger(0);
        task.addOnCancelledCallback(fired::incrementAndGet);
        assertEquals("the callback waits for cancellation", 0, fired.get());
        task.cancel("test");
        task.cancel("again");
        assertEquals("the registered callback fires once", 1, fired.get());
        assertEquals("the subclass's own hook still runs once", 1, subclassHookRuns.get());
    }

    public void testCallbackFiresWhenASubclassOnCancelledThrows() {
        WorkloadGroupTask task = new WorkloadGroupTask(126, "transport", "Search", "test task", null, Collections.emptyMap()) {
            @Override
            protected void onCancelled() {
                throw new IllegalStateException("subclass hook failed");
            }
        };
        AtomicInteger fired = new AtomicInteger(0);
        task.addOnCancelledCallback(fired::incrementAndGet);
        expectThrows(IllegalStateException.class, () -> task.cancel("test"));
        assertTrue(task.isCancelled());
        assertEquals(1, fired.get());
    }
}
