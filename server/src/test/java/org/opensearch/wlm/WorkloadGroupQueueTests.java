/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.search.SearchTask;
import org.opensearch.core.action.ActionListener;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class WorkloadGroupQueueTests extends OpenSearchTestCase {

    private static final AtomicLong TASK_IDS = new AtomicLong();

    private static WorkloadGroupTask task() {
        return new SearchTask(TASK_IDS.incrementAndGet(), "", "", () -> "", null, null);
    }

    private static WorkloadGroupQueue.QueuedRequest req(String bucketKey) {
        return new WorkloadGroupQueue.QueuedRequest(ActionListener.wrap(r -> {}, e -> {}), bucketKey, task(), 0L);
    }

    private static WorkloadGroupQueue.QueuedRequest pending(String bucketKey) {
        return WorkloadGroupQueue.QueuedRequest.pendingAcquire(ActionListener.wrap(r -> {}, e -> {}), bucketKey, task());
    }

    public void testBucketCapacityReflectsCurrentSizePerCall() {
        // The cap is re-read per offer (dynamic queue.size_per_bucket), not frozen at construction.
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        assertTrue(queue.offer(req("g:group"), 5)); // bucket depth 1, cap 5
        assertTrue(queue.offer(req("g:group"), 5)); // bucket depth 2, cap 5
        // Cap lowered to 2 mid-flight. The bucket already holds 2, so the next offer is rejected immediately. Requests
        // already parked are not evicted.
        assertFalse(queue.offer(req("g:group"), 2));
        assertEquals(2, queue.depth());
        // Cap raised to 3, so a further offer now succeeds.
        assertTrue(queue.offer(req("g:group"), 3));
        assertEquals(3, queue.depth());
    }

    public void testCapacityIsPerBucketNotSharedAcrossBuckets() {
        // Each bucket gets its own size_per_bucket budget for cross-principal fairness, so one principal filling its queue
        // cannot deny another principal capacity.
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        assertTrue(queue.offer(req("g:username:alice"), 2));
        assertTrue(queue.offer(req("g:username:alice"), 2));
        assertFalse(queue.offer(req("g:username:alice"), 2)); // alice's own bucket is full
        // bob and carol are unaffected by alice saturating hers.
        assertTrue(queue.offer(req("g:username:bob"), 2));
        assertTrue(queue.offer(req("g:username:bob"), 2));
        assertTrue(queue.offer(req("g:username:carol"), 2));
        assertEquals(5, queue.depth());
    }

    public void testPendingAcquireDoesNotConsumeBucketWaitingCapacity() {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        WorkloadGroupQueue.QueuedRequest waiting = req("g:group");
        WorkloadGroupQueue.QueuedRequest pending1 = pending("g:group");
        WorkloadGroupQueue.QueuedRequest pending2 = pending("g:group");

        assertTrue(queue.offer(waiting, 1));
        assertTrue(queue.offerPendingAcquire(pending1));
        assertTrue(queue.offerPendingAcquire(pending2));
        assertEquals(3, queue.retainedDepth());
        assertEquals(1, queue.depth());

        // Only the move to WAITING takes queue.size_per_bucket room. A full bucket removes the exact pending request.
        assertEquals(WorkloadGroupQueue.WaitingTransition.BUCKET_FULL, queue.transitionToWaiting(pending1, 1, 10L));
        assertEquals(2, queue.retainedDepth());
        assertEquals(1, queue.depth());
        assertSame(waiting, queue.pollOldest("g:group"));

        assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, queue.transitionToWaiting(pending2, 1, 20L));
        assertEquals(1, queue.retainedDepth());
        assertEquals(1, queue.depth());
        assertSame(pending2, queue.pollOldest("g:group"));
    }

    public void testGroupCeilingCountsPendingAndWaitingAcrossBuckets() {
        // MAX_GROUP_QUEUE_DEPTH holds across buckets and counts requests in both states. A rejection must leave no empty
        // bucket, because a present bucket key means the bucket holds a retained request.
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        int waiting = WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH / 2;
        for (int i = 0; i < waiting; i++) {
            assertTrue(queue.offer(req("g:username:waiting-" + i), 1));
        }
        for (int i = waiting; i < WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH; i++) {
            assertTrue(queue.offerPendingAcquire(pending("g:username:pending-" + i)));
        }
        assertEquals(WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH, queue.retainedDepth());
        assertEquals(waiting, queue.depth());
        assertFalse(queue.offerPendingAcquire(pending("g:username:pending-overflow")));
        assertFalse(queue.bucketKeys().contains("g:username:pending-overflow"));
        assertFalse(queue.offer(req("g:username:waiting-overflow"), 1));
        assertFalse(queue.bucketKeys().contains("g:username:waiting-overflow"));
        assertEquals(WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH, queue.retainedDepth());
        assertEquals(waiting, queue.depth());
    }

    public void testConcurrentOffersNeverExceedGroupCeiling() throws Exception {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        int attempts = WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH * 2;
        List<WorkloadGroupQueue.QueuedRequest> requests = new ArrayList<>(attempts);
        // Alternate the two kinds of offer, which share the group ceiling.
        for (int i = 0; i < attempts; i++) {
            requests.add(i % 2 == 0 ? req("g:username:u" + i) : pending("g:username:u" + i));
        }

        int workers = 8;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(workers);
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger acceptedWaiting = new AtomicInteger();
        AtomicReference<Throwable> workerFailure = new AtomicReference<>();
        for (int worker = 0; worker < workers; worker++) {
            final int first = worker;
            new Thread(() -> {
                try {
                    start.await();
                    for (int i = first; i < attempts; i += workers) {
                        // Every request has its own bucket, so no two workers need the same bucket lock.
                        WorkloadGroupQueue.QueuedRequest req = requests.get(i);
                        boolean waiting = req.isWaiting();
                        if (waiting ? queue.offer(req, 1) : queue.offerPendingAcquire(req)) {
                            accepted.incrementAndGet();
                            if (waiting) {
                                acceptedWaiting.incrementAndGet();
                            }
                        }
                    }
                } catch (Throwable t) {
                    workerFailure.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }).start();
        }

        start.countDown();
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertNull(workerFailure.get());
        assertEquals(WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH, accepted.get());
        assertEquals(WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH, queue.retainedDepth());
        assertEquals(acceptedWaiting.get(), queue.depth());
    }

    public void testPollOldestIsPerBucketFifo() {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        WorkloadGroupQueue.QueuedRequest a1 = req("g:username:alice");
        WorkloadGroupQueue.QueuedRequest a2 = req("g:username:alice");
        assertTrue(queue.offer(a1, 10));
        assertTrue(queue.offer(a2, 10));
        assertSame(a1, queue.pollOldest("g:username:alice")); // oldest first
        assertSame(a2, queue.pollOldest("g:username:alice"));
        assertNull(queue.pollOldest("g:username:alice"));
        assertEquals(0, queue.depth());
    }

    public void testNoHeadOfLineBlockAcrossBuckets() {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        WorkloadGroupQueue.QueuedRequest alice = req("g:username:alice");
        WorkloadGroupQueue.QueuedRequest bob = req("g:username:bob");
        assertTrue(queue.offer(alice, 10));
        assertTrue(queue.offer(bob, 10));
        // A drain for bob's bucket returns bob even though alice was enqueued first (different bucket, no HoL blocking).
        assertSame(bob, queue.pollOldest("g:username:bob"));
        assertEquals(1, queue.depth());
        assertSame(alice, queue.pollOldest("g:username:alice"));
    }

    public void testRemoveDecrementsDepthAndPrunes() {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        WorkloadGroupQueue.QueuedRequest r = req("g:group");
        assertTrue(queue.offer(r, 10));
        assertTrue(queue.bucketKeys().contains("g:group"));
        assertTrue(queue.remove(r));
        assertEquals(0, queue.depth());
        assertFalse(queue.bucketKeys().contains("g:group")); // empty bucket pruned
        assertFalse(queue.remove(r)); // already gone, so a second remove is a no-op
    }

    public void testPendingAcquireStartsWaitingOnlyOnItsTransition() {
        WorkloadGroupQueue queue = new WorkloadGroupQueue();
        WorkloadGroupQueue.QueuedRequest pending = pending("g:group");
        assertTrue(queue.offerPendingAcquire(pending));
        assertFalse(pending.isWaiting());
        assertEquals(0, queue.depth());

        assertEquals(WorkloadGroupQueue.WaitingTransition.WAITING, queue.transitionToWaiting(pending, 1, 5_000L));
        assertTrue(pending.isWaiting());
        assertEquals("the wait is measured from the transition", 2_000L, pending.waitNanos(7_000L));
        assertEquals(1, queue.depth());
        assertEquals(
            "a repeated transition neither waits twice nor restarts the wait",
            WorkloadGroupQueue.WaitingTransition.WAITING,
            queue.transitionToWaiting(pending, 1, 6_000L)
        );
        assertEquals(1, queue.depth());
        assertEquals(2_000L, pending.waitNanos(7_000L));
    }

}
