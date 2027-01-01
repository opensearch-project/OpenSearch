/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.common.lease.Releasable;
import org.opensearch.core.action.ActionListener;

import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A bounded, per-coordinator queue of the requests of one workload group that a node limit denied and that wait for a
 * node permit.
 * <p>
 * The queue is partitioned into per-bucket insertion order ({@code byBucket}) so a permit freed for one bucket wakes a
 * request waiting on that same bucket, and a heavily queued bucket cannot head-of-line-block another. Two limits bound it.
 * <ul>
 *   <li>{@code queue.size_per_bucket} bounds the waiting requests of one bucket.</li>
 *   <li>{@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} bounds the waiting requests of the whole group.</li>
 * </ul>
 * A waiting request holds no thread, only its {@link ActionListener}, task, and open client connection.
 * <p>
 * Thread-safety: the group counters are atomics. Each bucket's request set is guarded by the caller holding this group's
 * per-bucket lock (a {@code KeyedLock} in {@link WorkloadGroupQueueService}). Callers must never invoke a waiting
 * request's listener while holding that lock.
 */
final class WorkloadGroupQueue {

    /**
     * A waiting request. It holds the listener (wrapped by {@link WorkloadGroupQueueService} so it always completes in the
     * submitting request's thread context), its bucket key, the owning task, and the handle that deregisters its
     * task-cancellation callback once it leaves the queue.
     * <p>
     * A waiting request has no wall-clock deadline. It leaves the queue when a node permit admits it, when a live
     * configuration change releases the queue, or when its task is cancelled (see {@link WorkloadGroupQueueSettings}). The
     * queue service records its wait, and counts it in {@code queue.completions}, once when it leaves.
     */
    static final class QueuedRequest {
        final ActionListener<Releasable> listener;
        final String bucketKey;
        final WorkloadGroupTask task;
        // Precise relative-clock instant (nanos) at which the request started waiting. The 200ms cached clock would quantize
        // short waits to 0 or about 200ms.
        final long waitStartNanos;
        // Set after construction (the callback needs the enqueued reference). Deregisters the cancellation callback.
        volatile Releasable cancellationHandle;

        QueuedRequest(ActionListener<Releasable> listener, String bucketKey, WorkloadGroupTask task, long waitStartNanos) {
            this.listener = listener;
            this.bucketKey = bucketKey;
            this.task = task;
            this.waitStartNanos = waitStartNanos;
        }

        /** Time spent waiting so far, in nanos, as of {@code nowNanos} (relative clock). */
        long waitNanos(long nowNanos) {
            return nowNanos - waitStartNanos;
        }

        void releaseCancellationHandle() {
            Releasable handle = cancellationHandle;
            if (handle != null) {
                handle.close();
            }
        }
    }

    // A LinkedHashSet gives the hand-off a FIFO head and O(1) removal on cancellation. An ArrayDeque would make a
    // mass-cancellation storm on one bucket O(n^2). QueuedRequest keeps identity equals/hashCode.
    private static final class BucketQueue {
        final LinkedHashSet<QueuedRequest> requests = new LinkedHashSet<>();
        // The bucket's waiting requests. Written under the bucket lock, and volatile for the lock-free waitingCount.
        volatile int waitingDepth;
    }

    private final Map<String, BucketQueue> byBucket = new ConcurrentHashMap<>();
    // The group's waiting requests by task id, so whether a task is waiting is one lookup, not a scan of every bucket (see
    // WorkloadGroupQueueService#isWaiting). Concurrent, since the group's buckets are guarded by separate locks.
    private final Map<Long, QueuedRequest> waitingByTaskId = new ConcurrentHashMap<>();
    private final AtomicInteger depth = new AtomicInteger(0);

    /**
     * Attempts to add a waiting request. Must be called while holding the per-bucket lock for {@code req.bucketKey}.
     * Returns {@code false} if either limit is hit.
     * <ol>
     *   <li><b>per-bucket</b>: the request's own bucket already holds {@code sizePerBucket} waiting requests
     *       ({@code sizePerBucket <= 0} means queueing is disabled). This is the user-facing {@code queue.size_per_bucket}
     *       knob, giving cross-principal fairness.</li>
     *   <li><b>per-group</b>: the group already holds {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} waiting
     *       requests.</li>
     * </ol>
     * {@code sizePerBucket} is passed per call (not stored) so a live {@code queue.size_per_bucket} change takes effect
     * immediately. A decrease stops new requests from waiting in a bucket that is at or above the new cap (existing waiting
     * requests stay), and an increase widens capacity at once.
     * <p>
     * The bucket is read (not created) before reserving the group counter, so a group-ceiling rejection never leaves an
     * empty bucket set behind, and a present bucket key always has a waiting request.
     *
     * @param req           the request to add
     * @param sizePerBucket the group's <em>current</em> {@code queue.size_per_bucket}
     * @return {@code true} if the request was added, {@code false} if rejected (disabled, bucket full, or group full)
     */
    boolean offer(QueuedRequest req, int sizePerBucket) {
        if (sizePerBucket <= 0) {
            return false;
        }
        BucketQueue existing = byBucket.get(req.bucketKey);
        if (existing != null && existing.waitingDepth >= sizePerBucket) {
            return false;
        }
        if (depth.incrementAndGet() > WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH) {
            depth.decrementAndGet();
            return false;
        }
        BucketQueue bucket = byBucket.computeIfAbsent(req.bucketKey, k -> new BucketQueue());
        bucket.requests.add(req);
        bucket.waitingDepth++;
        waitingByTaskId.put(req.task.getId(), req);
        return true;
    }

    /**
     * Removes and returns the oldest waiting request for {@code bucketKey}, or {@code null} if none. Must be called while
     * holding the per-bucket lock. Prunes an emptied bucket.
     */
    QueuedRequest pollOldest(String bucketKey) {
        BucketQueue bucket = byBucket.get(bucketKey);
        if (bucket == null) {
            return null;
        }
        Iterator<QueuedRequest> it = bucket.requests.iterator();
        QueuedRequest req = null;
        if (it.hasNext()) {
            req = it.next(); // head = oldest (insertion order)
            it.remove();
            recordRemoved(bucket, req);
        }
        pruneIfEmpty(bucketKey, bucket);
        return req;
    }

    /**
     * Removes a specific waiting request from its bucket, on cancellation. Must be called while holding the per-bucket
     * lock. Returns {@code true} if it was present and removed.
     */
    boolean remove(QueuedRequest req) {
        BucketQueue bucket = byBucket.get(req.bucketKey);
        if (bucket == null) {
            return false;
        }
        boolean removed = bucket.requests.remove(req);
        if (removed) {
            recordRemoved(bucket, req);
        }
        pruneIfEmpty(req.bucketKey, bucket);
        return removed;
    }

    /** Live concurrent-map view of bucket keys that currently have at least one waiting request. */
    Set<String> bucketKeys() {
        return byBucket.keySet();
    }

    /** The number of waiting requests of {@code bucketKey}. Lock-free, so a racing enqueue or admission can change it at once. */
    int waitingCount(String bucketKey) {
        BucketQueue bucket = byBucket.get(bucketKey);
        return bucket == null ? 0 : bucket.waitingDepth;
    }

    /** Whether the task {@code taskId} has a waiting request in this group. Lock-free, so it can change at once. */
    boolean hasWaitingTask(long taskId) {
        return waitingByTaskId.containsKey(taskId);
    }

    int depth() {
        return depth.get();
    }

    private void recordRemoved(BucketQueue bucket, QueuedRequest req) {
        bucket.waitingDepth--;
        depth.decrementAndGet();
        waitingByTaskId.remove(req.task.getId(), req);
    }

    private void pruneIfEmpty(String bucketKey, BucketQueue bucket) {
        if (bucket.requests.isEmpty()) {
            byBucket.remove(bucketKey, bucket);
        }
    }
}
