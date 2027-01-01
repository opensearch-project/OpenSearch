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
 * A bounded, per-coordinator queue that retains the requests of one workload group while they wait for, or ask for, a
 * throttle permit. A retained request is either waiting ({@link RequestState#WAITING}) or pending
 * ({@link RequestState#PENDING_ACQUIRE}), and the classes that use this queue use these terms too. Only waiting requests
 * count in {@code queue.current} and {@link WorkloadGroupService#isQueued}. A request that {@code node_limit} denied with no
 * {@code shared_limit} to try enters as waiting, and so does one that joins a bucket whose waiting requests a ticket
 * already serves ({@link #offerBehindWaiting}). One that asks {@code shared_limit} with its own acquire enters as pending
 * before that acquire is sent, so a ticket's grant that arrives before that acquire returns finds it, and waits only if
 * it is refused.
 * <p>
 * The queue is partitioned into per-bucket insertion order ({@code byBucket}) so a permit freed for one bucket wakes a
 * request of that same bucket, and a heavily queued bucket cannot head-of-line-block another. Two limits bound it.
 * <ul>
 *   <li>{@code queue.size_per_bucket} bounds the waiting requests of one bucket.</li>
 *   <li>{@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} bounds the retained requests of the whole group.</li>
 * </ul>
 * A retained request holds no thread, only its {@link ActionListener}, task, and open client connection.
 * <p>
 * Thread-safety: the group counters are atomics. Each bucket's request set is guarded by the caller holding this group's
 * per-bucket lock (a {@code KeyedLock} in {@link WorkloadGroupQueueService}). Callers must never invoke a retained
 * request's listener while holding that lock.
 */
final class WorkloadGroupQueue {

    /** Whether a retained request is pending or waiting. */
    enum RequestState {
        /** Retained before its shared acquire was sent, and not waiting yet, since that acquire has not been refused. */
        PENDING_ACQUIRE,
        /** Refused a permit, and waiting for one to free. */
        WAITING
    }

    /** The outcome of {@link #offerBehindWaiting}. */
    enum JoinResult {
        /** The request is waiting behind the bucket's waiting requests. */
        JOINED,
        /** The bucket has no waiting request, or queueing is off, so the request was not added. */
        NO_WAITERS,
        /** The bucket's waiting room is full, so the request was not added. */
        BUCKET_FULL,
        /** The group's ceiling on retained requests is reached, so the request was not added. */
        GROUP_FULL
    }

    /** The outcome of {@link #transitionToWaiting}. */
    enum WaitingTransition {
        /** The request is waiting, whether this call moved it or it already was. */
        WAITING,
        /** The request already left the queue, so there is nothing to move. */
        REQUEST_GONE,
        /** The bucket had no waiting room, so the request was removed and its caller must reject it. */
        BUCKET_FULL
    }

    /**
     * A retained request. It holds the listener (wrapped by {@link WorkloadGroupQueueService} so it always completes in the
     * submitting request's thread context), its bucket key, the owning task, and the handle that deregisters its
     * task-cancellation callback once it leaves the queue.
     * <p>
     * A retained request has no wall-clock deadline. It leaves the queue when a node permit, a ticket's shared grant or
     * its own shared acquire's outcome takes it, when its bucket is released, or when its task is cancelled (see
     * {@link WorkloadGroupQueueSettings}). Only a waiting request records its wait, and counts in
     * {@code queue.completions}, once when it leaves.
     */
    static final class QueuedRequest {
        final ActionListener<Releasable> listener;
        final String bucketKey;
        final WorkloadGroupTask task;
        // Changed only under the bucket lock, from PENDING_ACQUIRE to WAITING.
        volatile RequestState state;
        // Precise relative-clock instant (nanos) at which the request started waiting. The 200ms cached clock would quantize
        // short waits to 0 or about 200ms. It is 0 while the request is PENDING_ACQUIRE.
        volatile long waitStartNanos;
        // Set after construction (the callback needs the enqueued reference). Deregisters the cancellation callback.
        volatile Releasable cancellationHandle;

        /** A request that waits from {@code waitStartNanos} on, as one that {@code node_limit} denied. */
        QueuedRequest(ActionListener<Releasable> listener, String bucketKey, WorkloadGroupTask task, long waitStartNanos) {
            this(listener, bucketKey, task, RequestState.WAITING, waitStartNanos);
        }

        private QueuedRequest(
            ActionListener<Releasable> listener,
            String bucketKey,
            WorkloadGroupTask task,
            RequestState state,
            long waitStartNanos
        ) {
            this.listener = listener;
            this.bucketKey = bucketKey;
            this.task = task;
            this.state = state;
            this.waitStartNanos = waitStartNanos;
        }

        /** A shared-tier request retained before its acquire is sent. It starts waiting only if that acquire is refused. */
        static QueuedRequest pendingAcquire(ActionListener<Releasable> listener, String bucketKey, WorkloadGroupTask task) {
            return new QueuedRequest(listener, bucketKey, task, RequestState.PENDING_ACQUIRE, 0L);
        }

        boolean isWaiting() {
            return state == RequestState.WAITING;
        }

        /** Time spent waiting so far, in nanos, as of {@code nowNanos} (relative clock). Meaningful only for a WAITING request. */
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
        // The bucket's WAITING requests. Written under the bucket lock, and volatile for the lock-free hasWaiting and
        // waitingCount.
        volatile int waitingDepth;
    }

    private final Map<String, BucketQueue> byBucket = new ConcurrentHashMap<>();
    // The group's waiting requests by task id, so whether a task is waiting is one lookup, not a scan of every bucket (see
    // WorkloadGroupQueueService#isWaiting). Concurrent, since the group's buckets are guarded by separate locks.
    private final Map<Long, QueuedRequest> waitingByTaskId = new ConcurrentHashMap<>();
    // The group's WAITING requests.
    private final AtomicInteger depth = new AtomicInteger(0);
    // The group's retained requests, bounded by MAX_GROUP_QUEUE_DEPTH.
    private final AtomicInteger retainedDepth = new AtomicInteger(0);

    /**
     * Attempts to add a waiting request. Must be called while holding the per-bucket lock for {@code req.bucketKey}.
     * Returns {@code false} if either limit is hit.
     * <ol>
     *   <li><b>per-bucket</b>: the request's own bucket already holds {@code sizePerBucket} waiting requests
     *       ({@code sizePerBucket <= 0} means queueing is disabled). This is the user-facing {@code queue.size_per_bucket}
     *       knob, giving cross-principal fairness.</li>
     *   <li><b>per-group</b>: the group already retains {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH}
     *       requests.</li>
     * </ol>
     * {@code sizePerBucket} is passed per call (not stored) so a live {@code queue.size_per_bucket} change takes effect
     * immediately. A decrease stops new requests from waiting in a bucket that is at or above the new cap (existing waiting
     * requests stay), and an increase widens capacity at once.
     * <p>
     * The bucket is read (not created) before reserving the group counter, so a group-ceiling rejection never leaves an
     * empty bucket set behind, and a present bucket key always has a retained request.
     *
     * @param req           the request to add, which must be {@code WAITING}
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
        if (reserveGroupSlot() == false) {
            return false;
        }
        BucketQueue bucket = byBucket.computeIfAbsent(req.bucketKey, k -> new BucketQueue());
        bucket.requests.add(req);
        recordWaitingAdded(bucket, req);
        return true;
    }

    /**
     * Adds a waiting request behind the waiting requests of its bucket, for a request that does not ask the owner itself
     * since a ticket already serves them (see {@link WorkloadGroupSharedThrottleService#acquireOrPark}). Must be called
     * while holding the per-bucket lock for {@code req.bucketKey}. The limits are checked in this order.
     * <ol>
     *   <li>{@link JoinResult#NO_WAITERS} if {@code sizePerBucket <= 0} or the bucket has no waiting request.</li>
     *   <li>{@link JoinResult#BUCKET_FULL} if the bucket already holds {@code sizePerBucket} waiting requests.</li>
     *   <li>{@link JoinResult#GROUP_FULL} if the group retains {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH}
     *       requests.</li>
     * </ol>
     *
     * @param req           the request to add, which must be {@code WAITING}
     * @param sizePerBucket the group's <em>current</em> {@code queue.size_per_bucket}
     */
    JoinResult offerBehindWaiting(QueuedRequest req, int sizePerBucket) {
        assert req.isWaiting() : "a request joins behind waiting requests as waiting";
        if (sizePerBucket <= 0) {
            return JoinResult.NO_WAITERS;
        }
        final BucketQueue bucket = byBucket.get(req.bucketKey);
        if (bucket == null || bucket.waitingDepth == 0) {
            return JoinResult.NO_WAITERS;
        }
        if (bucket.waitingDepth >= sizePerBucket) {
            return JoinResult.BUCKET_FULL;
        }
        if (reserveGroupSlot() == false) {
            return JoinResult.GROUP_FULL;
        }
        bucket.requests.add(req);
        recordWaitingAdded(bucket, req);
        return JoinResult.JOINED;
    }

    /**
     * Adds a {@code PENDING_ACQUIRE} request, which takes one of the group's
     * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} slots but no {@code queue.size_per_bucket} room until
     * {@link #transitionToWaiting}. Must be called while holding the per-bucket lock for {@code req.bucketKey}. Returns
     * {@code false} if the group is full.
     */
    boolean offerPendingAcquire(QueuedRequest req) {
        if (reserveGroupSlot() == false) {
            return false;
        }
        byBucket.computeIfAbsent(req.bucketKey, k -> new BucketQueue()).requests.add(req);
        return true;
    }

    /**
     * Moves the exact {@code PENDING_ACQUIRE} request to {@code WAITING} once its acquire was refused, starting its wait at
     * {@code nowNanos}, or removes it and leaves the waiting ones in place if the bucket already holds {@code sizePerBucket}
     * waiting requests. A request already waiting yields {@link WaitingTransition#WAITING} again without a restarted wait.
     * Must be called while holding the per-bucket lock for {@code req.bucketKey}.
     */
    WaitingTransition transitionToWaiting(QueuedRequest req, int sizePerBucket, long nowNanos) {
        BucketQueue bucket = byBucket.get(req.bucketKey);
        if (bucket == null || bucket.requests.contains(req) == false) {
            return WaitingTransition.REQUEST_GONE;
        }
        if (req.isWaiting()) {
            return WaitingTransition.WAITING;
        }
        if (sizePerBucket <= 0 || bucket.waitingDepth >= sizePerBucket) {
            remove(req);
            return WaitingTransition.BUCKET_FULL;
        }
        req.waitStartNanos = nowNanos;
        req.state = RequestState.WAITING;
        recordWaitingAdded(bucket, req);
        return WaitingTransition.WAITING;
    }

    /**
     * Removes and returns the oldest retained request for {@code bucketKey}, or {@code null} if none. Must be called while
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
     * Removes a specific retained request from its bucket. Must be called while holding the per-bucket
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

    /** Live concurrent-map view of bucket keys that currently have at least one retained request. */
    Set<String> bucketKeys() {
        return byBucket.keySet();
    }

    /** Whether {@code bucketKey} has a {@code WAITING} request. Lock-free, so a racing enqueue or admission can change it at once. */
    boolean hasWaiting(String bucketKey) {
        BucketQueue bucket = byBucket.get(bucketKey);
        return bucket != null && bucket.waitingDepth > 0;
    }

    /** The number of {@code WAITING} requests of {@code bucketKey}. Lock-free, so a racing transition can change it at once. */
    int waitingCount(String bucketKey) {
        BucketQueue bucket = byBucket.get(bucketKey);
        return bucket == null ? 0 : bucket.waitingDepth;
    }

    /** Whether the task {@code taskId} has a waiting request in this group. Lock-free, so it can change at once. */
    boolean hasWaitingTask(long taskId) {
        return waitingByTaskId.containsKey(taskId);
    }

    /** The group's {@code WAITING} requests. */
    int depth() {
        return depth.get();
    }

    /** The group's retained requests. */
    int retainedDepth() {
        return retainedDepth.get();
    }

    // Takes one of the group's MAX_GROUP_QUEUE_DEPTH slots, which PENDING_ACQUIRE and WAITING requests share.
    private boolean reserveGroupSlot() {
        if (retainedDepth.incrementAndGet() > WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH) {
            retainedDepth.decrementAndGet();
            return false;
        }
        return true;
    }

    private void recordWaitingAdded(BucketQueue bucket, QueuedRequest req) {
        bucket.waitingDepth++;
        depth.incrementAndGet();
        waitingByTaskId.put(req.task.getId(), req);
    }

    private void recordRemoved(BucketQueue bucket, QueuedRequest req) {
        retainedDepth.decrementAndGet();
        if (req.isWaiting()) {
            bucket.waitingDepth--;
            depth.decrementAndGet();
            waitingByTaskId.remove(req.task.getId(), req);
        }
    }

    private void pruneIfEmpty(String bucketKey, BucketQueue bucket) {
        if (bucket.requests.isEmpty()) {
            byBucket.remove(bucketKey, bucket);
        }
    }
}
