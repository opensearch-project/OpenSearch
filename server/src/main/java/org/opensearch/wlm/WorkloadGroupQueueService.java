/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.util.concurrent.KeyedLock;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.stats.WorkloadGroupState;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.opensearch.action.search.SearchAdmission.NOOP_PERMIT;

/**
 * Coordinator-local owner of the per-workload-group request queues (see {@link WorkloadGroupQueue} for the terms
 * waiting, pending and retained). A request that {@code node_limit} denied with no {@code shared_limit} to try waits at
 * once ({@link #tryEnqueue}). A request that tries {@code shared_limit} is retained as pending before its acquire is
 * sent to the bucket's owner ({@link #tryRegisterPendingAcquire}). The acquire's outcome then acts on that exact entry.
 * A grant admits it ({@link #admitPendingAcquire}), a denial or an acquire the shared tier could not answer makes it
 * wait ({@link #transitionPendingAcquireToWaiting}), and a search-pool rejection of the grant's hand-off takes it back
 * for the caller to reject ({@link #claimPendingAcquire}). A retained request holds no thread, only its
 * {@link ActionListener}, task, and open connection. It is admitted in one of these ways.
 * <ul>
 *   <li><b>hand-off</b>: a completing request hands its still-held node permit directly to the oldest retained request of
 *       its bucket ({@link #handoffNodePermit}).</li>
 *   <li><b>recovery drain</b>: {@link #drainNode} acquires a free node permit for the oldest retained request, after a
 *       slot is released, right after a request parks for a node permit or starts waiting after the shared tier refused
 *       it, or before a new request in the same bucket tries for a permit.</li>
 *   <li><b>pushed grant</b>: a shared permit that the bucket's owner reserved and pushed to this coordinator admits the
 *       oldest retained request of the bucket ({@link #admitWithPermit}). The owner registers this coordinator as a
 *       waiter when it denies an acquire, and the backstop pass re-registers it (see
 *       {@link WorkloadGroupSharedThrottleService#reconcileRetainedWaiters}).</li>
 *   <li><b>backstop sweep</b>: {@link #sweep} periodically re-attempts admission for every bucket with retained requests,
 *       oldest first while node permits are free, in case a race interrupted the hand-off or a live {@code node_limit}
 *       increase added slots no completion will hand over (see {@link WorkloadGroupNodeThrottleService#sweepDrainNode}).</li>
 *   <li><b>untracked release</b>: a live config change releases, untracked, the buckets its new config no longer queues in
 *       (see {@link WorkloadGroupNodeThrottleService#canWaitIn}). A bucket only the shared tier could admit is released the
 *       same way once no node can own it, or once a node that can own one predates shared-tier queueing. WLM leaving
 *       {@code ENABLED} releases every retained request ({@link #releaseAllUntracked(String)}).</li>
 * </ul>
 * Concurrency: each bucket's request set is guarded by a per-bucket lock ({@link KeyedLock}), and group totals are atomics
 * inside {@link WorkloadGroupQueue}. A retained request's listener is never completed while a bucket lock is held. It
 * is completed on an executor, except that the grant of a pending request's own acquire completes it inline (see
 * {@link #admitPendingAcquire}), and the caller completes a request that {@link #claimPendingAcquire} or a full
 * {@link #transitionPendingAcquireToWaiting} removed.
 * <p>
 * Every admission against a permit marks the task as throttle-counted (see {@link WorkloadGroupTask#setThrottleCounted}),
 * so a nested search inherits the charge. An untracked release does not (see
 * {@link #releaseAllUntracked(String, String, BooleanSupplier)}).
 * <p>
 * Queue stats: a waiting request records its wait in {@code queue.wait_time_in_millis} and counts once in
 * {@code queue.completions} when it leaves the queue, for admission or on cancellation (see
 * {@link WorkloadGroupState#queueCompletions}). {@code queue.current} is the live waiting depth (see {@link #waitingDepth}).
 * A pending request is not waiting, so it counts in none of them.
 */
class WorkloadGroupQueueService {

    private final ThreadPool threadPool;
    private final WorkloadGroupsStateAccessor stateAccessor;
    // One queue per group id, created lazily on the first retained request.
    private final Map<String, WorkloadGroupQueue> queuesByGroup = new ConcurrentHashMap<>();
    // Keyed by bucket key, which starts with its group id, so it is unique across groups.
    private final KeyedLock<String> bucketLocks = new KeyedLock<>();

    WorkloadGroupQueueService(ThreadPool threadPool, WorkloadGroupsStateAccessor stateAccessor) {
        this.threadPool = threadPool;
        this.stateAccessor = stateAccessor;
    }

    /**
     * Parks a request that a node limit denied, which waits at once. Returns {@code false} if queueing is disabled, the
     * bucket's waiting requests already fill {@code sizePerBucket}, or the group's
     * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} is reached. A parked request records its wait when it
     * leaves the queue (see {@link #admit} and {@link #evictCancelled}).
     * <p>
     * There is no queue timeout (see {@link WorkloadGroupQueueSettings}). A parked request is bounded only by task
     * cancellation.
     *
     * @param groupId       the workload group id (queue identity and stat key)
     * @param bucketKey     the throttle bucket the request is waiting on
     * @param task          the search task (observed for cancellation)
     * @param sizePerBucket the group's configured {@code queue.size_per_bucket}
     * @param listener      the parked admission listener, wrapped here to restore the caller's thread context
     * @return {@code true} if enqueued, {@code false} if rejected (disabled, bucket full, or group full)
     */
    boolean tryEnqueue(String groupId, String bucketKey, WorkloadGroupTask task, int sizePerBucket, ActionListener<Releasable> listener) {
        if (sizePerBucket <= 0) {
            return false; // queueing disabled, so not a queue rejection. The caller rejects with the normal throttle 429.
        }
        WorkloadGroupQueue.QueuedRequest req = new WorkloadGroupQueue.QueuedRequest(
            preserveContext(listener),
            bucketKey,
            task,
            threadPool.preciseRelativeTimeInNanos()
        );
        WorkloadGroupQueue queue = queuesByGroup.computeIfAbsent(groupId, k -> new WorkloadGroupQueue());
        // Cancellation is registered after a successful offer (it references the enqueued request) but still under the bucket
        // lock. An admission takes the same lock, so it cannot poll the request before its cancellation handle exists, which
        // would leave the callback registered on an already-admitted task. addOnCancelledCallback runs the callback at once
        // if the task is already cancelled, so a cancellation that lands during enqueue is not lost.
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            if (queue.offer(req, sizePerBucket)) {
                req.cancellationHandle = task.addOnCancelledCallback(() -> evictCancelled(groupId, req));
                return true;
            }
        }
        recordQueueRejection(groupId);
        return false;
    }

    /**
     * Retains a request that tries {@code shared_limit} as pending, before its acquire is sent to the bucket's owner
     * (see {@link WorkloadGroupQueue}). It takes one of the group's
     * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} slots but no {@code queue.size_per_bucket} room, which
     * only a refused acquire takes (see {@link #transitionPendingAcquireToWaiting}). A full group is not counted as a
     * queue rejection here, since the caller still sends the acquire without retaining the request, and counts one with
     * {@link #recordQueueRejection} only if that acquire is refused.
     *
     * @param groupId   the workload group id (queue identity and stat key)
     * @param bucketKey the throttle bucket the request acquires on
     * @param task      the search task (observed for cancellation)
     * @param listener  the admission listener, wrapped here to restore the caller's thread context
     * @return the retained entry, which every outcome of the acquire passes back, or {@code null} if the group is full
     */
    WorkloadGroupQueue.QueuedRequest tryRegisterPendingAcquire(
        String groupId,
        String bucketKey,
        WorkloadGroupTask task,
        ActionListener<Releasable> listener
    ) {
        WorkloadGroupQueue.QueuedRequest req = WorkloadGroupQueue.QueuedRequest.pendingAcquire(preserveContext(listener), bucketKey, task);
        WorkloadGroupQueue queue = queuesByGroup.computeIfAbsent(groupId, k -> new WorkloadGroupQueue());
        // Cancellation is registered under the bucket lock, for the same reason as in tryEnqueue.
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            if (queue.offerPendingAcquire(req) == false) {
                return null;
            }
            req.cancellationHandle = task.addOnCancelledCallback(() -> evictCancelled(groupId, req));
            return req;
        }
    }

    // A retained request is admitted later on another thread, such as another request's completion (node hand-off), the
    // transport thread of a pushed grant, the thread that delivers its own acquire's grant, or a sweep or release
    // worker. Capture the submitting request's thread context now so the search resumes as its own caller (security
    // transients, headers, task tracking), never as the thread that happened to admit it. The admitting thread's
    // response headers are not merged in, so one request's warnings never reach another request's response.
    private ActionListener<Releasable> preserveContext(ActionListener<Releasable> listener) {
        return new ContextPreservingActionListener<>(threadPool.getThreadContext().newRestorableContext(false), listener);
    }

    /**
     * Moves the exact PENDING_ACQUIRE entry to WAITING after its acquire was refused, by a denial whether or not the owner
     * registered this coordinator as a waiter, or because the shared tier could not answer. The request takes one of its
     * bucket's {@code queue.size_per_bucket} slots and starts its wait, under the bucket lock. If the bucket has no room,
     * this exact request is removed and counted as a queue rejection, and
     * {@link WorkloadGroupQueue.WaitingTransition#BUCKET_FULL} is returned. The caller then owns the request's listener and
     * must complete it, and the bucket's waiting requests stay. A request that already left the queue (cancelled, admitted
     * by a pushed grant or a node permit, or released) yields {@link WorkloadGroupQueue.WaitingTransition#REQUEST_GONE},
     * and nothing changes.
     *
     * @param req           the entry {@link #tryRegisterPendingAcquire} returned
     * @param sizePerBucket the group's {@code queue.size_per_bucket}
     * @return whether the request now waits, already left the queue, or was removed because its bucket was full
     */
    WorkloadGroupQueue.WaitingTransition transitionPendingAcquireToWaiting(WorkloadGroupQueue.QueuedRequest req, int sizePerBucket) {
        final String groupId = WorkloadGroupService.groupIdOf(req.bucketKey);
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return WorkloadGroupQueue.WaitingTransition.REQUEST_GONE;
        }
        final WorkloadGroupQueue.WaitingTransition transition;
        try (Releasable ignored = bucketLocks.acquire(req.bucketKey)) {
            transition = queue.transitionToWaiting(req, sizePerBucket, threadPool.preciseRelativeTimeInNanos());
        }
        if (transition == WorkloadGroupQueue.WaitingTransition.BUCKET_FULL) {
            req.releaseCancellationHandle();
            recordQueueRejection(groupId);
        }
        return transition;
    }

    /**
     * Admits the exact entry whose own acquire was granted, with that grant's permit. Returns {@code false} if the entry
     * already left the queue (cancelled, admitted by a pushed grant or a node permit, or released), and the caller then
     * closes the unused permit. A PENDING_ACQUIRE entry is marked throttle-counted and completed inline, on the thread that
     * delivered the grant, as on the shared path without a queue. A WAITING entry is admitted like any other waiting
     * request (see {@link #admit}).
     */
    boolean admitPendingAcquire(WorkloadGroupQueue.QueuedRequest req, Releasable permit) {
        final String groupId = WorkloadGroupService.groupIdOf(req.bucketKey);
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return false;
        }
        final boolean removed;
        final boolean waiting;
        try (Releasable ignored = bucketLocks.acquire(req.bucketKey)) {
            waiting = req.isWaiting();
            removed = queue.remove(req);
        }
        if (removed == false) {
            return false;
        }
        if (waiting) {
            admit(groupId, req, permit, true);
            return true;
        }
        req.releaseCancellationHandle();
        if (req.task.isCancelled()) {
            permit.close();
            req.listener.onFailure(cancelledWhileQueued(req.task));
        } else {
            req.task.setThrottleCounted(true);
            req.listener.onResponse(permit);
        }
        return true;
    }

    /**
     * Takes back the exact entry for its caller to reject, without counting a queue rejection. That follows a search-pool
     * rejection of its grant's hand-off, and a refusal after the group stopped queueing while the acquire was in flight.
     * Returns {@code true} if this call removed it, and the caller then owns the request's listener and must complete it
     * (with a 429). A stale outcome returns {@code false} once a cancellation, a pushed grant, a node permit or a release
     * removed the entry, so it can never reject a later request of the bucket.
     */
    boolean claimPendingAcquire(WorkloadGroupQueue.QueuedRequest req) {
        final String groupId = WorkloadGroupService.groupIdOf(req.bucketKey);
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return false;
        }
        final boolean removed;
        try (Releasable ignored = bucketLocks.acquire(req.bucketKey)) {
            removed = queue.remove(req);
        }
        if (removed) {
            req.releaseCancellationHandle();
        }
        return removed;
    }

    /**
     * Atomically hands an already-held node permit to the oldest retained request for {@code bucketKey}. The caller
     * keeps the underlying tracker slot occupied while this method holds the bucket lock, so a new arrival cannot take
     * the returned request's slot between release and admission.
     * <p>
     * The supplied permit must represent the same still-held tracker slot and must repeat this hand-off decision when
     * closed. If the bucket is empty, this method returns {@code false} and the caller releases the underlying slot.
     */
    boolean handoffNodePermit(String groupId, String bucketKey, Releasable permit) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return false;
        }
        final WorkloadGroupQueue.QueuedRequest req;
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            req = queue.pollOldest(bucketKey);
        }
        if (req == null) {
            return false;
        }
        admit(groupId, req, permit, true);
        return true;
    }

    /**
     * Recovery drain: acquires one currently free node permit for the oldest retained request. Normal request
     * completion uses {@link #handoffNodePermit} and so has no release-then-reacquire race. This method serves the
     * periodic backstop, a live limit decrease or increase, a new request arriving in a bucket with retained requests,
     * and the retry right after a request parks for a node permit or starts waiting after the shared tier refused it.
     *
     * @return {@code true} if it admitted the oldest retained request against a newly acquired permit
     */
    boolean drainNode(String groupId, String bucketKey, Supplier<Releasable> nodeAcquire) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return false;
        }
        final WorkloadGroupQueue.QueuedRequest req;
        final Releasable permit;
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            // Acquire before removing, under the lock, so a failed acquire never drops a request from the queue.
            if (queue.bucketKeys().contains(bucketKey) == false) {
                return false;
            }
            permit = nodeAcquire.get();
            if (permit == null) {
                return false; // slot taken by a racing arrival, so the request stays queued
            }
            req = queue.pollOldest(bucketKey);
        }
        // Never null, since the bucket key was present under its lock.
        admit(groupId, req, permit, true);
        return true;
    }

    /**
     * Admits the oldest retained request of {@code bucketKey} with a shared permit that the bucket's owner reserved for
     * this coordinator. A remote owner pushes it in a grant (see
     * {@link WorkloadGroupSharedThrottleService#handleGrant}), and an owner that is this node hands it over in place.
     *
     * @return the admitted request's task id, which the owner re-keys the permit to (see
     *         {@link WorkloadGroupSharedThrottleService#RESERVATION_TASK_ID}), or empty if the bucket had no retained
     *         request, in which case the permit is unused and the shared service returns it
     */
    OptionalLong admitWithPermit(String bucketKey, Releasable permit) {
        final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return OptionalLong.empty();
        }
        final WorkloadGroupQueue.QueuedRequest req;
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            req = queue.pollOldest(bucketKey);
        }
        if (req == null) {
            return OptionalLong.empty();
        }
        admit(groupId, req, permit, true);
        return OptionalLong.of(req.task.getId());
    }

    /** Group ids that currently hold a queue object. Small (groups are few), and used to find backlogs needing a release. */
    Set<String> queuedGroupIds() {
        return queuesByGroup.keySet();
    }

    /**
     * Whether this coordinator holds any retained request, in any group. It reads each group's depth, which is cheap
     * since groups are few, for the service loop to ask on every run while WLM is not enabled (see
     * {@code WorkloadGroupService#doRun}). A racing enqueue or admission can change it at once.
     */
    boolean hasRetainedRequests() {
        return queuesByGroup.values().stream().anyMatch(queue -> queue.retainedDepth() > 0);
    }

    /**
     * Whether the task {@code taskId} has a request waiting in group {@code groupId}'s queue on this coordinator. One
     * lookup, lock-free, so a racing admission or eviction can change it at once. A pending request is not waiting.
     */
    boolean isWaiting(String groupId, long taskId) {
        final WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        return queue != null && queue.hasWaitingTask(taskId);
    }

    /**
     * Whether the task {@code taskId} has a request waiting in any group's queue on this coordinator. One lookup per
     * group, lock-free, so a racing admission or eviction can change it at once. A waiting request holds no shared
     * permit, so the shared tier reports its task inactive to an owner's task check (see
     * {@link WorkloadGroupSharedThrottleService#checkTasks}). A pending request does not count, since the owner may
     * already have granted its acquire.
     */
    boolean isWaiting(long taskId) {
        return queuesByGroup.values().stream().anyMatch(queue -> queue.hasWaitingTask(taskId));
    }

    /**
     * Best-effort admission of a group's retained requests, across all bucket keys observed by this call, untracked
     * (see {@link #releaseAllUntracked(String, String, BooleanSupplier)}). Used while WLM is not {@code ENABLED}.
     *
     * @return the number of requests admitted
     */
    int releaseAllUntracked(String groupId) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return 0;
        }
        int released = 0;
        // Snapshot the bucket keys, since an emptied bucket is pruned from the live view.
        for (String bucketKey : new ArrayList<>(queue.bucketKeys())) {
            released += releaseAllUntracked(groupId, bucketKey, () -> true);
        }
        return released;
    }

    /**
     * Releases every request retained on {@code bucketKey} with an untracked (no-op) permit, if {@code release} still
     * holds once the bucket lock is held. {@link WorkloadGroupNodeThrottleService#sweepDrainNode} calls it when
     * requests can no longer wait in the bucket (see {@link WorkloadGroupNodeThrottleService#canWaitIn}), and
     * {@link #releaseAllUntracked(String)} while WLM is not {@code ENABLED}. A request queues under the same lock after
     * it read its config, so a check made under the lock sees that config or a newer one, and a request that queued
     * under a newer config than the caller read is not released.
     * <p>
     * The request runs untracked. Its no-op permit's {@code close()} does nothing and the task is not marked
     * throttle-counted, because it holds no throttle slot. Requests are collected under the bucket lock but completed by
     * {@link #admit} outside it, which also re-checks cancellation per request. A released pending request's acquire is
     * still in flight, and its outcome finds the request gone (see {@link #admitPendingAcquire}).
     *
     * @return the number of requests admitted
     */
    int releaseAllUntracked(String groupId, String bucketKey, BooleanSupplier release) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return 0;
        }
        final List<WorkloadGroupQueue.QueuedRequest> toRelease = new ArrayList<>();
        try (Releasable ignored = bucketLocks.acquire(bucketKey)) {
            if (release.getAsBoolean() == false) {
                return 0;
            }
            WorkloadGroupQueue.QueuedRequest req;
            while ((req = queue.pollOldest(bucketKey)) != null) {
                toRelease.add(req);
            }
        }
        for (WorkloadGroupQueue.QueuedRequest req : toRelease) {
            admit(groupId, req, NOOP_PERMIT, false);
        }
        return toRelease.size();
    }

    /**
     * Periodic backstop sweep. Runs {@code drain} for every bucket with retained requests. Normal completion hands its
     * still-held slot over directly ({@link #handoffNodePermit}), so the sweep is a backstop (see
     * {@link WorkloadGroupNodeThrottleService#sweepDrainNode}).
     * <p>
     * Cancellation is deliberately not scanned here. Every retained request registers a task-cancellation callback under
     * the same bucket lock used by admission, and {@link #admit} rechecks cancellation after dequeueing. Those two paths
     * cover cancellation without an O(total queue depth) scan on every sweep.
     * <p>
     * An emptied group queue's map entry is intentionally not pruned. A concurrent {@link #tryEnqueue} or
     * {@link #tryRegisterPendingAcquire} could add to the same queue between an emptiness check and its removal, which
     * would orphan that request. The leak is one small empty object per group ever used, which is negligible since groups
     * are few and long-lived.
     *
     * @param drain drains one (groupId, bucketKey), typically {@link WorkloadGroupNodeThrottleService#sweepDrainNode}, from the periodic
     *              backstop or from the sweep after a config change
     */
    void sweep(BiConsumer<String, String> drain) {
        for (Map.Entry<String, WorkloadGroupQueue> entry : queuesByGroup.entrySet()) {
            // Snapshot bucket keys so the loop does not iterate a map that concurrent drains mutate.
            for (String bucketKey : new ArrayList<>(entry.getValue().bucketKeys())) {
                drain.accept(entry.getKey(), bucketKey);
            }
        }
    }

    /** Current waiting depth for a group (0 if none). A pending request is not counted. */
    int waitingDepth(String groupId) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        return queue == null ? 0 : queue.depth();
    }

    /** Current number of retained requests for a group (0 if none). */
    int retainedDepth(String groupId) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        return queue == null ? 0 : queue.retainedDepth();
    }

    /**
     * Whether {@code bucketKey} currently has a retained request. Lock-free, so a racing enqueue or admission can
     * change it at once. It is a cheap pre-check for per-bucket queue work, which re-checks under the bucket lock.
     */
    boolean hasRetained(String groupId, String bucketKey) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        return queue != null && queue.bucketKeys().contains(bucketKey);
    }

    /**
     * Snapshot of the bucket keys on this coordinator that have at least one waiting request. For each one whose group
     * has a shared tier, the coordinator re-registers as a waiter with the bucket's owner (see
     * {@link WorkloadGroupSharedThrottleService#reconcileRetainedWaiters}). A bucket with only pending requests is left
     * out, since each of their acquires is still in flight. Lock-free, so a racing enqueue or admission can change it
     * at once.
     */
    Set<String> bucketKeysWithWaiting() {
        final Set<String> bucketKeys = new HashSet<>();
        for (WorkloadGroupQueue queue : queuesByGroup.values()) {
            for (String bucketKey : queue.bucketKeys()) {
                if (queue.hasWaiting(bucketKey)) {
                    bucketKeys.add(bucketKey);
                }
            }
        }
        return bucketKeys;
    }

    /**
     * Snapshot of the bucket keys on this coordinator that have at least one retained request. After an owner-ring
     * change, the shared tier re-registers this coordinator for each such bucket whose owner moved.
     */
    Set<String> retainedBucketKeys() {
        final Set<String> bucketKeys = new HashSet<>();
        for (WorkloadGroupQueue queue : queuesByGroup.values()) {
            bucketKeys.addAll(queue.bucketKeys());
        }
        return bucketKeys;
    }

    // Completes a retained request's listener with a permit, off the caller's thread. Deregisters the cancellation
    // callback first, since the request is leaving the queue. Only a tracked admission marks the task as
    // throttle-counted. Only a waiting request records a wait and is marked as having waited in the queue. A pending
    // request spent its time on its acquire's round trip, which is not queue wait.
    //
    // Runs on GENERIC, never inline. Closing a node permit can hand its slot to the next waiter, so inline completion would
    // recurse close, hand-off, admit, close once per entry under a cancellation storm. It also keeps a pushed grant's search
    // off the transport thread. GENERIC rejects only at shutdown, so a request that already waited is never turned into a
    // late 429.
    private void admit(String groupId, WorkloadGroupQueue.QueuedRequest req, Releasable permit, boolean tracked) {
        req.releaseCancellationHandle();
        final boolean waited = req.isWaiting();
        if (waited) {
            // Record the wait when it ends, before the executor hop, so dispatch latency is not included. A cancellation that
            // wins the final check below is recorded here, once, because the entry has already left the queue, so
            // evictCancelled removes and records nothing.
            recordQueueExit(groupId, req);
        }
        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
            if (req.task.isCancelled()) {
                permit.close();
                req.listener.onFailure(cancelledWhileQueued(req.task));
                return;
            }
            if (tracked) {
                req.task.setThrottleCounted(true);
            }
            if (waited) {
                req.task.markWaitedInQueue();
            }
            req.listener.onResponse(permit);
        });
    }

    // Cancellation callback: removes the entry if still queued and fails it. Runs on whatever thread cancelled the task,
    // including, for a task already cancelled at enqueue time, inline under the enqueue bucket lock (KeyedLock is
    // reentrant, so re-acquiring below does not deadlock). The failure is dispatched on the GENERIC executor so the
    // listener is never completed while a bucket lock is held (consistent with admit).
    //
    // A waiting entry removed here ends its wait, which is recorded. Its state is read under the lock, where no refusal
    // can move it to WAITING in between. A pending entry never waited and records nothing. A call that finds the entry
    // already removed records nothing either, since whichever path removed it recorded the wait, if one began.
    private void evictCancelled(String groupId, WorkloadGroupQueue.QueuedRequest req) {
        WorkloadGroupQueue queue = queuesByGroup.get(groupId);
        if (queue == null) {
            return;
        }
        final boolean removed;
        final boolean waited;
        try (Releasable ignored = bucketLocks.acquire(req.bucketKey)) {
            waited = req.isWaiting();
            removed = queue.remove(req);
        }
        if (removed == false) {
            return;
        }
        if (waited) {
            recordQueueExit(groupId, req);
        }
        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> req.listener.onFailure(cancelledWhileQueued(req.task)));
    }

    // Queue wait is ordinary request time, so the message carries the task's own reason (a cancel_after_time_interval
    // expiry, a tasks API cancel, or a parent cancellation), and says where the request was. A retained request never
    // reached a shard phase, so nothing else tells the client it was still held for a throttle permit.
    private static TaskCancelledException cancelledWhileQueued(WorkloadGroupTask task) {
        return new TaskCancelledException(
            "cancelled task while waiting for a WLM throttle permit, with reason: " + task.getReasonCancelled()
        );
    }

    /**
     * Counts one queue rejection, a request rejected because its bucket or group had no room for it. The shared tier
     * counts one for a request that its full group could not retain, once that request's acquire is refused (see
     * {@link #tryRegisterPendingAcquire}).
     */
    void recordQueueRejection(String groupId) {
        WorkloadGroupState state = stateAccessor.getWorkloadGroupStateMap().get(groupId);
        if (state != null) {
            state.queueRejections.inc();
        }
    }

    // Records one ended wait in queue.completions and the wait sum. Called exactly once per waiting request, after it
    // left the queue, by whichever of admit and evictCancelled removed it.
    private void recordQueueExit(String groupId, WorkloadGroupQueue.QueuedRequest req) {
        WorkloadGroupState state = stateAccessor.getWorkloadGroupStateMap().get(groupId);
        if (state != null) {
            state.queueWaitTimeNanos.inc(req.waitNanos(threadPool.preciseRelativeTimeInNanos()));
            state.queueCompletions.inc();
        }
    }
}
