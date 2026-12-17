/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.common.Nullable;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.threadpool.ThreadPool;

import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

import static org.opensearch.wlm.WorkloadGroupService.BUCKET_KEY_DELIMITER;

/**
 * Node-local throttling for workload groups, the node-tier counterpart of {@link WorkloadGroupSharedThrottleService}. It owns
 * the per-bucket permit tracker for {@code node_limit} and the life of each node permit. It acquires permits, hands a released
 * permit straight to the oldest retained request of its bucket, and settles a bucket's retained requests under the live group
 * config. {@link WorkloadGroupService} keeps the admission policy and calls into this service.
 *
 * @opensearch.internal
 */
final class WorkloadGroupNodeThrottleService {

    private static final Logger logger = LogManager.getLogger(WorkloadGroupNodeThrottleService.class);

    // Node-local in-flight counters per throttle bucket.
    private final WorkloadGroupThrottleTracker throttleTracker = new WorkloadGroupThrottleTracker();
    private final ThreadPool threadPool;
    // Coordinator-local request queues, for searches a node limit denied and for searches that try shared_limit.
    private final WorkloadGroupQueueService queueService;
    // A workload group's live config by id, read from the applied cluster state.
    private final Function<String, WorkloadGroup> liveGroups;
    // Why the shared tier cannot admit retained requests at the moment, or null if it can admit those of a group with a
    // positive shared_limit. It reads the shared tier's owner ring at call time (see canWaitIn).
    private final Supplier<String> sharedTierRefusal;
    // The shared-tier rule canWaitIn applies. A positive shared_limit admits while sharedTierRefusal gives no reason.
    private final IntPredicate sharedTierAdmits;

    WorkloadGroupNodeThrottleService(
        ThreadPool threadPool,
        WorkloadGroupQueueService queueService,
        Function<String, WorkloadGroup> liveGroups,
        Supplier<String> sharedTierRefusal
    ) {
        this.threadPool = threadPool;
        this.queueService = queueService;
        this.liveGroups = liveGroups;
        this.sharedTierRefusal = sharedTierRefusal;
        this.sharedTierAdmits = sharedLimit -> sharedLimit >= 1 && sharedTierRefusal.get() == null;
    }

    /**
     * Acquires a node permit for {@code bucketKey}, or returns {@code null} if the bucket is at {@code nodeLimit}. While the
     * bucket has retained requests, any free slots go to them first, oldest first, so after a {@code node_limit} increase a
     * new request waits behind them.
     */
    Releasable tryAcquire(String groupId, String bucketKey, int nodeLimit) {
        // Queued requests come first. Give any free slots to the bucket's backlog, oldest first, before this request tries
        // for one. Like the completion hand-off, this includes pending requests, at the cost of a bucket lock per
        // arrival while the bucket retains any.
        if (queueService.hasRetained(groupId, bucketKey)) {
            sweepDrainNode(groupId, bucketKey);
        }
        return acquireNodePermit(groupId, bucketKey, nodeLimit);
    }

    /**
     * Parks a request that {@code node_limit} denied, to wait for a node permit of its bucket. Returns {@code false} without
     * parking if {@code sizePerBucket} turns queueing off or the bucket or group queue is full.
     */
    boolean park(String groupId, String bucketKey, WorkloadGroupTask task, int sizePerBucket, ActionListener<Releasable> listener) {
        if (queueService.tryEnqueue(groupId, bucketKey, task, sizePerBucket, listener) == false) {
            return false;
        }
        // Closes the deny-then-park race. A completion that freed its slot after this request's acquire failed, but before
        // the request was queued, saw an empty queue and released the slot to nobody. Retry once now that the request is
        // visible. Like the sweep, this admits the bucket head only against a slot it actually acquires. It also releases
        // the bucket untracked if the config changed after this request read its config (see canWaitIn).
        sweepDrainNode(groupId, bucketKey);
        return true;
    }

    /** Backstop sweep over every bucket with retained requests, run by {@link WorkloadGroupService#doRun}. */
    void sweep() {
        queueService.sweep(this::sweepDrainNode);
    }

    /**
     * Settles one bucket at once, as the backstop sweep does. The shared tier calls it once a request it refused starts
     * waiting (see {@link WorkloadGroupSharedThrottleService#acquireOrPark}), as {@link #park} does after it queues a
     * request. So the request is released at once if requests can no longer wait in the bucket (see
     * {@link #canWaitIn}), for example after a config change it did not read. A node permit that freed after its node
     * acquire failed but before it was retained, which the completing request could hand to nobody, admits the bucket's
     * oldest retained request.
     */
    void settle(String groupId, String bucketKey) {
        sweepDrainNode(groupId, bucketKey);
    }

    /**
     * This coordinator's request queues, which the shared tier retains its requests in as well. Only for wiring the
     * shared tier (see {@link WorkloadGroupService#setSharedThrottleService}).
     */
    WorkloadGroupQueueService queueService() {
        return queueService;
    }

    /** Whether the task {@code taskId} is waiting in group {@code groupId}'s queue. */
    boolean isQueued(String groupId, long taskId) {
        return queueService.isWaiting(groupId, taskId);
    }

    /** The number of requests waiting in group {@code groupId}'s queue. */
    int waitingDepth(String groupId) {
        return queueService.waitingDepth(groupId);
    }

    /**
     * Settles the queues of the supplied groups under their new config on one asynchronous task. Each bucket with retained
     * requests goes through {@link #sweepDrainNode}, which releases the buckets the new config no longer queues in and fills
     * permits a raised limit added. {@link WorkloadGroupService#clusterChanged} calls it after the new state is visible, so
     * the sweep reads the new config and never releases a request that queued under it. Config updates run on cluster-state
     * application threads, which must not poll deep queues and complete one listener per request.
     */
    void sweepGroupsAsync(Set<String> groupIds) {
        if (groupIds.isEmpty()) {
            return;
        }
        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> queueService.sweep((groupId, bucketKey) -> {
            if (groupIds.contains(groupId)) {
                try {
                    sweepDrainNode(groupId, bucketKey);
                } catch (Exception e) {
                    logger.warn("Failed to settle the queued backlog for workload group [" + groupId + "]", e);
                }
            }
        }));
    }

    // While WLM is not ENABLED, retained requests would still wait for node permits or shared grants under limits WLM
    // no longer enforces, and while DISABLED the backstop sweep never runs. So WorkloadGroupService#doRun calls this on
    // every run while WLM is not ENABLED, which releases them untracked, including one that parks after the switch.
    // That covers a pending request, whose acquire's outcome then finds the request gone. With an empty queue this only
    // reads each group's depth. Unlike a config change, this release does not check the bucket against the live config,
    // so a park racing a re-enable is released too, which is accepted since mode switches are rare.
    void releaseQueuedRequestsWhileNotEnabled() {
        if (queueService.hasRetainedRequests() == false) {
            return;
        }
        for (String groupId : queueService.queuedGroupIds()) {
            if (queueService.retainedDepth(groupId) > 0) {
                releaseQueuedGroup(groupId, "WLM is not enabled");
            }
        }
    }

    private void releaseQueuedGroup(String groupId, String reason) {
        try {
            final int released = queueService.releaseAllUntracked(groupId);
            if (released > 0) {
                logger.info("Released {} queued request(s) for workload group [{}]: {}.", released, groupId, reason);
            }
        } catch (Exception e) {
            logger.warn("Failed to release the queued backlog for workload group [" + groupId + "]", e);
        }
    }

    /**
     * Whether a request can still wait in {@code bucketKey} under the group's live config {@code liveGroup}, with the
     * shared tier as this node sees it now. See {@link #canWaitIn(WorkloadGroup, String, IntPredicate)} for the rule.
     */
    boolean canWaitIn(WorkloadGroup liveGroup, String bucketKey) {
        return canWaitIn(liveGroup, bucketKey, sharedTierAdmits);
    }

    /**
     * Whether a request can still wait in {@code bucketKey} under the group's live config {@code liveGroup}. A request waits
     * for a node permit or a shared grant of its own bucket, so the live group must exist, must not be in {@code MONITOR},
     * must still throttle by the dimension the bucket key names, and must have a tier that can admit the request. That is
     * its node tier, or its shared tier while {@code sharedTierAdmits} accepts the group's {@code shared_limit}. The rule
     * this node applies ({@link #canWaitIn(WorkloadGroup, String)}) accepts it while the limit is positive, some node can
     * own the bucket, and every node that can own one supports shared-tier queueing. A limit below 1 turns its tier off,
     * the same as unset. When this returns false, a request that read the live config would not wait there, so the bucket
     * holds only requests that queued under an older config or while the shared tier could still admit them, and
     * {@link #sweepDrainNode} releases them untracked. That covers a deleted group, a {@code by} change, a switch to
     * {@code MONITOR}, a group left with no tier that can admit, such as one whose only limit was removed, and a group only
     * the shared tier could admit once that tier refuses. Numeric limit and queue size changes keep the bucket, as does
     * adding or removing one tier while the other can still admit, and a raised {@code node_limit} is filled oldest first.
     * {@link #releaseQueuedRequestsWhileNotEnabled} releases everything while global WLM is not {@code ENABLED}.
     * <p>
     * The release is a best-effort cutover. The released backlog (at most
     * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} requests per group on each coordinator) starts at once with
     * no permit on top of new arrivals. That briefly exceeds the new limits after a rare operator action, which is accepted.
     */
    static boolean canWaitIn(WorkloadGroup liveGroup, String bucketKey, IntPredicate sharedTierAdmits) {
        if (liveGroup == null || liveGroup.getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR) {
            return false;
        }
        final Settings throttling = liveGroup.getMutableWorkloadGroupFragment().getThrottling();
        if (isNodeTierActive(throttling) == false
            && sharedTierAdmits.test(WorkloadGroupThrottleSettings.sharedLimitOrUnset(throttling)) == false) {
            return false;
        }
        final String by = effectiveBy(throttling);
        return by != null && bucketKey.startsWith(liveGroup.get_id() + BUCKET_KEY_DELIMITER + by + BUCKET_KEY_DELIMITER);
    }

    // Why requests can no longer wait in bucketKey under the group's live config, for the release log, or null if they still
    // can (see canWaitIn). When the config would keep them with a shared tier that admits any positive shared_limit, the
    // shared tier is what refuses them, and sharedTierRefusal says why. That is a topology release with no operator action
    // behind it, so it is logged as a warning. With a node before 3.11, the released requests run above a shared_limit that
    // new arrivals are still counted against. With no eligible owner, no node counts shared_limit, so they run as new
    // arrivals do. Otherwise the config itself no longer queues them.
    @Nullable
    private Release releaseReason(WorkloadGroup liveGroup, String bucketKey) {
        if (canWaitIn(liveGroup, bucketKey)) {
            return null;
        }
        if (canWaitIn(liveGroup, bucketKey, sharedLimit -> sharedLimit >= 1)) {
            final String refusal = sharedTierRefusal.get();
            return refusal == null ? null : new Release(refusal, true);
        }
        return new Release("its config no longer queues them", false);
    }

    // A release decision for the log: its reason, and whether cluster topology rather than a config change caused it.
    private record Release(String reason, boolean topology) {
    }

    // The effective throttle dimension, or null if this node cannot interpret the throttling config.
    private static String effectiveBy(Settings throttling) {
        try {
            return WorkloadGroupThrottleSettings.getEffectiveBy(throttling);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean isNodeTierActive(Settings throttling) {
        try {
            return WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling) > 0;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    // Acquires a node-local permit for admission, wrapped so its close() can hand the slot to a queued request.
    private Releasable acquireNodePermit(String groupId, String bucketKey, int nodeLimit) {
        return wrapNodePermit(throttleTracker.tryAcquire(bucketKey, nodeLimit), groupId, bucketKey);
    }

    // Wraps a raw node permit so its close() atomically hands the still-held tracker slot to the oldest queued request
    // for this bucket. The tracker count remains occupied while the queue lock is held, so a racing new arrival cannot
    // barge ahead in a release-then-reacquire window. Only when there is no queued request is the raw slot released.
    // Every handed-off request receives a fresh one-shot wrapper around the same raw permit, so the chain can continue
    // until the queue empties, at which point the underlying tracker permit is closed exactly once.
    //
    // node_limit is re-read on every handoff. If a live decrease leaves the bucket above its new limit (or the node tier
    // is no longer active), this completion releases instead of transferring, and the reacquire path then admits only after
    // the count falls below the new ceiling. This preserves dynamic-limit enforcement while keeping the normal
    // steady-limit path atomic.
    private Releasable wrapNodePermit(Releasable raw, String groupId, String bucketKey) {
        if (raw == null) {
            return null;
        }
        final AtomicBoolean closed = new AtomicBoolean(false);
        return () -> {
            if (closed.compareAndSet(false, true) == false) {
                return;
            }

            // Keep the raw tracker slot occupied while selecting the queue head. At or under the current limit it is safe
            // to transfer an existing slot. Above a lowered limit, release it so concurrency can converge downward.
            // Checked per bucket, since a node permit can only admit a request retained on its own bucket, pending ones included.
            if (queueService.hasRetained(groupId, bucketKey)) {
                final int liveNodeLimit = currentNodeLimit(groupId);
                if (liveNodeLimit > 0
                    && throttleTracker.inFlight(bucketKey) <= liveNodeLimit
                    && queueService.handoffNodePermit(groupId, bucketKey, wrapNodePermit(raw, groupId, bucketKey))) {
                    return;
                }
            }

            raw.close();

            // Recovery path for a concurrent enqueue or a live limit decrease. The normal steady-state queue handoff
            // returned above without exposing a free slot, so only these uncommon cases retain the reacquire race.
            if (queueService.hasRetained(groupId, bucketKey)) {
                final int liveNodeLimit = currentNodeLimit(groupId);
                if (liveNodeLimit > 0) {
                    queueService.drainNode(groupId, bucketKey, () -> acquireNodePermit(groupId, bucketKey, liveNodeLimit));
                }
            }
        };
    }

    /**
     * Settles one bucket under the group's live config. Run by the sweep, by a config change (see {@link #sweepGroupsAsync}),
     * before a new request tries for a node permit in a bucket with retained requests, and once right after a request parks
     * for a node permit (see {@link #park}) or starts waiting after the shared tier refused it (see {@link #settle}).
     * If its requests can no longer wait there (see {@link #canWaitIn(WorkloadGroup, String)}), they are released untracked,
     * and the release log names the reason. Otherwise, with a node tier, it admits the bucket's requests, oldest first,
     * while node permits are free, and is a no-op if none is. This recovers a request the completion hand-off missed and
     * fills slots a raised {@code node_limit} added, without re-running full admission and without dequeuing and
     * re-parking, so a still-waiting request stays parked in place. With only a shared tier it is a no-op, since grants the
     * bucket's owner pushes admit the bucket's requests.
     */
    private void sweepDrainNode(String groupId, String bucketKey) {
        // One live read of the group, the same live read the completion hand-off uses.
        final WorkloadGroup workloadGroup = liveGroups.apply(groupId);
        if (canWaitIn(workloadGroup, bucketKey) == false) {
            // Re-checked under the bucket lock, so a request that parked under a newer config in the meantime stays. The
            // reason is read there as well, so the log names the state the release was decided on.
            final Release[] release = new Release[1];
            final int released = queueService.releaseAllUntracked(groupId, bucketKey, () -> {
                release[0] = releaseReason(liveGroups.apply(groupId), bucketKey);
                return release[0] != null;
            });
            if (released > 0) {
                if (release[0].topology()) {
                    logger.warn("Released {} queued request(s) for workload group [{}]: {}.", released, groupId, release[0].reason());
                } else {
                    logger.info("Released {} queued request(s) for workload group [{}]: {}.", released, groupId, release[0].reason());
                }
            }
            return;
        }
        final Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        if (isNodeTierActive(throttling) == false) {
            // Shared tier only. Grants the bucket's owner pushes admit its requests, and the shared tier's waiter reconcile
            // keeps this coordinator registered with that owner (see WorkloadGroupSharedThrottleService#reconcileRetainedWaiters).
            return;
        }
        final int nodeLimit = WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling);
        // Fill every free slot, oldest first, not just one, since a raised node_limit adds several slots that no completion
        // will hand to the backlog. The tracker's tryAcquire against the live limit stops the loop, and the count cap is
        // only a backstop.
        int admitted = 0;
        while (admitted < nodeLimit && queueService.drainNode(groupId, bucketKey, () -> acquireNodePermit(groupId, bucketKey, nodeLimit))) {
            admitted++;
        }
    }

    /**
     * The group's <em>current</em> {@code node_limit} from cluster state, or {@link WorkloadGroupThrottleSettings#UNSET_LIMIT}
     * if the group is gone, the tier is not configured, or its config cannot be read. Read fresh (not captured) everywhere
     * a drain re-acquires, so a live limit update takes effect on the very next drain.
     */
    private int currentNodeLimit(String groupId) {
        try {
            WorkloadGroup workloadGroup = liveGroups.apply(groupId);
            if (workloadGroup == null) {
                return WorkloadGroupThrottleSettings.UNSET_LIMIT;
            }
            return WorkloadGroupThrottleSettings.NODE_LIMIT.get(workloadGroup.getMutableWorkloadGroupFragment().getThrottling());
        } catch (Exception e) {
            return WorkloadGroupThrottleSettings.UNSET_LIMIT;
        }
    }
}
