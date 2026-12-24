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
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterStateListener;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.metadata.WorkloadGroupMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.UUIDs;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.RemoteTransportException;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.SharedThrottleTracker.ExpiredPermit;
import org.opensearch.wlm.SharedThrottleTracker.Reservation;
import org.opensearch.wlm.SharedWaiterRegistry.PendingGrant;
import org.opensearch.wlm.SharedWaiterRegistry.PickedWaiter;
import org.opensearch.wlm.WorkloadGroupQueue.QueuedRequest;
import org.opensearch.wlm.WorkloadGroupQueue.WaitingTransition;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

import static org.opensearch.wlm.WorkloadGroupThrottleSettings.isSharedTierActive;
import static org.opensearch.wlm.WorkloadGroupThrottleSettings.sharedLimitOrUnset;

/**
 * Cluster-level ({@code shared_limit}) throttle tier. Each throttle bucket has one authoritative in-flight counter on
 * the node that owns it per a consistent-hash ring ({@link ThrottleOwnerSelector}). This service is both the
 * coordinator-side client that acquires and releases shared permits and the owner-side host of the
 * {@link SharedThrottleTracker} and the {@link SharedWaiterRegistry} for the buckets this node owns.
 * <p>
 * The acquire is asynchronous so the calling thread never blocks on the round trip; when the coordinator owns the
 * bucket itself it short-circuits to the local tracker with no network hop.
 * <p>
 * Fail-closed: if the owner gives no answer (timeout, disconnect, missing handler), the caller is told the shared tier
 * is unavailable ({@link #isUnavailable}) and parks the request if it may wait in its group's queue and there is room,
 * or rejects it (MONITOR still admits), so {@code shared_limit} is never silently exceeded. With no eligible
 * owner at all ({@link #hasEligibleOwner}), no node counts {@code shared_limit}, so {@link WorkloadGroupService}
 * treats it as unset instead.
 * <p>
 * Release ordering: an acquire answered too late is reported unavailable by the coordinator's own timer, but its
 * response handler stays registered and releases a late grant when it arrives. A release is therefore only ever sent
 * after the owner granted, so it can never overtake the acquire and strand the permit. A permit whose release never
 * arrives is purged when its coordinator leaves the cluster. At TTL expiry, the owner checks the coordinator's existing
 * task manager: active searches renew their permits, and finished searches free their slots. A failed check extends
 * the permit briefly, so admission and the periodic sweep can retry without a separate backoff timer.
 * A search waiting in the coordinator's queue holds no permit, so its check frees the slot too (see {@link #checkTasks}).
 * <p>
 * Queueing uses owner-push. A coordinator that retains a request asks, with its acquire, to be registered as a waiter on
 * the bucket if the acquire is denied. When a slot frees (a release, a task check, a coordinator purge or a
 * {@code shared_limit} increase), or a coordinator registers, the owner reserves a permit and pushes it to a registered
 * coordinator ({@link #GRANT_ACTION_NAME}), which admits its oldest retained request with it.
 * A request that parked without a registration, or whose wake-up was lost, is recovered by the coordinator's backstop
 * pass ({@link #reconcileRetainedWaiters}, about every 5s), which registers the coordinator with the bucket's current
 * owner. Requests wait for this tier only while every node that can own a bucket supports queueing
 * ({@link #ownersSupportQueueing}).
 */
@ExperimentalApi
public class WorkloadGroupSharedThrottleService implements ClusterStateListener {

    static final String ACQUIRE_ACTION_NAME = "internal:wlm/throttle/shared/acquire";
    static final String RELEASE_ACTION_NAME = "internal:wlm/throttle/shared/release";
    static final String CHECK_TASKS_ACTION_NAME = "internal:wlm/throttle/shared/check_tasks";
    // Owner -> coordinator. Pushes a permit reserved for a waiting coordinator, which admits its oldest retained request.
    static final String GRANT_ACTION_NAME = "internal:wlm/throttle/shared/grant";
    // Coordinator -> owner. Idempotently registers the coordinator as a waiter for a bucket where it retains requests,
    // and makes the owner offer any free capacity. Sent after an owner change and by the waiter reconcile.
    static final String REGISTER_WAITER_ACTION_NAME = "internal:wlm/throttle/shared/register_waiter";

    // Fixed constants rather than cluster settings: internal coordination knobs an operator should not need to tune.
    //
    // How long a request waits for the owner's acquire reply before the shared tier is reported unavailable. Enforced by a
    // coordinator-side timer, NOT a transport timeout: the response handler outlives it (up to ACQUIRE_REPLY_BACKSTOP),
    // so a late grant is still seen and released after the owner granted it.
    static final TimeValue ACQUIRE_TIMEOUT = TimeValue.timeValueMillis(200);
    // Overrides ACQUIRE_TIMEOUT for tests. Deliberately not registered: a node rejects the key unless a test plugin
    // registers it, so it is not an operator setting.
    static final Setting<TimeValue> ACQUIRE_TIMEOUT_SETTING = Setting.timeSetting(
        "wlm.workload_group.throttle.shared_acquire_timeout",
        ACQUIRE_TIMEOUT,
        Setting.Property.NodeScope
    );
    // Transport timeout of the acquire's response handler. Only bounds how long a reply that never comes (half-open
    // connection) keeps the handler registered; a grant later than this falls back to the coordinator purge or the TTL.
    static final TimeValue ACQUIRE_REPLY_BACKSTOP = TimeValue.timeValueSeconds(30);
    // Timeout for the fire-and-forget RELEASE. Nothing waits on it and expiry checks are the backstop, so it is long; it is
    // still bounded so a half-open connection can't pin the response handler.
    // Intentional: an owner stalled longer than these 30s windows while still a member makes TransportService log one
    // late-response WARN per pending acquire or release when it recovers, and an acquire it grants then has no handler left
    // to release it, so that permit stays counted until its expiry check (about PERMIT_TTL). Accepted as rare: fault
    // detection normally removes an owner stalled that long, moving its buckets, rather than adding a per-owner fast-fail.
    static final TimeValue RELEASE_TIMEOUT = TimeValue.timeValueSeconds(30);
    // Timeout of a pushed GRANT, which is off the request hot path. It gives a paused coordinator far longer than an
    // acquire gets, yet reclaims the reservation long before the permit TTL. REGISTER_WAITER uses it too, where it only
    // bounds how long the reply handler stays registered. A reply after the timeout logs a late-response WARN, which the
    // 200ms acquire budget would cause for any slow coordinator or owner.
    static final TimeValue GRANT_TIMEOUT = TimeValue.timeValueSeconds(5);
    // How often a coordinator re-registers with the owner of every bucket where it has waiting requests (see
    // reconcileWaitingBuckets). It bounds the extra wait after a lost or missing owner-push wake-up to about one interval,
    // once the owner can register this coordinator. Each pass sends at most one REGISTER_WAITER per remote-owned bucket
    // with waiting requests, whether or not a wake-up went missing, so the interval trades that traffic against the wait.
    static final TimeValue WAITER_RECONCILE_INTERVAL = TimeValue.timeValueSeconds(5);
    // Only expired permits trigger task checks. Short searches add no task lookup, renewal message, or scheduled timer.
    // A checked permit stays counted until its task is confirmed finished or waiting in its coordinator's queue (see
    // checkTasks). An active task renews it for another TTL.
    static final long PERMIT_TTL_NANOS = TimeValue.timeValueMinutes(5).nanos();
    // A full bucket also detects expired permits during admission, without waiting for the periodic sweep.
    // That covers every acquire while the bucket has no registered waiter, and every offer that reaches a reservation,
    // including the offer a REGISTER_WAITER triggers. So a lost permit in a bucket with parked requests is found about
    // one reconcile pass after its TTL, and its task check offers the freed slot. The sweep covers buckets that see
    // neither, where TTL + SWEEP_INTERVAL only bounds how long a leaked permit stays counted.
    static final TimeValue SWEEP_INTERVAL = TimeValue.timeValueMinutes(5);
    static final TimeValue CHECK_TIMEOUT = TimeValue.timeValueSeconds(5);
    // Failed checks renew for this shorter TTL; the existing admission and sweep paths trigger the next check.
    // Intentional: repeated failures can keep permits counted indefinitely while the coordinator remains in membership,
    // preserving accounting for potentially active searches at the cost of extra 429s. A successful check resolves
    // liveness; node removal purges the coordinator's permits.
    static final TimeValue FAILED_CHECK_TTL = TimeValue.timeValueSeconds(30);
    static final int MAX_TASKS_PER_CHECK = 500;
    // Cap on expired permits waiting for a check. It holds only permits that outlived their TTL (long-running or leaked),
    // so it should never fill; an overflowing permit is treated like a failed check (extended by FAILED_CHECK_TTL).
    static final int MAX_QUEUED_CHECKS = 1_000;
    // The offer loop's pass cap is its budget, plus OFFER_PASSES_PER_INITIAL_WAITER for each waiter registered when it
    // starts, plus OFFER_EXTRA_PASSES. Each pass spends one slot of the budget, drops a waiter or ends the loop, so
    // without new registrations the loop ends within its budget plus one pass per initial waiter, and the second pass per
    // waiter is spare. The extra passes leave room for a few coordinators that register while the loop runs, such as a
    // local waiter dropped and registered again. A small fixed number suffices, since reaching the cap only ends that offer
    // early and the next release, expiry check or registration offers what is still free.
    private static final int OFFER_PASSES_PER_INITIAL_WAITER = 2;
    private static final int OFFER_EXTRA_PASSES = 8;

    private static final Logger logger = LogManager.getLogger(WorkloadGroupSharedThrottleService.class);

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final TransportService transportService;
    private final TaskManager taskManager;
    private final SharedThrottleTracker tracker;
    private final TimeValue acquireTimeout;
    // Owner-side queue only for expired permits, with no per-search renewal timer.
    private final BlockingQueue<ExpiredPermit> expiredChecks = new LinkedBlockingQueue<>(MAX_QUEUED_CHECKS);
    private final AtomicBoolean checksScheduled = new AtomicBoolean();
    private volatile Map<String, DiscoveryNode> coordinatorsByEphemeralId = Map.of();
    private volatile boolean stopped;

    // Immutable ring snapshot, swapped wholesale so readers never see a half-built ring.
    private final AtomicReference<ThrottleOwnerSelector> ring = new AtomicReference<>();
    // Set once the first cluster-state event has been compared in full. Written only on the cluster applier thread; read by
    // owner-side admission, which trusts the coordinator's routing until it is set.
    private volatile boolean ringInitialized;
    private volatile Scheduler.Cancellable sweepTask;
    private volatile Scheduler.Cancellable waiterReconcileTask;

    // Owner side. The coordinators waiting on each bucket this node owns, and the GRANTs offered to them that await a
    // reply (see SharedWaiterRegistry).
    private final SharedWaiterRegistry registry;

    // Coordinator side, wired by setQueueService.
    private volatile WorkloadGroupQueueService queueService;
    private volatile BiConsumer<String, String> settleBucket;

    public WorkloadGroupSharedThrottleService(ClusterService clusterService, ThreadPool threadPool, TransportService transportService) {
        this(clusterService, threadPool, transportService, ACQUIRE_TIMEOUT_SETTING.get(clusterService.getSettings()));
    }

    // Package-private: lets unit tests choose the acquire timeout.
    WorkloadGroupSharedThrottleService(
        ClusterService clusterService,
        ThreadPool threadPool,
        TransportService transportService,
        TimeValue acquireTimeout
    ) {
        this(clusterService, threadPool, transportService, acquireTimeout, System::nanoTime);
    }

    WorkloadGroupSharedThrottleService(
        ClusterService clusterService,
        ThreadPool threadPool,
        TransportService transportService,
        TimeValue acquireTimeout,
        LongSupplier nanoTimeSupplier
    ) {
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.transportService = transportService;
        this.taskManager = transportService.getTaskManager();
        this.tracker = new SharedThrottleTracker(nanoTimeSupplier, this::checkExpiredPermits);
        this.registry = new SharedWaiterRegistry(clusterService::localNode);
        this.acquireTimeout = acquireTimeout;
        // Start with an empty ring: there is no applied cluster state yet during node construction. The first
        // clusterChanged populates it (see there).
        this.ring.set(ThrottleOwnerSelector.fromDiscoveryNodes(DiscoveryNodes.EMPTY_NODES));
        clusterService.addListener(this);
        // None of the handlers trips the in-flight breaker: messages are small and bounded, and tripping it would turn one
        // owner's heap pressure into fail-closed 429s for every bucket it owns and strand breaker-rejected releases.
        transportService.registerRequestHandler(
            ACQUIRE_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            AcquirePermitRequest::new,
            (request, channel, task) -> channel.sendResponse(handleAcquire(request))
        );
        transportService.registerRequestHandler(
            RELEASE_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            ReleasePermitRequest::new,
            (request, channel, task) -> {
                handleRelease(request);
                channel.sendResponse(ReleasePermitResponse.INSTANCE);
            }
        );
        transportService.registerRequestHandler(
            GRANT_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            GrantPermitRequest::new,
            (request, channel, task) -> channel.sendResponse(handleGrant(request))
        );
        transportService.registerRequestHandler(
            CHECK_TASKS_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            TaskCheckRequest::new,
            (request, channel, task) -> channel.sendResponse(checkTasks(request))
        );
        transportService.registerRequestHandler(
            REGISTER_WAITER_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            RegisterWaiterRequest::new,
            (request, channel, task) -> channel.sendResponse(handleRegisterWaiter(request))
        );
    }

    /** Starts the TTL sweep and the waiter reconcile. Call exactly once, at node start, since a second call schedules both again. */
    public void start() {
        // Does not touch the ring: the initial cluster state may not be applied yet at node start.
        sweepTask = threadPool.scheduleWithFixedDelay(() -> {
            try {
                tracker.sweepExpired();
            } catch (Exception e) {
                logger.warn("Shared throttle TTL sweep failed", e);
            }
        }, SWEEP_INTERVAL, ThreadPool.Names.GENERIC);
        waiterReconcileTask = threadPool.scheduleWithFixedDelay(() -> {
            try {
                reconcileWaitingBuckets();
            } catch (Exception e) {
                logger.warn("Shared throttle waiter reconcile failed", e);
            }
        }, WAITER_RECONCILE_INTERVAL, ThreadPool.Names.GENERIC);
    }

    public void stop() {
        stopped = true;
        if (sweepTask != null) {
            sweepTask.cancel();
        }
        if (waiterReconcileTask != null) {
            waiterReconcileTask.cancel();
        }
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        // Membership drives the ring, so a node change must rebuild it whatever else the event changed.
        updateRingIfNodesChanged(event);

        // The hooks below react to workload group changes only.
        if (event.changedCustomMetadataSet().contains(WorkloadGroupMetadata.TYPE) == false) {
            return;
        }
        final Map<String, WorkloadGroup> previousGroups = event.previousState().metadata().workloadGroups();
        final Map<String, WorkloadGroup> currentGroups = event.state().metadata().workloadGroups();

        // No deregistration RPC follows a deleted group or a removed shared tier, so drop its buckets' waiters here. A
        // coordinator that registers after this runs is dropped by the bucket's next offer (see offerSharedSlots).
        scheduleWaiterRemovalForLostSharedTiers(previousGroups, currentGroups);

        // A shared_limit increase adds slots that no release will offer, so offer exactly the added capacity here.
        scheduleSharedLimitIncreaseDrives(previousGroups, currentGroups);
    }

    // Rebuilds the owner ring when the eligible-owner set changed, and runs the ownership-change hooks for the new ring.
    private void updateRingIfNodesChanged(ClusterChangedEvent event) {
        // The first event must NOT be gated on nodesChanged(): the initial applied state already contains the local node,
        // so on a single-node (or otherwise stable) cluster nodesChanged() is never true and the ring would stay empty,
        // failing every shared acquire closed for the node's lifetime.
        // After that, an event without node changes cannot change the eligible set and is skipped. nodesChanged() compares
        // by ephemeral id, so a same-id restart still counts. Any future eligibility input that can change without a node
        // change must bypass this early return.
        if (ringInitialized && event.nodesChanged() == false) {
            return;
        }
        final Map<String, DiscoveryNode> coordinators = new HashMap<>();
        for (DiscoveryNode node : event.state().nodes()) {
            coordinators.put(node.getEphemeralId(), node);
        }
        coordinatorsByEphemeralId = Map.copyOf(coordinators);
        // Free a departed coordinator's permits now rather than after the TTL. Intentional: a coordinator removed while still
        // alive (e.g. failed follower checks during a long GC) keeps running its in-flight searches, so the bucket can briefly
        // admit up to that coordinator's share above shared_limit until they drain; their later releases are no-ops. Removal
        // is by ephemeral id (a same-id restart purges the old incarnation) and independent of the ring comparison below,
        // since any removed node, whatever its roles, may have been a coordinator.
        if (event.nodesChanged() && event.nodesDelta().removed()) {
            purgeRemovedCoordinators(event.nodesDelta().removedNodes());
        }
        // Compared by DiscoveryNode equality (ephemeral id) so a same-id restart replaces the stale node; rebuilt only when
        // the eligible set actually differs.
        Set<DiscoveryNode> candidate = ThrottleOwnerSelector.eligibleNodeSet(event.state().nodes());
        final ThrottleOwnerSelector previousRing = ring.get();
        if (previousRing.eligibleNodeSet().equals(candidate) == false) {
            final ThrottleOwnerSelector currentRing = ThrottleOwnerSelector.fromDiscoveryNodes(event.state().nodes());
            ring.set(currentRing);

            // Drop the waiters of buckets that moved away. Their permit records stay until release or TTL, and the
            // former-owner fence keeps them from creating new permits.
            removeWaitersForLostOwnership(currentRing);

            // Re-register this coordinator's retained buckets whose owner changed, off the cluster-applier thread.
            scheduleWaiterReRegistrationAfterOwnerChange(previousRing, currentRing);
        }
        ringInitialized = true;
    }

    private void purgeRemovedCoordinators(Iterable<DiscoveryNode> removedNodes) {
        final Set<String> removed = new HashSet<>();
        for (DiscoveryNode node : removedNodes) {
            removed.add(node.getEphemeralId());
        }
        final Map<String, Integer> freedByBucket = tracker.releaseAllFrom(removed);
        registry.removeCoordinators(removed);
        if (freedByBucket.isEmpty()) {
            return;
        }
        try {
            // Offering sends GRANTs, so never on the cluster-applier thread. offerSharedSlots re-checks ownership.
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                for (Map.Entry<String, Integer> freed : freedByBucket.entrySet()) {
                    try {
                        offerSharedSlots(freed.getKey(), freed.getValue());
                    } catch (Exception e) {
                        logger.debug("Failed to offer shared capacity freed by a coordinator purge for bucket [" + freed.getKey() + "]", e);
                    }
                }
            });
        } catch (Exception e) {
            // GENERIC queues even at shutdown, so this only guards an unexpected failure. Later releases and the sweep
            // still drive owner-push.
            logger.debug("Could not schedule shared-throttle grants after a coordinator purge", e);
        }
    }

    // Drops the waiters and pending grants of the buckets this node no longer owns. A dropped grant's callback still assigns
    // or releases its own reservation, and a reservation still recorded when this node regains the bucket counts against
    // the live limit.
    private void removeWaitersForLostOwnership(ThrottleOwnerSelector currentRing) {
        registry.removeLostBuckets(bucketKey -> isLocalOwner(currentRing, bucketKey) == false);
    }

    private void scheduleWaiterRemovalForLostSharedTiers(
        Map<String, WorkloadGroup> previousGroups,
        Map<String, WorkloadGroup> currentGroups
    ) {
        final Set<String> groupsWithoutSharedTier = new HashSet<>();
        for (Map.Entry<String, WorkloadGroup> entry : previousGroups.entrySet()) {
            final WorkloadGroup currentGroup = currentGroups.get(entry.getKey());
            if (currentGroup == entry.getValue()) {
                continue; // the same instance, so the group did not change
            }
            if (isSharedTierActive(sharedLimitOrUnset(entry.getValue().getMutableWorkloadGroupFragment().getThrottling())) == false) {
                continue;
            }
            if (currentGroup == null
                || isSharedTierActive(sharedLimitOrUnset(currentGroup.getMutableWorkloadGroupFragment().getThrottling())) == false) {
                groupsWithoutSharedTier.add(entry.getKey());
            }
        }
        if (groupsWithoutSharedTier.isEmpty()) {
            return;
        }

        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                // Snapshot on the worker, which also covers registrations that raced the cluster-state update.
                for (String bucketKey : registry.bucketKeys()) {
                    if (groupsWithoutSharedTier.contains(WorkloadGroupService.groupIdOf(bucketKey))) {
                        try {
                            // Re-checked under the map lock that registration uses, so a waiter registered after a newer
                            // state restored the shared tier stays.
                            registry.removeBucketIf(bucketKey, key -> isSharedTierActive(currentSharedLimit(key)) == false);
                        } catch (Exception e) {
                            logger.debug("Failed to remove stale shared-throttle waiters for bucket [" + bucketKey + "]", e);
                        }
                    }
                }
                // The pending grants stay, since each grant's callback settles its own reservation.
            });
        } catch (Exception e) {
            // GENERIC queues even at shutdown, so this only guards an unexpected failure.
            logger.debug("Could not schedule shared-throttle waiter cleanup after a group lost its shared tier", e);
        }
    }

    private void scheduleWaiterReRegistrationAfterOwnerChange(ThrottleOwnerSelector previousRing, ThrottleOwnerSelector currentRing) {
        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                // A snapshot, since the queues keep changing while this task runs.
                for (String bucketKey : queueService.retainedBucketKeys()) {
                    try {
                        final DiscoveryNode previousOwner = previousRing.ownerFor(bucketKey).orElse(null);
                        final DiscoveryNode currentOwner = currentRing.ownerFor(bucketKey).orElse(null);
                        if (Objects.equals(previousOwner, currentOwner)) {
                            continue;
                        }
                        // Skip if a newer ring superseded this one, since that ring's own task registers with its owner.
                        if (Objects.equals(ring.get().ownerFor(bucketKey).orElse(null), currentOwner) == false) {
                            continue;
                        }
                        if (currentSharedLimit(bucketKey) < 1) {
                            continue; // node-only queue, deleted group, or shared tier removed in the same state
                        }
                        if (currentOwner == null) {
                            // No eligible owner, so the node tier's sweep admits or releases the bucket's requests (see
                            // WorkloadGroupNodeThrottleService#canWaitIn).
                            continue;
                        }
                        registerWaiterWithOwner(bucketKey, currentOwner);
                    } catch (Exception e) {
                        // One failing bucket must not stop the buckets after it.
                        logger.debug("Failed to re-register shared-throttle waiter for bucket [" + bucketKey + "] after owner change", e);
                    }
                }
            });
        } catch (Exception e) {
            // GENERIC queues even at shutdown, so this only guards an unexpected failure. Even so, the waiter reconcile
            // still re-registers waiting buckets.
            logger.debug("Could not schedule shared-throttle waiter re-registration after an owner-ring change", e);
        }
    }

    private void scheduleSharedLimitIncreaseDrives(Map<String, WorkloadGroup> previousGroups, Map<String, WorkloadGroup> currentGroups) {
        final Map<String, Integer> addedSlotsByGroup = new HashMap<>();
        for (Map.Entry<String, WorkloadGroup> entry : currentGroups.entrySet()) {
            final WorkloadGroup previousGroup = previousGroups.get(entry.getKey());
            if (previousGroup == null || previousGroup == entry.getValue()) {
                continue;
            }
            final int previousLimit = sharedLimitOrUnset(previousGroup.getMutableWorkloadGroupFragment().getThrottling());
            final int currentLimit = sharedLimitOrUnset(entry.getValue().getMutableWorkloadGroupFragment().getThrottling());
            // A group that gains the shared tier has no waiters here yet, and each registration that follows offers the
            // free capacity (see handleRegisterWaiter).
            if (isSharedTierActive(previousLimit) && currentLimit > previousLimit) {
                addedSlotsByGroup.put(entry.getKey(), currentLimit - previousLimit);
            }
        }
        if (addedSlotsByGroup.isEmpty()) {
            return;
        }

        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                // Snapshot the keys because grant outcomes can concurrently prune the waiter map.
                for (String bucketKey : registry.bucketKeys()) {
                    final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
                    final Integer addedSlots = addedSlotsByGroup.get(groupId);
                    if (addedSlots == null || isStillOwner(bucketKey) == false) {
                        continue;
                    }
                    // Skip a bucket where requests can no longer wait under the new config, such as after a by change or a
                    // switch to MONITOR (see WorkloadGroupNodeThrottleService#canWaitIn). This node owns it, so its shared
                    // tier can admit.
                    if (WorkloadGroupNodeThrottleService.canWaitIn(
                        currentGroups.get(groupId),
                        bucketKey,
                        WorkloadGroupThrottleSettings::isSharedTierActive
                    ) == false) {
                        continue;
                    }
                    try {
                        offerSharedSlots(bucketKey, addedSlots);
                    } catch (Exception e) {
                        // One failing bucket must not stop the offers to the others.
                        logger.debug("Failed to offer added shared capacity for bucket [" + bucketKey + "]", e);
                    }
                }
            });
        } catch (Exception e) {
            // GENERIC queues even at shutdown, so this only guards an unexpected failure. No safety invariant depends
            // on filling added capacity, and the bucket's next acquire or release still offers it.
            logger.debug("Could not schedule shared-throttle grants after a shared_limit increase", e);
        }
    }

    /**
     * Whether any node can own a shared bucket. The ring is empty only when this node's applied cluster state has no data
     * node on {@link WorkloadGroupThrottleSettings#MIN_SUPPORTED_VERSION} or later: every data node is down, or the
     * cluster has none (one that only coordinates cross-cluster searches). Then no node counts {@code shared_limit}, so
     * rejecting would protect nothing. Unlike an owner that exists but cannot be reached, which may still be counting
     * running searches.
     */
    boolean hasEligibleOwner() {
        return ring.get().isEmpty() == false;
    }

    /**
     * Whether every node that can own a bucket supports request queueing (see
     * {@link ThrottleOwnerSelector#ownersSupportQueueing}). Only then may a request wait for this tier, since its bucket's
     * owner must register the coordinator and push it a grant.
     */
    boolean ownersSupportQueueing() {
        return ring.get().ownersSupportQueueing();
    }

    /**
     * Asynchronously acquires one shared permit for {@code bucketKey}, notifying {@code listener} with:
     * <ul>
     *   <li>{@code onResponse} with a {@link Releasable}: granted; close it when the request completes;</li>
     *   <li>{@code onFailure} with a message-less marker, {@link #isDenial} (at its shared limit, or free slots held for its waiters) or
     *       {@link #isUnavailable} (no authoritative answer from the owner). {@link WorkloadGroupService} composes the
     *       user-facing 429, since this service only knows the opaque bucket key;</li>
     *   <li>{@code onFailure} with any other {@link OpenSearchRejectedExecutionException}: the search pool rejected the
     *       hand-off of a grant, which was already released. Never delivered when {@code proceedsOnDenial} is true.</li>
     * </ul>
     * <p>
     * Threading: the local short-circuit notifies inline. A remote outcome after which the search continues (every grant,
     * and every outcome when {@code proceedsOnDenial}) is delivered on the {@link ThreadPool.Names#SEARCH} pool, so the
     * coordinator's pre-fan-out work does not run on the few network threads of one hot owner's connections. A refusal
     * that becomes a 429 is delivered inline, so a throttled tenant's overflow does not queue ahead of other tenants'
     * shard work (see {@code deliverRefusal}). If the search pool rejects the hand-off, refusals and MONITOR grants are
     * delivered inline; any other grant is released and the rejection passed through.
     *
     * @param coordinatorTaskId the search task the permit is for, checked with the coordinator once the permit outlives its TTL
     * @param proceedsOnDenial  whether the caller continues the search even when denied or unavailable (MONITOR)
     */
    void acquireAsync(
        String bucketKey,
        int sharedLimit,
        long coordinatorTaskId,
        boolean proceedsOnDenial,
        ActionListener<Releasable> listener
    ) {
        acquireAsync(bucketKey, sharedLimit, coordinatorTaskId, proceedsOnDenial, false, listener);
    }

    /**
     * As {@link #acquireAsync(String, int, long, boolean, ActionListener)}. With {@code wantsQueue}, set by a caller that
     * retained the request before this RPC (see {@link #acquireOrPark}), a denial also registers this coordinator as a
     * waiter, so a slot that frees later is pushed here as a grant. A denial is reported the same way whether or not the
     * owner could register it, since the caller parks either way and the waiter reconcile registers it later.
     */
    void acquireAsync(
        String bucketKey,
        int sharedLimit,
        long coordinatorTaskId,
        boolean proceedsOnDenial,
        boolean wantsQueue,
        ActionListener<Releasable> listener
    ) {
        assert wantsQueue == false || proceedsOnDenial == false : "a caller that proceeds on denial never retains a request";
        final ThrottleOwnerSelector currentRing = ring.get();
        final DiscoveryNode owner = currentRing.ownerFor(bucketKey).orElse(null);
        if (owner == null) {
            // Empty ring: no owner to ask. The caller checks hasEligibleOwner first, so this only covers a ring that
            // emptied after that check.
            listener.onFailure(unavailableMarker());
            return;
        }

        final String permitId = permitId();

        // Local-owner short-circuit; the post-acquire fence re-reads the live ring.
        final DiscoveryNode localNode = clusterService.localNode();
        final AcquirePermitRequest request = new AcquirePermitRequest(
            bucketKey,
            sharedLimit,
            permitId,
            PERMIT_TTL_NANOS,
            localNode.getEphemeralId(),
            coordinatorTaskId,
            wantsQueue
        );
        if (owner.equals(localNode)) {
            if (tryAcquireBehindWaiters(request) == false) {
                // Registering this node fails only if ownership moved after the ring was read, which leaves no answer.
                if (wantsQueue && registerDeniedWaiter(bucketKey, localNode, sharedLimit) == false) {
                    listener.onFailure(unavailableMarker());
                } else {
                    listener.onFailure(deniedMarker());
                }
            } else if (fenceIfOwnershipLost(bucketKey, permitId)) {
                listener.onFailure(unavailableMarker());
            } else {
                listener.onResponse(releaseLocal(bucketKey, permitId));
            }
            return;
        }

        // Owner known to be disconnected (an in-memory lookup): report unavailable now rather than wait out the timer.
        if (transportService.nodeConnected(owner) == false) {
            listener.onFailure(unavailableMarker());
            return;
        }

        final ActionListener<Releasable> contextListener = ContextPreservingActionListener.wrapPreservingContext(
            listener,
            threadPool.getThreadContext()
        );
        final RemoteAcquire acquire = new RemoteAcquire(owner, bucketKey, permitId, proceedsOnDenial, wantsQueue, contextListener);
        try {
            acquire.timer = threadPool.schedule(acquire::onTimeout, acquireTimeout, ThreadPool.Names.GENERIC);
        } catch (OpenSearchRejectedExecutionException e) {
            // The scheduler is shutting down: nothing was sent, so there is nothing to release.
            contextListener.onFailure(unavailableMarker());
            return;
        }
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(ACQUIRE_REPLY_BACKSTOP).build();
        transportService.sendRequest(owner, ACQUIRE_ACTION_NAME, request, options, acquire);
    }

    /**
     * Shared-tier admission for a request that may wait in its group's queue, the twin of
     * {@link WorkloadGroupNodeThrottleService#park}. The request is retained as pending before the owner is asked, so a
     * grant the owner pushes before this acquire's reply finds it, and it takes {@code queue.size_per_bucket} room only once
     * a refusal makes it wait. Each outcome acts on that exact entry, so it is a no-op once a pushed grant, a node permit,
     * a release or a cancellation took it.
     * <ul>
     *   <li>A direct grant admits it.</li>
     *   <li>A denial, or an acquire the shared tier could not answer (owner not connected, acquire timeout, not_owner or a
     *       transport failure), makes it wait if its bucket has room under the live {@code sizePerBucket}, and then settles
     *       the bucket once (see {@link WorkloadGroupNodeThrottleService#settle}). A registered denial is woken by the
     *       owner's pushed grant, any other by the waiter reconcile (see {@link #reconcileRetainedWaiters}).</li>
     *   <li>A refusal that cannot wait gets {@code onBreach}. If the bucket had no room, the breach says the queue is full
     *       and a queue rejection is counted. A live {@code sizePerBucket} of 0 means the group stopped queueing, so the
     *       request gets the breach a request that read that config gets.</li>
     *   <li>A search-pool rejection of a direct grant's hand-off is passed to {@code listener}, a real 429.</li>
     * </ul>
     * If the group's ceiling on retained requests is reached, the request is not retained, but the owner is still asked, so
     * a full queue never rejects a request the non-queueing path would admit. A refusal then gets the queue-full breach. A
     * request is never admitted untracked because the shared tier could not answer. The caller excludes MONITOR and scroll
     * pages.
     */
    void acquireOrPark(
        String groupId,
        String bucketKey,
        int sharedLimit,
        WorkloadGroupTask task,
        IntSupplier sizePerBucket,
        ActionListener<Releasable> listener,
        ThrottleBreach onBreach
    ) {
        final QueuedRequest pending = queueService.tryRegisterPendingAcquire(groupId, bucketKey, task, listener);
        if (pending == null) {
            acquireWithFullGroupQueue(groupId, bucketKey, sharedLimit, task, listener, onBreach);
            return;
        }
        // MONITOR never takes this path, so every refusal, and the settle after it, runs inline on the network or timer
        // thread for a remote owner. Every admission that follows is dispatched on an executor by the queue service.
        acquireAsync(bucketKey, sharedLimit, task.getId(), false, true, ActionListener.wrap(permit -> {
            // If another path already took the request, return the unused permit.
            if (queueService.admitPendingAcquire(pending, permit) == false) {
                permit.close();
            }
        }, e -> {
            if (isDenial(e)) {
                parkPendingAcquire(groupId, bucketKey, pending, false, sizePerBucket, onBreach);
            } else if (e instanceof OpenSearchRejectedExecutionException) {
                // The search pool rejected the hand-off, which released the permit. That is a real 429, not a throttle breach.
                if (queueService.claimPendingAcquire(pending)) {
                    listener.onFailure(e);
                }
            } else {
                // The shared tier could not answer, and an unexpected failure is treated the same.
                if (isUnavailable(e) == false) {
                    logger.debug(() -> "Shared throttle for workload group [" + groupId + "] failed", e);
                }
                parkPendingAcquire(groupId, bucketKey, pending, true, sizePerBucket, onBreach);
            }
        }));
    }

    // Moves the pending request to WAITING and settles its bucket, or delivers the queue-full breach if the bucket's waiting
    // room filled while the acquire was in flight (see acquireOrPark). The bucket's other waiters, and the owner's
    // registration of this coordinator, stay as they are. A request that already left changes nothing.
    private void parkPendingAcquire(
        String groupId,
        String bucketKey,
        QueuedRequest pending,
        boolean sharedUnavailable,
        IntSupplier sizePerBucket,
        ThrottleBreach onBreach
    ) {
        final int liveSizePerBucket = sizePerBucket.getAsInt();
        if (liveSizePerBucket <= 0) {
            // The group stopped queueing while the acquire was in flight, which is not a queue rejection.
            if (queueService.claimPendingAcquire(pending)) {
                onBreach.deliver(sharedUnavailable, false);
            }
            return;
        }
        final WaitingTransition transition = queueService.transitionPendingAcquireToWaiting(pending, liveSizePerBucket);
        if (transition == WaitingTransition.WAITING) {
            settleBucket.accept(groupId, bucketKey);
        } else if (transition == WaitingTransition.BUCKET_FULL) {
            onBreach.deliver(sharedUnavailable, true);
        }
    }

    // acquireOrPark for a request its full group queue could not retain. A refusal counts a queue rejection.
    private void acquireWithFullGroupQueue(
        String groupId,
        String bucketKey,
        int sharedLimit,
        WorkloadGroupTask task,
        ActionListener<Releasable> listener,
        ThrottleBreach onBreach
    ) {
        acquireAsync(bucketKey, sharedLimit, task.getId(), false, ActionListener.wrap(permit -> {
            task.setThrottleCounted(true);
            listener.onResponse(permit);
        }, e -> {
            final boolean denied = isDenial(e);
            if (denied == false && e instanceof OpenSearchRejectedExecutionException) {
                // The search pool rejected the hand-off, which released the permit. That is a real 429, not a throttle breach.
                listener.onFailure(e);
                return;
            }
            if (denied == false && isUnavailable(e) == false) {
                logger.debug(() -> "Shared throttle for workload group [" + groupId + "] failed", e);
            }
            queueService.recordQueueRejection(groupId);
            onBreach.deliver(denied == false, true);
        }));
    }

    /** Delivers the throttle breach for a request that {@link #acquireOrPark} cannot let wait. */
    @FunctionalInterface
    interface ThrottleBreach {
        // sharedUnavailable says the shared tier could not answer rather than denied, and queueFull that the group queues
        // but had no room for the request.
        void deliver(boolean sharedUnavailable, boolean queueFull);
    }

    /**
     * One remote acquire. Its outcome is decided exactly once, by the first of the owner's reply, a transport failure or
     * the acquire timer; anything after that only cleans up (a late grant is released). Deciding drops the reference to
     * the caller's listener, so a handler still registered after the timer fired does not pin the answered request.
     */
    final class RemoteAcquire implements TransportResponseHandler<AcquirePermitResponse> {
        private final DiscoveryNode owner;
        private final String bucketKey;
        private final String permitId;
        private final boolean wantsQueue;
        private final boolean proceedsOnDenial;
        // The caller's listener until the outcome is decided, then null; claiming it is the decision.
        private final AtomicReference<ActionListener<Releasable>> listener;
        // Assigned before the request is sent, so every outcome sees it.
        private volatile Scheduler.ScheduledCancellable timer;

        RemoteAcquire(
            DiscoveryNode owner,
            String bucketKey,
            String permitId,
            boolean proceedsOnDenial,
            boolean wantsQueue,
            ActionListener<Releasable> listener
        ) {
            this.owner = owner;
            this.bucketKey = bucketKey;
            this.permitId = permitId;
            this.proceedsOnDenial = proceedsOnDenial;
            this.wantsQueue = wantsQueue;
            this.listener = new AtomicReference<>(listener);
        }

        // Returns the caller's listener, or null if already decided; cancels the timer.
        private ActionListener<Releasable> decide() {
            final ActionListener<Releasable> claimed = listener.getAndSet(null);
            if (claimed != null) {
                final Scheduler.ScheduledCancellable pending = timer;
                if (pending != null) {
                    pending.cancel();
                }
            }
            return claimed;
        }

        void onTimeout() {
            final ActionListener<Releasable> claimed = listener.getAndSet(null);
            if (claimed != null) {
                // Intentionally no release: it could overtake the in-flight acquire and strand a later grant. A late grant
                // is released by handleResponse once it arrives.
                // A queueing caller parks the request, and if the late reply was a denial that registered this coordinator,
                // the owner's next pushed grant can admit it.
                logger.debug(
                    "Shared throttle acquire to owner [{}] for bucket [{}] timed out; shared tier unavailable",
                    owner.getId(),
                    bucketKey
                );
                deliverRefusal(claimed, unavailableMarker());
            }
        }

        // Visible for tests: whether the outcome is still undecided.
        boolean holdsListener() {
            return listener.get() != null;
        }

        // Visible for tests.
        Scheduler.ScheduledCancellable timer() {
            return timer;
        }

        @Override
        public AcquirePermitResponse read(StreamInput in) throws IOException {
            return new AcquirePermitResponse(in);
        }

        @Override
        public void handleResponse(AcquirePermitResponse response) {
            final ActionListener<Releasable> claimed = decide();
            if (claimed == null) {
                // Already reported unavailable by the timer: give a late grant straight back (safe, it follows the grant).
                if (response.granted) {
                    sendRelease(owner, bucketKey, permitId);
                }
                return;
            }
            if (response.granted) {
                final Releasable permit = releaseRemote(owner, bucketKey, permitId);
                deliverOnSearch(() -> claimed.onResponse(permit), rejection -> {
                    if (proceedsOnDenial) {
                        claimed.onResponse(permit);
                    } else {
                        permit.close();
                        claimed.onFailure(rejection);
                    }
                });
                return;
            }
            if (response.notOwner) {
                // Our ring and the owner's disagree mid-rebalance, so there is no authoritative answer.
                deliverRefusal(claimed, unavailableMarker());
                return;
            }
            if (wantsQueue && response.registered == false) {
                // The owner could not register this node, so the waiter reconcile registers it later.
                logger.debug("Owner [{}] denied bucket [{}] without registering this node as a waiter", owner.getId(), bucketKey);
            }
            deliverRefusal(claimed, deniedMarker());
        }

        @Override
        public void handleException(TransportException exp) {
            // A RemoteTransportException means a reply came back (an error, or one we could not read, which the native
            // transport also wraps): the owner already processed the acquire, so a release now follows any grant and is a
            // no-op otherwise. Any other failure gives no such ordering, so nothing is sent; the purge or TTL reclaims it.
            // That holds when the request parks on this outcome too, since a waiting task is reported inactive (see checkTasks).
            if (exp instanceof RemoteTransportException) {
                sendRelease(owner, bucketKey, permitId);
            }
            final ActionListener<Releasable> claimed = decide();
            if (claimed != null) {
                logger.debug(
                    "Shared throttle acquire to owner [{}] for bucket [{}] failed; shared tier unavailable",
                    owner.getId(),
                    bucketKey
                );
                deliverRefusal(claimed, unavailableMarker());
            }
        }

        // Inline when the caller rejects or parks the request on it, otherwise on the search pool (inline if the pool rejects it).
        // Intentional: an inline 429 runs on the network or timer thread, so a caller that starts new work from it (_msearch's
        // next sub-search) may run that work's pre-fan-out there. Rare, and not worth a thread hop on every denial.
        private void deliverRefusal(ActionListener<Releasable> claimed, Exception marker) {
            if (proceedsOnDenial) {
                deliverOnSearch(() -> claimed.onFailure(marker), rejection -> claimed.onFailure(marker));
            } else {
                claimed.onFailure(marker);
            }
        }

        @Override
        public String executor() {
            return ThreadPool.Names.SAME;
        }
    }

    // Runs outcome on the search pool; onRejection runs inline on the calling thread if the pool rejects it.
    private void deliverOnSearch(Runnable outcome, Consumer<Exception> onRejection) {
        threadPool.executor(ThreadPool.Names.SEARCH).execute(new AbstractRunnable() {
            @Override
            protected void doRun() {
                outcome.run();
            }

            @Override
            public void onRejection(Exception e) {
                onRejection.accept(e);
            }

            @Override
            public void onFailure(Exception e) {
                logger.warn("Unexpected failure delivering shared throttle acquire outcome", e);
            }
        });
    }

    // Owner-side admission. Package-private for tests.
    //
    // Former-owner fence: a coordinator still on an old ring may keep routing here after the bucket moved, and granting
    // would count against a stale counter while the new owner counts from zero, so a non-owner refuses with not_owner.
    // The check is repeated after the acquire to narrow the race with a concurrent ring swap.
    // Accepted: a coordinator removed from the cluster but still able to reach this owner (asymmetric partition) can be
    // granted permits after its purge; those fall back to the TTL. Rare.
    // A joining node gets acquires for its buckets from coordinators that applied its join before it applied its own first
    // cluster state, and until then its ring is empty. The fence is skipped in that window: refusing would only fail those
    // requests closed, since the joiner's tracker is empty anyway, and any over-admission is the bounded rebalance effect.
    AcquirePermitResponse handleAcquire(AcquirePermitRequest request) {
        if (ringInitialized && isStillOwner(request.bucketKey) == false) {
            return AcquirePermitResponse.NOT_OWNER;
        }
        // Read before tryAcquireBehindWaiters, whose offer may send the coordinator a grant that then serves this acquire.
        final boolean grantInFlight = request.wantsQueue && registry.hasPendingGrant(request.bucketKey, request.coordinatorId);
        // Intentional: the owner trusts the coordinator's limit rather than re-resolving it, so while a shared_limit change
        // propagates, coordinators that have not applied it yet enforce the old value. Short and self-correcting.
        if (tryAcquireBehindWaiters(request) == false) {
            return request.wantsQueue ? registerRemoteWaiterOnDenial(request, grantInFlight) : AcquirePermitResponse.DENIED;
        }
        return ringInitialized && fenceIfOwnershipLost(request.bucketKey, request.permitId)
            ? AcquirePermitResponse.NOT_OWNER
            : AcquirePermitResponse.GRANTED;
    }

    // Admits a direct acquire only behind the bucket's waiters, the twin of WorkloadGroupNodeThrottleService#tryAcquire.
    // The free slots are first offered to the waiters, and since an offer skips a remote waiter with a pending grant, slots
    // can stay free meanwhile. The acquire takes one only if more are free than coordinators wait, which keeps one for each
    // waiter's next grant. Holding back every free slot would instead queue new requests for as long as a drained
    // coordinator stays registered, since the owner knows which coordinators wait but not how many requests each holds.
    // The held slots are a count, not one reserved per coordinator. An acquire that cannot queue is denied rather than
    // take one, and a denial behind waiters runs no expiry scan (see SWEEP_INTERVAL).
    // Accepted: the order across coordinators is round-robin, not arrival order. A new request can take a slot ahead of
    // the backlog while grants catch up, or ahead of a waiting request the owner does not know about until the next
    // reconcile registers its coordinator.
    private boolean tryAcquireBehindWaiters(AcquirePermitRequest request) {
        final String bucketKey = request.bucketKey;
        if (registry.hasWaiters(bucketKey)) {
            // Thread safety. The free slots and the waiters are read in separate steps before the acquire, so a racing offer
            // or registration can let a direct acquire take a held slot. The tracker's compute still caps the bucket at the
            // acquire's limit.
            final int freeSlots = request.sharedLimit - tracker.inFlight(bucketKey);
            if (freeSlots > 0) {
                offerSharedSlots(bucketKey, freeSlots);
            }
            final int waiters = registry.waiterCount(bucketKey);
            if (waiters > 0 && request.sharedLimit - tracker.inFlight(bucketKey) <= waiters) {
                return false;
            }
        }
        return tracker.tryAcquire(request);
    }

    // Registers the coordinator of a denied queueing acquire, so a freed slot is pushed to it as a grant. It is looked up
    // by ephemeral id in this node's applied membership, since sendGrant needs its address. A coordinator absent there (its
    // join or restart is not applied here yet) or not connected is not registered, and its reconcile retries. That
    // includes the short window before this service's listener refreshes coordinatorsByEphemeralId for a new state.
    // Losing ownership meanwhile is reported as not_owner. grantInFlight says whether the coordinator already had an
    // offered grant in flight when this acquire arrived.
    private AcquirePermitResponse registerRemoteWaiterOnDenial(AcquirePermitRequest request, boolean grantInFlight) {
        final DiscoveryNode coordinator = reachableCoordinator(request.bucketKey, request.coordinatorId);
        if (coordinator == null) {
            return AcquirePermitResponse.DENIED;
        }
        if (registerDeniedWaiter(request.bucketKey, coordinator, request.sharedLimit) == false) {
            return AcquirePermitResponse.NOT_OWNER;
        }
        if (grantInFlight) {
            pushGrantForDeniedAcquire(request, coordinator);
        }
        return AcquirePermitResponse.DENIED_AND_REGISTERED;
    }

    // Offers skip a coordinator whose grant is in flight, and its acquires are denied while free slots are held for the
    // waiters. So while every waiter still has its held slot, push it one more grant for this denied acquire, and its
    // queue drains as fast as its requests arrive. Each denied acquire adds at most one such grant, so a paused
    // coordinator cannot pile up reservations. The grant has no pending marker, so its outcome never changes membership.
    // It reserves under the acquire's limit, like the acquire itself.
    private void pushGrantForDeniedAcquire(AcquirePermitRequest request, DiscoveryNode coordinator) {
        final int freeSlots = request.sharedLimit - tracker.inFlight(request.bucketKey);
        if (freeSlots < 1 || freeSlots < registry.waiterCount(request.bucketKey)) {
            return;
        }
        final Grant grant = reserveGrant(request.bucketKey, request.sharedLimit, coordinator, null);
        if (grant != null) {
            sendGrant(grant);
        }
    }

    // Starts every grant the owner pushes. Reserves one slot of bucketKey for target under sharedLimit, which callers pass
    // positive, for the waiter an offer picked or, with offered null, for a denied acquire. Returns the grant, or null if
    // the bucket is full or this node lost it after the reservation, which the fence then releases. A failure clears the
    // offered waiter's pending marker, and a lost bucket also drops an offer's waiters, as the offer's entry check does.
    @Nullable
    private Grant reserveGrant(String bucketKey, int sharedLimit, DiscoveryNode target, @Nullable PickedWaiter offered) {
        assert isSharedTierActive(sharedLimit) : "a grant reserved without a shared tier";
        final PendingGrant marker = offered == null ? null : offered.marker();
        final Reservation reservation = tracker.reserve(bucketKey, sharedLimit, target.getEphemeralId(), PERMIT_TTL_NANOS);
        if (reservation == null) {
            registry.clearPendingGrant(marker);
            return null;
        }
        if (fenceIfOwnershipLost(bucketKey, reservation.permitId())) {
            registry.clearPendingGrant(marker);
            if (offered != null) {
                registry.removeBucket(bucketKey);
            }
            return null;
        }
        return new Grant(reservation, target, marker);
    }

    // The coordinator a registration names by ephemeral id, or null if it is absent from the applied membership or not connected.
    @Nullable
    private DiscoveryNode reachableCoordinator(String bucketKey, String coordinatorId) {
        final DiscoveryNode coordinator = coordinatorsByEphemeralId.get(coordinatorId);
        if (coordinator == null || transportService.nodeConnected(coordinator) == false) {
            logger.debug(
                "Not registering waiter [{}] for bucket [{}]: {}",
                coordinatorId,
                bucketKey,
                coordinator == null ? "absent from the applied cluster state" : "not connected"
            );
            return null;
        }
        return coordinator;
    }

    // Registers the coordinator of a denied queueing acquire, and returns false only if this node does not own the bucket.
    // As the bucket's first waiter it offers a slot, since a release between the denial and the registration offered its
    // slot to nobody. The grant may arrive before the denial, and then admits the still-pending request. The offer reserves
    // through the tracker against the live limit, so it never over-admits. With other waiters it offers nothing, since a
    // slot freed meanwhile was offered to them, and an offer here could only take a slot held for their next grants.
    private boolean registerDeniedWaiter(String bucketKey, DiscoveryNode coordinator, int sharedLimit) {
        final WaiterRegistration registration = registerWaiter(bucketKey, coordinator);
        if (registration == WaiterRegistration.FIRST && tracker.inFlight(bucketKey) < sharedLimit) {
            offerSharedSlots(bucketKey, 1);
        }
        return registration != WaiterRegistration.NOT_OWNER;
    }

    // Re-checks ownership after a successful tracker acquire; if the bucket moved in between, returns the permit and true.
    private boolean fenceIfOwnershipLost(String bucketKey, String permitId) {
        if (isStillOwner(bucketKey)) {
            return false;
        }
        tracker.release(bucketKey, permitId);
        return true;
    }

    private boolean isStillOwner(String bucketKey) {
        return isLocalOwner(ring.get(), bucketKey);
    }

    // DiscoveryNode equality is by ephemeral id, the identity the ring is rebuilt on.
    private boolean isLocalOwner(ThrottleOwnerSelector selector, String bucketKey) {
        final DiscoveryNode localNode = clusterService.localNode();
        return selector.ownerFor(bucketKey).filter(localNode::equals).isPresent();
    }

    /**
     * Checks permits whose TTL expired (found by the periodic sweep or by an acquire on a full bucket). Each check ends in
     * exactly one outcome:
     * <ul>
     *   <li>task still registered on its coordinator and not waiting in its queue: the permit is renewed for the full TTL.</li>
     *   <li>task finished (a lost release) or waiting in its coordinator's queue (a lost grant reply, see {@link #checkTasks}):
     *       the permit is removed and its slot freed.</li>
     *   <li>coordinator no longer in cluster membership: the permit is removed, as in the departed-coordinator purge.</li>
     *   <li>check could not complete (coordinator still a member but not connected, RPC failure or timeout, executor
     *       rejection, shutdown, or a full check queue): the permit is extended by {@link #FAILED_CHECK_TTL}.</li>
     * </ul>
     * The last outcome repeats for as long as its cause persists, but paced: an extended permit is checked again only when
     * a later scan finds it expired, so at most once per {@link #FAILED_CHECK_TTL}, batched per coordinator. Retries end
     * when a check succeeds or the coordinator leaves the cluster; until then the permit stays counted (extra 429s rather
     * than over-admission).
     * A check that removes a permit offers the freed slot to the bucket's waiters.
     */
    private void checkExpiredPermits(List<ExpiredPermit> expired) {
        if (stopped) {
            retryChecks(expired);
            return;
        }
        for (ExpiredPermit permit : expired) {
            if (expiredChecks.offer(permit) == false) {
                tracker.renewForRetry(permit, FAILED_CHECK_TTL.nanos());
            }
        }
        scheduleChecks();
    }

    private void scheduleChecks() {
        if (checksScheduled.compareAndSet(false, true) == false) {
            return;
        }
        // Intentional: a drain triggered by admission inherits that request's ThreadContext (GENERIC preserves it), as
        // ACQUIRE/RELEASE do; CHECK_TASKS only reads the coordinator's task manager.
        // A GRANT the drain triggers resumes its request in the context the queue captured for that request.
        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(new AbstractRunnable() {
                @Override
                protected void doRun() {
                    try {
                        drainChecks();
                    } finally {
                        finishChecks();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    retryQueuedChecks();
                    finishChecks();
                    logger.debug("Shared throttle task checks could not be scheduled", e);
                }
            });
        } catch (Exception e) {
            retryQueuedChecks();
            finishChecks();
            logger.debug("Shared throttle task checks could not be scheduled", e);
        }
    }

    private void finishChecks() {
        checksScheduled.set(false);
        if (expiredChecks.isEmpty() == false) {
            scheduleChecks();
        }
    }

    private void retryQueuedChecks() {
        ExpiredPermit expired;
        while ((expired = expiredChecks.poll()) != null) {
            tracker.renewForRetry(expired, FAILED_CHECK_TTL.nanos());
        }
    }

    private void drainChecks() {
        if (stopped) {
            retryQueuedChecks();
            return;
        }
        final Map<String, List<ExpiredPermit>> byCoordinator = new HashMap<>();
        ExpiredPermit expired;
        while ((expired = expiredChecks.poll()) != null) {
            byCoordinator.computeIfAbsent(expired.coordinatorId(), ignored -> new ArrayList<>()).add(expired);
        }
        for (Entry<String, List<ExpiredPermit>> entry : byCoordinator.entrySet()) {
            final DiscoveryNode coordinator = coordinatorsByEphemeralId.get(entry.getKey());
            if (coordinator == null) {
                // The coordinator incarnation is absent from the applied membership, matching removal cleanup.
                entry.getValue().forEach(permit -> completeCheck(permit, false));
                continue;
            }
            final List<ExpiredPermit> permits = entry.getValue();
            for (int offset = 0; offset < permits.size(); offset += MAX_TASKS_PER_CHECK) {
                checkCoordinator(coordinator, List.copyOf(permits.subList(offset, Math.min(offset + MAX_TASKS_PER_CHECK, permits.size()))));
            }
        }
    }

    private void checkCoordinator(DiscoveryNode coordinator, List<ExpiredPermit> expired) {
        final long[] taskIds = new long[expired.size()];
        for (int i = 0; i < taskIds.length; i++) {
            taskIds[i] = expired.get(i).coordinatorTaskId();
        }
        final TaskCheckRequest request = new TaskCheckRequest(coordinator.getEphemeralId(), taskIds);
        try {
            if (coordinator.equals(clusterService.localNode())) {
                completeChecks(expired, checkTasks(request));
            } else if (transportService.nodeConnected(coordinator) == false) {
                retryChecks(expired);
            } else {
                transportService.sendRequest(
                    coordinator,
                    CHECK_TASKS_ACTION_NAME,
                    request,
                    TransportRequestOptions.builder().withTimeout(CHECK_TIMEOUT).build(),
                    new TransportResponseHandler<TaskCheckResponse>() {
                        @Override
                        public TaskCheckResponse read(StreamInput in) throws IOException {
                            return new TaskCheckResponse(in);
                        }

                        @Override
                        public void handleResponse(TaskCheckResponse response) {
                            completeChecks(expired, response);
                        }

                        @Override
                        public void handleException(TransportException e) {
                            retryChecks(expired);
                            logger.debug(() -> "Shared throttle task check to coordinator [" + coordinator.getId() + "] failed", e);
                        }

                        @Override
                        public String executor() {
                            return ThreadPool.Names.SAME;
                        }
                    }
                );
            }
        } catch (Exception e) {
            retryChecks(expired);
            logger.debug(() -> "Shared throttle task check to coordinator [" + coordinator.getId() + "] failed", e);
        }
    }

    TaskCheckResponse checkTasks(TaskCheckRequest request) {
        if (clusterService.localNode().getEphemeralId().equals(request.coordinatorId) == false) {
            throw new IllegalStateException("Shared throttle task check addressed to a different coordinator incarnation");
        }
        final boolean[] active = new boolean[request.taskIds.length];
        for (int i = 0; i < request.taskIds.length; i++) {
            final long taskId = request.taskIds[i];
            // Cancellation is not completion: a cancelled task stays counted while still registered.
            // A waiting task holds no shared permit, so a permit recorded for it is a grant whose reply was lost before
            // the request parked. Renewing it could make the request wait for a slot only it holds, so report it inactive.
            active[i] = taskManager.getTask(taskId) != null && queueService.isWaiting(taskId) == false;
        }
        return new TaskCheckResponse(active);
    }

    private void completeChecks(List<ExpiredPermit> expired, TaskCheckResponse response) {
        if (response.active.length != expired.size()) {
            retryChecks(expired);
            return;
        }
        for (int i = 0; i < response.active.length; i++) {
            completeCheck(expired.get(i), response.active[i]);
        }
    }

    // A permit freed by a task check has no release RPC behind it, so offer its slot here.
    private void completeCheck(ExpiredPermit expired, boolean active) {
        if (tracker.completeCheck(expired, active)) {
            offerSharedSlots(expired.bucketKey, 1);
        }
    }

    // The "check could not complete" outcome described on checkExpiredPermits.
    private void retryChecks(List<ExpiredPermit> expired) {
        for (ExpiredPermit permit : expired) {
            tracker.renewForRetry(permit, FAILED_CHECK_TTL.nanos());
        }
    }

    // A freed slot goes to the bucket's waiters, as in handleRelease.
    // releaseOnce: a double close (e.g. from both a completion and a failure path) releases only once.
    private Releasable releaseLocal(String bucketKey, String permitId) {
        return Releasables.releaseOnce(() -> {
            if (tracker.release(bucketKey, permitId)) {
                offerSharedSlots(bucketKey, 1);
            }
        });
    }

    // Closing does not wait for the owner to apply the release. SearchExecutionGate#execute closes the permit before
    // notifying, so a follow-up acquire (an _msearch's next sub-search) can reach the owner first and see the bucket full,
    // a rare false 429 under saturation. Accepted.
    private Releasable releaseRemote(DiscoveryNode owner, String bucketKey, String permitId) {
        return Releasables.releaseOnce(() -> sendRelease(owner, bucketKey, permitId));
    }

    // Fire-and-forget RELEASE to the bucket owner. A lost release is reclaimed by the expired permit's task check, so
    // failures are only logged at debug.
    private void sendRelease(DiscoveryNode owner, String bucketKey, String permitId) {
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(RELEASE_TIMEOUT).build();
        transportService.sendRequest(
            owner,
            RELEASE_ACTION_NAME,
            new ReleasePermitRequest(bucketKey, permitId),
            options,
            new TransportResponseHandler<ReleasePermitResponse>() {
                @Override
                public ReleasePermitResponse read(StreamInput in) throws IOException {
                    return new ReleasePermitResponse(in);
                }

                @Override
                public void handleResponse(ReleasePermitResponse response) {}

                @Override
                public void handleException(TransportException exp) {
                    // Accepted: not retried. If the connection to the owner briefly drops while both nodes stay in the
                    // cluster, the permit stays counted until a task check, which can cause temporary false 429s for the bucket.
                    logger.debug(
                        "Shared throttle release to owner [{}] for bucket [{}] failed; expiry check will reclaim",
                        owner.getId(),
                        bucketKey
                    );
                }

                @Override
                public String executor() {
                    return ThreadPool.Names.SAME;
                }
            }
        );
    }

    private static String permitId() {
        return UUIDs.base64UUID();
    }

    /**
     * Wires this coordinator's request queues and the node tier's settle step for one bucket, given its group id and bucket
     * key (see {@link WorkloadGroupNodeThrottleService#settle}). Called once during node construction, before the transport
     * service starts or a cluster state is applied, so no handler, listener or scheduled task of this service runs before it.
     */
    void setQueueService(WorkloadGroupQueueService queueService, BiConsumer<String, String> settleBucket) {
        this.queueService = Objects.requireNonNull(queueService);
        this.settleBucket = Objects.requireNonNull(settleBucket);
    }

    /**
     * The waiter reconcile, run every {@link #WAITER_RECONCILE_INTERVAL}. Re-registers this coordinator for every bucket
     * where it holds waiting requests (see {@link #reconcileRetainedWaiters}), at most one REGISTER_WAITER per bucket and so
     * at most {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} per group, with a high-cardinality {@code by=username}
     * or {@code by=role} group the worst case. A bucket with only pending requests is left out, since their acquires are
     * still in flight. On a full bucket the owner's offer stops at the first failed reservation. Package-private for tests.
     */
    void reconcileWaitingBuckets() {
        for (String bucketKey : queueService.bucketKeysWithWaiting()) {
            try {
                reconcileRetainedWaiters(bucketKey);
            } catch (Exception e) {
                logger.debug("Failed to reconcile shared-throttle waiters for bucket [" + bucketKey + "]", e);
            }
        }
    }

    /**
     * Re-registers this coordinator for one bucket's waiting requests with the bucket's current owner. Owner-push is the
     * only shared-tier wake-up for a waiting request, and the owner may not have this coordinator registered, after a
     * failed GRANT, an owner change, or a park on an unregistered denial or an unanswered acquire. Re-registering is
     * idempotent and makes the owner offer any free capacity, so a lost wake-up costs about one
     * {@link #WAITER_RECONCILE_INTERVAL}. A local grant that finds the queue empty deregisters this coordinator, then
     * registers it again if it still retains a request for the bucket, so a slot freed on another thread in between is
     * not offered to it. That slot can stay free until an acquire or a registration in the bucket offers it, and the next
     * reconcile pass still recovers it. A bucket without a {@code shared_limit} or an eligible owner is skipped, and the
     * node tier admits or releases its requests (see {@link WorkloadGroupNodeThrottleService#canWaitIn}).
     * <p>
     * Accepted: a coordinator that cannot reach a bucket's owner while both stay in the cluster keeps that bucket's parked
     * requests, and parks new ones up to the queue limits, until a registration goes through or the requests are cancelled
     * (on client disconnect or at {@code cancel_after_time_interval}). Every pass retries, so they resume once the link
     * is back.
     */
    void reconcileRetainedWaiters(String bucketKey) {
        if (currentSharedLimit(bucketKey) < 1) {
            return;
        }
        final DiscoveryNode owner = ring.get().ownerFor(bucketKey).orElse(null);
        if (owner == null) {
            return;
        }
        registerWaiterWithOwner(bucketKey, owner);
    }

    /**
     * Registers this coordinator, asynchronously and idempotently, as a waiter for {@code bucketKey} with {@code owner},
     * which then offers any free capacity. Called after an owner change and by {@link #reconcileRetainedWaiters}. Any
     * other outcome is only logged and rejects nothing, whether a refusal (an owner that has not applied its first cluster
     * state, the ring change, or the group's shared tier yet, or cannot resolve or reach this node yet), a failure, a
     * timeout, or an owner not connected. The requests stay queued and the next pass registers again, with deliberately
     * no retry timer.
     */
    void registerWaiterWithOwner(String bucketKey, DiscoveryNode owner) {
        if (isCurrentOwner(bucketKey, owner) == false) {
            return; // superseded by a newer ring
        }
        final DiscoveryNode self = clusterService.localNode();
        final RegisterWaiterRequest request = new RegisterWaiterRequest(bucketKey, self.getEphemeralId());
        if (owner.equals(self)) {
            if (handleRegisterWaiter(request).registered == false) {
                logger.debug("This node did not register itself as a waiter for bucket [{}] it owns", bucketKey);
            }
            return;
        }
        if (owner.getVersion().before(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION)) {
            // Such an owner has no REGISTER_WAITER handler, and while it is in the ring no request waits for shared_limit
            // (see ownersSupportQueueing). The node tier's sweep then admits, untracked, a request only shared_limit could admit.
            logger.debug("Cannot register waiter for bucket [{}]: owner [{}] predates request queueing", bucketKey, owner.getId());
            return;
        }
        if (transportService.nodeConnected(owner) == false) {
            logger.debug("Cannot register waiter for bucket [{}]: owner [{}] is not connected", bucketKey, owner.getId());
            return;
        }
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(GRANT_TIMEOUT).build();
        transportService.sendRequest(
            owner,
            REGISTER_WAITER_ACTION_NAME,
            request,
            options,
            new TransportResponseHandler<RegisterWaiterResponse>() {
                @Override
                public RegisterWaiterResponse read(StreamInput in) throws IOException {
                    return new RegisterWaiterResponse(in);
                }

                @Override
                public void handleResponse(RegisterWaiterResponse response) {
                    if (response.registered == false) {
                        logger.debug("Owner [{}] did not register this node as a waiter for bucket [{}]", owner.getId(), bucketKey);
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    logger.debug("Waiter registration with owner [" + owner.getId() + "] for bucket [" + bucketKey + "] failed", exp);
                }

                @Override
                public String executor() {
                    return ThreadPool.Names.SAME;
                }
            }
        );
    }

    private boolean isCurrentOwner(String bucketKey, DiscoveryNode owner) {
        return Objects.equals(ring.get().ownerFor(bucketKey).orElse(null), owner);
    }

    // Owner side. Registers a coordinator as a waiter and offers any free capacity, since no later release may come to
    // wake its requests. Package-private for tests.
    RegisterWaiterResponse handleRegisterWaiter(RegisterWaiterRequest request) {
        if (isStillOwner(request.bucketKey) == false) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        final int sharedLimit = currentSharedLimit(request.bucketKey);
        if (isSharedTierActive(sharedLimit) == false) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        // This node registers itself without a lookup, and any other coordinator is looked up as on a denial.
        final DiscoveryNode self = clusterService.localNode();
        final DiscoveryNode coordinator = self.getEphemeralId().equals(request.coordinatorId)
            ? self
            : reachableCoordinator(request.bucketKey, request.coordinatorId);
        if (coordinator == null) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        if (registerWaiter(request.bucketKey, coordinator) == WaiterRegistration.NOT_OWNER) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        // Offer up to the live limit. The tracker stops at the capacity actually free, retained old records included.
        offerSharedSlots(request.bucketKey, sharedLimit);
        return isStillOwner(request.bucketKey) ? RegisterWaiterResponse.REGISTERED : RegisterWaiterResponse.NOT_REGISTERED;
    }

    // Owner side. Records that a coordinator waits on a bucket this node owns (see SharedWaiterRegistry#addWaiter).
    private WaiterRegistration registerWaiter(String bucketKey, DiscoveryNode coordinator) {
        if (isStillOwner(bucketKey) == false) {
            return WaiterRegistration.NOT_OWNER;
        }
        final boolean first = registry.addWaiter(bucketKey, coordinator);
        // Ownership may have moved after the pre-check, and a prune that already ran would miss this insertion.
        if (isStillOwner(bucketKey) == false) {
            registry.removeWaiter(bucketKey, coordinator);
            return WaiterRegistration.NOT_OWNER;
        }
        return first ? WaiterRegistration.FIRST : WaiterRegistration.ADDED;
    }

    private enum WaiterRegistration {
        NOT_OWNER,
        // The bucket had no waiter, so a slot freed just before may have been offered to nobody (see registerDeniedWaiter).
        FIRST,
        ADDED
    }

    // OWNER-SIDE release of a permit this node granted. A release of a permit it does not hold is a no-op. Package-private
    // for tests.
    // Only a release that removed a recorded permit offers its slot, so a speculative or repeated release never produces
    // a phantom grant.
    void handleRelease(ReleasePermitRequest request) {
        if (tracker.release(request.bucketKey, request.permitId)) {
            offerSharedSlots(request.bucketKey, 1);
        }
    }

    // The bucket's shared_limit in the applied cluster state, or UNSET_LIMIT if its group is gone or has no valid one. An
    // offer reads it live for each reservation, since a release or registration carries no limit. A grant pushed for a
    // denied acquire reserves under that acquire's limit instead, like the acquire itself (see handleAcquire).
    private int currentSharedLimit(String bucketKey) {
        final WorkloadGroup workloadGroup = clusterService.state()
            .metadata()
            .workloadGroups()
            .get(WorkloadGroupService.groupIdOf(bucketKey));
        return workloadGroup == null
            ? WorkloadGroupThrottleSettings.UNSET_LIMIT
            : sharedLimitOrUnset(workloadGroup.getMutableWorkloadGroupFragment().getThrottling());
    }

    /**
     * Offers up to {@code slotsToOffer} freed shared slots to the coordinators registered with this owner, one reserved
     * permit per grant. Each event offers what it freed.
     * <ul>
     *   <li>A release, a task check that freed a permit, a grant reply that admitted, and a denial that registers the
     *       bucket's first waiter offer one.</li>
     *   <li>A coordinator purge offers what it freed, and a {@code shared_limit} increase the added slots.</li>
     *   <li>A direct acquire behind waiters offers the slots free under its limit.</li>
     *   <li>A REGISTER_WAITER offers up to the live limit, since no later release may come.</li>
     * </ul>
     * So normal completion stays O(one grant). The owner knows which coordinators wait but not how many requests each
     * holds, so a bulk offer can send excess grants to a shallow queue, whose replies return them. The batch is capped by
     * the most the registered coordinators could retain, so an extreme limit cannot cause an unbounded burst. A grant
     * pushed for a denied acquire reserves its slot outside this method.
     * <p>
     * Thread safety. It runs concurrently on transport threads (the acquire, release and registration handlers, and GRANT
     * and task-check replies), on GENERIC (cluster-change offers and expiry checks), on the local acquire path, and on the
     * thread that closes a local permit. It holds no lock across passes, and each registry and tracker step takes only its
     * own per-bucket lock (see {@link SharedWaiterRegistry}). Each reservation is one tracker compute against the live
     * limit, so an offer never reserves past it. Picking a remote waiter installs its pending marker, so while this node
     * keeps the bucket, offers have at most one GRANT in flight to each coordinator incarnation. Picking, reserving and
     * rotating are separate steps, so two offers can both pick the local waiter, and an acquire that races a reservation
     * can take the slot, which ends the offer without rotating. A GRANT to a coordinator that disconnected after the
     * connection check fails inline, so its reclaim offers the slot again on this thread. The reclaim or the nested offer's
     * connection check drops that waiter, so the nesting stays bounded.
     */
    private void offerSharedSlots(String bucketKey, int slotsToOffer) {
        // Lock-free skip with no registered waiter, always the case for a group without a queue. A first waiter's
        // registration offers again, so a slot freed before it registers is still offered.
        if (registry.hasWaiters(bucketKey) == false) {
            return;
        }
        if (isStillOwner(bucketKey) == false) {
            // A former owner must never turn a retained permit record into a new reservation. This also prunes a waiter
            // that a registration racing the ownership loss inserted.
            registry.removeBucket(bucketKey);
            return;
        }
        if (slotsToOffer <= 0) {
            return;
        }

        final int initialWaiterCount = registry.waiterCount(bucketKey);
        if (initialWaiterCount == 0) {
            return;
        }
        // Each coordinator retains at most MAX_GROUP_QUEUE_DEPTH requests of the group, which bounds this bucket's demand.
        final long maximumRepresentedDemand = (long) initialWaiterCount * WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH;
        final int offerBudget = (int) Math.min(slotsToOffer, maximumRepresentedDemand);
        // Caps the passes, so registrations that keep arriving cannot keep the loop running (see OFFER_EXTRA_PASSES).
        final long maxAttempts = offerBudget + (long) initialWaiterCount * OFFER_PASSES_PER_INITIAL_WAITER + OFFER_EXTRA_PASSES;
        int offered = 0;
        for (long attempt = 0; attempt < maxAttempts && offered < offerBudget; attempt++) {
            final PickedWaiter picked = registry.pickEligibleWaiter(bucketKey);
            if (picked == null) {
                return; // no waiters, or every remote waiter already has an unacknowledged grant
            }
            // Re-read per reservation, so a concurrent limit decrease stops a bulk offer.
            final int sharedLimit = currentSharedLimit(bucketKey);
            if (isSharedTierActive(sharedLimit) == false) {
                registry.clearPendingGrant(picked.marker());
                // No grant can follow without a shared tier, so drop the bucket's waiters, re-checked under the map lock as
                // in scheduleWaiterRemovalForLostSharedTiers. This also drops a coordinator that registered after that
                // cleanup. A coordinator dropped because this owner applied a new tier late registers again on its reconcile.
                registry.removeBucketIf(bucketKey, key -> isSharedTierActive(currentSharedLimit(key)) == false);
                return;
            }
            // Reserve the slot for the waiter, so a concurrent acquire cannot take it and the waiter's purge covers it. If a
            // racing acquire filled the bucket, stop. The waiter was not rotated, so the next freed slot still goes to it. A
            // bucket this node lost meanwhile stops the offer too.
            final Grant grant = reserveGrant(bucketKey, sharedLimit, picked.coordinator(), picked);
            if (grant == null) {
                return;
            }
            // The turn is used only once a slot is reserved, so rotate the waiter to the tail now. Accepted: two concurrent
            // offers can both pick a local head waiter, and the second grant then admits its next request or finds none.
            registry.rotateToTail(bucketKey, grant.target());
            if (grant.marker() == null) {
                final LocalGrantResult result = consumeGrantLocal(grant);
                if (result == LocalGrantResult.STOP) {
                    return;
                }
                if (result == LocalGrantResult.ADMITTED) {
                    offered++;
                }
                // NO_DEMAND removed this waiter and released the reservation, then registered the waiter again if a request
                // parked meanwhile, so the next pass retries the same event slot. During the brief removal, a slot freed by
                // a release on another thread waits for the next acquire or registration in the bucket.
            } else if (transportService.nodeConnected(grant.target()) == false) {
                // Drop a disconnected waiter and return its slot here, in the bounded loop, rather than through sendGrant.
                registry.removeWaiter(bucketKey, grant.target());
                registry.clearPendingGrant(grant.marker());
                tracker.release(grant.reservation());
            } else {
                // The pending marker the pick installed makes other offers skip this waiter until the reply.
                if (sendGrant(grant)) {
                    offered++;
                }
            }
        }
    }

    private enum LocalGrantResult {
        ADMITTED,
        NO_DEMAND,
        STOP
    }

    // Owner side. Consumes a grant for a local waiter without a network hop, and assigns the reservation to the admitted
    // task as a GRANT's reply does. ADMITTED spends one event slot, NO_DEMAND releases the reservation so the slot is
    // retried, and STOP ends the offer. The admitted permit's close() offers again only when its request completes, and an
    // unused reservation is released directly rather than closed, so the caller's loop never recurses.
    private LocalGrantResult consumeGrantLocal(Grant grant) {
        final Reservation reservation = grant.reservation();
        final String bucketKey = reservation.bucketKey();
        final OptionalLong admitted;
        try {
            admitted = queueService.admitWithPermit(bucketKey, releaseLocal(bucketKey, reservation.permitId()));
        } catch (Exception e) {
            // Nothing after the queue's poll throws, since its hand-off to GENERIC queues even at shutdown. So a failure
            // here took no request. Return the slot and stop the offer rather than retry. The waiter stays registered.
            logger.debug("Queue grant admit failed for bucket [" + bucketKey + "]", e);
            tracker.release(reservation);
            return LocalGrantResult.STOP;
        }
        if (admitted.isEmpty()) {
            // This coordinator retains nothing for the bucket. Deregister it before freeing the slot, as reclaimUnusedGrant
            // does, so a concurrent offer cannot pick it for that slot.
            registry.removeWaiter(bucketKey, grant.target());
            tracker.release(reservation);
            // A request retained after the poll can be denied while this coordinator is still registered or the slot
            // still reserved, and then its registration offers nothing. So register again for it, and the caller's next
            // pass offers the freed slot.
            if (queueService.hasRetained(WorkloadGroupService.groupIdOf(bucketKey), bucketKey)) {
                registerWaiter(bucketKey, grant.target());
            }
            return LocalGrantResult.NO_DEMAND;
        }
        // A search that already finished released the reservation, and assigning it never re-creates it.
        tracker.assignTask(reservation, admitted.getAsLong());
        return LocalGrantResult.ADMITTED;
    }

    // Visible for tests.
    int waiterCount(String bucketKey) {
        return registry.waiterCount(bucketKey);
    }

    // Ends a remote hand-off whose grant admitted nothing this owner learned of. Unless it registered again meanwhile, the
    // coordinator is deregistered atomically with clearing its marker, before the reservation is released, so it cannot be
    // offered the slot that frees. The release is by exact permit id even if an ownership change cleared the marker, so an
    // old reservation is not carried until TTL if this node regains the bucket. A grant without a marker leaves membership
    // alone.
    private void reclaimUnusedGrant(Grant grant) {
        registry.resolveUnusedGrant(grant.marker());
        if (tracker.release(grant.reservation())) {
            offerSharedSlots(grant.reservation().bucketKey(), 1);
        }
    }

    // Owner side. Pushes one reserved permit to a waiting coordinator, whose reply names the task it admitted, which the
    // reservation is assigned to, or none, which returns the reservation. An offer's pending marker stays until a transport
    // callback or ownership cleanup removes it, and a grant for a denied acquire has none. Returns whether it was sent.
    private boolean sendGrant(Grant grant) {
        final Reservation reservation = grant.reservation();
        final String bucketKey = reservation.bucketKey();
        // Ownership moved after the reservation, so reclaim it. The coordinator re-registers with the new owner.
        if (isStillOwner(bucketKey) == false) {
            tracker.release(reservation);
            registry.clearPendingGrant(grant.marker());
            registry.removeBucket(bucketKey);
            return false;
        }
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(GRANT_TIMEOUT).build();
        transportService.sendRequest(
            grant.target(),
            GRANT_ACTION_NAME,
            new GrantPermitRequest(bucketKey, reservation.permitId()),
            options,
            new TransportResponseHandler<GrantPermitResponse>() {
                @Override
                public GrantPermitResponse read(StreamInput in) throws IOException {
                    return new GrantPermitResponse(in);
                }

                @Override
                public void handleResponse(GrantPermitResponse response) {
                    if (response.admittedTaskId.isEmpty()) {
                        reclaimUnusedGrant(grant);
                        return;
                    }
                    // Assign before clearing the marker, even if an ownership change cleared it, since the record counts a
                    // running search. A release that overtook this reply already removed the record, and assigning never
                    // re-creates it. A check pending on the unassigned record is fenced by the record's identity.
                    tracker.assignTask(reservation, response.admittedTaskId.getAsLong());
                    if (registry.clearPendingGrant(grant.marker())) {
                        // A bulk offer may have stopped at this pending waiter, so continue one slot at a time.
                        offerSharedSlots(bucketKey, 1);
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    // No retry, since delivery is ambiguous. Accepted: if the coordinator did admit a request (its reply was
                    // lost or late), the reservation is reclaimed anyway, so that search runs uncounted, at most one beyond
                    // shared_limit per lost reply. Rare, since the coordinator replies right after one in-memory poll.
                    logger.debug(
                        "Shared throttle grant to [{}] for bucket [{}] failed; resolving waiter and reclaiming",
                        grant.target().getId(),
                        bucketKey
                    );
                    reclaimUnusedGrant(grant);
                }

                @Override
                public String executor() {
                    return ThreadPool.Names.SAME;
                }
            }
        );
        return true;
    }

    // Coordinator side. Admits the bucket's oldest retained request with the pushed permit and answers with its task id,
    // or with none if there was nothing to admit or the admit failed. The reply goes to the owner that issued the grant,
    // even if this node's ring has moved the bucket since. Runs on the transport thread, where the queue only polls its
    // head under a short lock and completes the listener on an executor. Package-private for tests.
    GrantPermitResponse handleGrant(GrantPermitRequest request) {
        final DiscoveryNode owner = ring.get().ownerFor(request.bucketKey).orElse(null);
        final OptionalLong admitted;
        try {
            admitted = queueService.admitWithPermit(request.bucketKey, reservedPermit(owner, request.bucketKey, request.permitId));
        } catch (Exception e) {
            logger.warn("Queue grant admit failed for bucket [" + request.bucketKey + "]", e);
            return GrantPermitResponse.NOT_ADMITTED;
        }
        return new GrantPermitResponse(admitted);
    }

    // Releases a consumed grant's permit to the owner this node's ring named when the grant arrived. A grant that admitted
    // nothing is returned by its reply instead.
    // Accepted: the grant does not name its issuer, so if this ring had already moved the bucket, the release is a no-op.
    // Once the issuing owner applies the move it no longer admits for the bucket, so only its periodic sweep finds the
    // expired record, and the expiry check frees the slot up to PERMIT_TTL plus SWEEP_INTERVAL after the admitted search
    // ends. Until then it counts the slot, which only affects requests still routed to it, during the membership apply
    // window or if the bucket returns to it.
    private Releasable reservedPermit(DiscoveryNode owner, String bucketKey, String permitId) {
        if (owner == null) {
            return () -> {}; // ring empty, so the assigned reservation's expiry check reclaims it once its search ends
        }
        if (owner.equals(clusterService.localNode())) {
            return releaseLocal(bucketKey, permitId);
        }
        return releaseRemote(owner, bucketKey, permitId);
    }

    // The number of remote coordinator incarnations with an unacknowledged GRANT sent by an offer. Visible for tests.
    int pendingGrantCount(String bucketKey) {
        return registry.pendingGrantCount(bucketKey);
    }

    // One owner-push grant, the slot reserved for it, the coordinator it goes to, and the pending marker an offer installed
    // for a remote waiter. The marker is null for the local waiter, whose grant consumeGrantLocal settles at once, and for a
    // grant pushed for a denied acquire, whose outcome never changes membership.
    private record Grant(Reservation reservation, DiscoveryNode target, @Nullable PendingGrant marker) {
    }

    // Message-less markers, since WorkloadGroupService composes the user-facing 429. A denial means the bucket is at
    // its shared limit, or its free slots are held for its waiters. Package-private for tests.
    static OpenSearchRejectedExecutionException deniedMarker() {
        return new DeniedMarkerException();
    }

    /** Whether {@code e} is this service's shared-limit denial, as opposed to e.g. a search-pool rejection. */
    static boolean isDenial(Exception e) {
        return e instanceof DeniedMarkerException;
    }

    // Unavailable means no answer could be obtained from the bucket's owner. Package-private for tests.
    static RuntimeException unavailableMarker() {
        return new UnavailableMarkerException();
    }

    /** Whether {@code e} means the shared tier could not answer (empty ring, owner unreachable, timeout, not_owner). */
    static boolean isUnavailable(Exception e) {
        return e instanceof UnavailableMarkerException;
    }

    private static final class UnavailableMarkerException extends RuntimeException {
        @Override
        public Throwable fillInStackTrace() {
            return this;
        }
    }

    private static final class DeniedMarkerException extends OpenSearchRejectedExecutionException {
        @Override
        public Throwable fillInStackTrace() {
            return this;
        }
    }

    /**
     * Raw number of permit records this node holds for {@code bucketKey}, not filtered by expiry or ownership. Public
     * only for cross-package tests ({@code WlmClusterThrottlingIT}).
     */
    public int ownedInFlight(String bucketKey) {
        return tracker.inFlight(bucketKey);
    }

    // Visible for tests.
    BlockingQueue<ExpiredPermit> queuedChecks() {
        return expiredChecks;
    }

    // Visible for tests.
    SharedThrottleTracker tracker() {
        return tracker;
    }

    ThrottleOwnerSelector ring() {
        return ring.get();
    }

    /**
     * Every shared-throttle RPC body, request and response, is a name-keyed map rather than positional fields, so peers on
     * different versions, or built from different commits of the same release (e.g. a blue/green deployment, which a
     * {@code Version} gate cannot tell apart), stay interoperable without version gates: unknown keys are ignored.
     * <p>
     * Reading rules: fields that shipped with the first release (3.10) are read strictly ({@code require*}), so a
     * malformed message fails while decoding rather than being guessed. A field added later must be read with a default
     * that keeps the older behavior, or strictly behind a stream-version gate (the stream version is the negotiated
     * minimum, so an older peer never takes the strict branch). Use only types {@code readGenericValue} knows (String,
     * Integer, Long, Boolean, List, Map).
     */
    private static Map<String, Object> readBody(StreamInput in) throws IOException {
        return in.readMap(StreamInput::readString, StreamInput::readGenericValue);
    }

    // Baseline fields: strict.

    private static String requireString(Map<String, Object> body, String key) {
        final Object value = body.get(key);
        if (value instanceof String s) {
            return s;
        }
        throw new IllegalStateException("wlm shared-throttle: key [" + key + "] missing or not a String [" + value + "]");
    }

    private static Number requireNumber(Map<String, Object> body, String key) {
        final Object value = body.get(key);
        if (value instanceof Number n) {
            return n;
        }
        throw new IllegalStateException("wlm shared-throttle: key [" + key + "] missing or not a Number [" + value + "]");
    }

    private static boolean requireBoolean(Map<String, Object> body, String key) {
        final Object value = body.get(key);
        if (value instanceof Boolean b) {
            return b;
        }
        throw new IllegalStateException("wlm shared-throttle: key [" + key + "] missing or not a Boolean [" + value + "]");
    }

    // Fields added after 3.10: absent means false (a 3.10 peer never sends them), but a present value must be a Boolean.
    private static boolean optionalBoolean(Map<String, Object> body, String key) {
        return body.containsKey(key) && requireBoolean(body, key);
    }

    // A bounded list: a task check carries at most MAX_TASKS_PER_CHECK entries, a grant's reply at most one admitted task.
    private static List<?> requireList(Map<String, Object> body, String key, int maxSize) throws IOException {
        final Object value = body.get(key);
        if (value instanceof List<?> list) {
            if (list.size() > maxSize) {
                throw new IOException("Invalid shared throttle [" + key + "] size: " + list.size() + " > " + maxSize);
            }
            return list;
        }
        throw new IllegalStateException("wlm shared-throttle: key [" + key + "] missing or not a List [" + value + "]");
    }

    private static <T> T requireElement(Object value, Class<T> type, String key) {
        if (type.isInstance(value)) {
            return type.cast(value);
        }
        throw new IllegalStateException(
            "wlm shared-throttle: key [" + key + "] holds an element that is not a " + type.getSimpleName() + " [" + value + "]"
        );
    }

    private static void writeBody(StreamOutput out, Map<String, Object> body) throws IOException {
        out.writeMap(body, StreamOutput::writeString, StreamOutput::writeGenericValue);
    }

    /**
     * {@code owner -> coord}: which of these coordinator tasks are still active. Task ids only, at most
     * {@link #MAX_TASKS_PER_CHECK}, so the coordinator performs map lookups without constructing task information. A
     * task waiting in that coordinator's request queue is reported inactive (see {@link #checkTasks}).
     */
    static final class TaskCheckRequest extends TransportRequest {
        static final String KEY_COORDINATOR = "coordinator_node_id";
        static final String KEY_TASK_IDS = "task_ids";

        final String coordinatorId;
        final long[] taskIds;

        TaskCheckRequest(String coordinatorId, long[] taskIds) {
            this.coordinatorId = coordinatorId;
            this.taskIds = taskIds;
        }

        TaskCheckRequest(StreamInput in) throws IOException {
            super(in);
            final Map<String, Object> body = readBody(in);
            this.coordinatorId = requireString(body, KEY_COORDINATOR);
            final List<?> ids = requireList(body, KEY_TASK_IDS, MAX_TASKS_PER_CHECK);
            this.taskIds = new long[ids.size()];
            for (int i = 0; i < taskIds.length; i++) {
                taskIds[i] = requireElement(ids.get(i), Number.class, KEY_TASK_IDS).longValue();
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            writeBody(out, Map.of(KEY_COORDINATOR, coordinatorId, KEY_TASK_IDS, Arrays.stream(taskIds).boxed().toList()));
        }
    }

    /** {@code coord -> owner}: whether each task is still active (see {@link TaskCheckRequest}), in request order. */
    static final class TaskCheckResponse extends TransportResponse {
        static final String KEY_ACTIVE = "active";

        final boolean[] active;

        TaskCheckResponse(boolean[] active) {
            this.active = active;
        }

        TaskCheckResponse(StreamInput in) throws IOException {
            final Map<String, Object> body = readBody(in);
            final List<?> flags = requireList(body, KEY_ACTIVE, MAX_TASKS_PER_CHECK);
            this.active = new boolean[flags.size()];
            for (int i = 0; i < active.length; i++) {
                active[i] = requireElement(flags.get(i), Boolean.class, KEY_ACTIVE);
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            final List<Boolean> flags = new ArrayList<>(active.length);
            for (boolean taskActive : active) {
                flags.add(taskActive);
            }
            writeBody(out, Map.of(KEY_ACTIVE, flags));
        }
    }

    /** {@code coord -> owner}: admit one request under {@code sharedLimit}. */
    static final class AcquirePermitRequest extends TransportRequest {
        static final String KEY_BUCKET = "bucket_key";
        static final String KEY_SHARED_LIMIT = "shared_limit";
        static final String KEY_PERMIT_ID = "permit_id";
        // The coordinator's ephemeral id, for the purge on its removal, the expiry check, and waiter registration.
        static final String KEY_COORDINATOR = "coordinator_node_id";
        // The coordinator's search task, checked with CHECK_TASKS once the permit outlives its TTL.
        static final String KEY_COORDINATOR_TASK_ID = "coordinator_task_id";
        // Whether the coordinator retained the request as pending and needs waiter registration on a denial. Added
        // after 3.10, so a missing key reads as false.
        static final String KEY_WANTS_QUEUE = "wants_queue";

        final String bucketKey;
        final int sharedLimit;
        final String permitId;
        // Not on the wire: the owner applies its own PERMIT_TTL_NANOS to every acquire it decodes. Only in-memory requests
        // (tests, the local short-circuit) carry another value.
        final long ttlNanos;
        final String coordinatorId;
        final long coordinatorTaskId;
        final boolean wantsQueue;

        AcquirePermitRequest(
            String bucketKey,
            int sharedLimit,
            String permitId,
            long ttlNanos,
            String coordinatorId,
            long coordinatorTaskId,
            boolean wantsQueue
        ) {
            this.bucketKey = bucketKey;
            this.sharedLimit = sharedLimit;
            this.permitId = permitId;
            this.ttlNanos = ttlNanos;
            this.coordinatorId = coordinatorId;
            this.coordinatorTaskId = coordinatorTaskId;
            this.wantsQueue = wantsQueue;
        }

        AcquirePermitRequest(StreamInput in) throws IOException {
            super(in);
            final Map<String, Object> body = readBody(in);
            this.bucketKey = requireString(body, KEY_BUCKET);
            this.sharedLimit = requireNumber(body, KEY_SHARED_LIMIT).intValue();
            this.permitId = requireString(body, KEY_PERMIT_ID);
            this.ttlNanos = PERMIT_TTL_NANOS;
            this.coordinatorId = requireString(body, KEY_COORDINATOR);
            this.coordinatorTaskId = requireNumber(body, KEY_COORDINATOR_TASK_ID).longValue();
            this.wantsQueue = optionalBoolean(body, KEY_WANTS_QUEUE);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            writeBody(
                out,
                Map.of(
                    KEY_BUCKET,
                    bucketKey,
                    KEY_SHARED_LIMIT,
                    sharedLimit,
                    KEY_PERMIT_ID,
                    permitId,
                    KEY_COORDINATOR,
                    coordinatorId,
                    KEY_COORDINATOR_TASK_ID,
                    coordinatorTaskId,
                    KEY_WANTS_QUEUE,
                    wantsQueue
                )
            );
        }
    }

    /**
     * {@code owner -> coord}: granted, denied, or {@code not_owner} (the answering node no longer owns the bucket), and
     * whether a denial registered the asking coordinator as a waiter ({@code registered}).
     */
    static final class AcquirePermitResponse extends TransportResponse {
        static final String KEY_GRANTED = "granted";
        static final String KEY_NOT_OWNER = "not_owner";
        static final String KEY_REGISTERED = "registered";

        static final AcquirePermitResponse GRANTED = new AcquirePermitResponse(true, false, false);
        static final AcquirePermitResponse DENIED = new AcquirePermitResponse(false, false, false);
        static final AcquirePermitResponse DENIED_AND_REGISTERED = new AcquirePermitResponse(false, false, true);
        static final AcquirePermitResponse NOT_OWNER = new AcquirePermitResponse(false, true, false);

        final boolean granted;
        final boolean notOwner;
        /**
         * On a denial of an acquire that set {@code wants_queue}, whether the owner registered the coordinator as a
         * waiter and will push it a grant when a slot frees. After {@code false} the coordinator's reconcile registers it
         * later. Added after 3.10, so a missing key reads as {@code false}.
         */
        final boolean registered;

        AcquirePermitResponse(boolean granted, boolean notOwner, boolean registered) {
            assert (granted && notOwner) == false : "a grant cannot also be a not-owner refusal";
            assert registered == false || (granted == false && notOwner == false) : "only a denial can register a waiter";
            this.granted = granted;
            this.notOwner = notOwner;
            this.registered = registered;
        }

        AcquirePermitResponse(StreamInput in) throws IOException {
            final Map<String, Object> body = readBody(in);
            this.granted = requireBoolean(body, KEY_GRANTED);
            this.notOwner = requireBoolean(body, KEY_NOT_OWNER);
            this.registered = optionalBoolean(body, KEY_REGISTERED);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            writeBody(out, Map.of(KEY_GRANTED, granted, KEY_NOT_OWNER, notOwner, KEY_REGISTERED, registered));
        }
    }

    /** {@code coord -> owner}: fire-and-forget, drop a previously granted permit. */
    static final class ReleasePermitRequest extends TransportRequest {
        static final String KEY_BUCKET = "bucket_key";
        static final String KEY_PERMIT_ID = "permit_id";

        final String bucketKey;
        final String permitId;

        ReleasePermitRequest(String bucketKey, String permitId) {
            this.bucketKey = bucketKey;
            this.permitId = permitId;
        }

        ReleasePermitRequest(StreamInput in) throws IOException {
            super(in);
            final Map<String, Object> body = readBody(in);
            this.bucketKey = requireString(body, KEY_BUCKET);
            this.permitId = requireString(body, KEY_PERMIT_ID);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            writeBody(out, Map.of(KEY_BUCKET, bucketKey, KEY_PERMIT_ID, permitId));
        }
    }

    /** {@code owner -> coord}: acknowledges a release. No fields yet; a map body, so a later version can add some. */
    static final class ReleasePermitResponse extends TransportResponse {
        static final ReleasePermitResponse INSTANCE = new ReleasePermitResponse();

        private ReleasePermitResponse() {}

        ReleasePermitResponse(StreamInput in) throws IOException {
            readBody(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            writeBody(out, Map.of());
        }
    }

    /**
     * {@code coord -> owner}. Register this coordinator as a waiter for a bucket where it retains requests. The
     * coordinator is named by its ephemeral id, as on an acquire, and the owner then offers any free capacity.
     */
    static final class RegisterWaiterRequest extends TransportRequest {
        static final String KEY_BUCKET = "bucket_key";
        // The coordinator's ephemeral id, as on an acquire: the exact process to register.
        static final String KEY_COORDINATOR = "coordinator_node_id";

        final String bucketKey;
        final String coordinatorId;

        RegisterWaiterRequest(String bucketKey, String coordinatorId) {
            this.bucketKey = bucketKey;
            this.coordinatorId = coordinatorId;
        }

        RegisterWaiterRequest(StreamInput in) throws IOException {
            super(in);
            final Map<String, Object> body = readBody(in);
            this.bucketKey = requireString(body, KEY_BUCKET);
            this.coordinatorId = requireString(body, KEY_COORDINATOR);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            writeBody(out, Map.of(KEY_BUCKET, bucketKey, KEY_COORDINATOR, coordinatorId));
        }
    }

    /** {@code owner -> coord}. Whether the receiving node accepted the waiter registration. */
    static final class RegisterWaiterResponse extends TransportResponse {
        static final String KEY_REGISTERED = "registered";

        static final RegisterWaiterResponse REGISTERED = new RegisterWaiterResponse(true);
        static final RegisterWaiterResponse NOT_REGISTERED = new RegisterWaiterResponse(false);

        final boolean registered;

        RegisterWaiterResponse(boolean registered) {
            this.registered = registered;
        }

        RegisterWaiterResponse(StreamInput in) throws IOException {
            final Map<String, Object> body = readBody(in);
            this.registered = requireBoolean(body, KEY_REGISTERED);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            writeBody(out, Map.of(KEY_REGISTERED, registered));
        }
    }

    /**
     * {@code owner -> coord}. A reserved shared permit for a bucket the coordinator is registered as a waiter for. It
     * carries no limit, since the coordinator needs none.
     */
    static final class GrantPermitRequest extends TransportRequest {
        static final String KEY_BUCKET = "bucket_key";
        static final String KEY_PERMIT_ID = "permit_id";

        final String bucketKey;
        final String permitId;

        GrantPermitRequest(String bucketKey, String permitId) {
            this.bucketKey = bucketKey;
            this.permitId = permitId;
        }

        GrantPermitRequest(StreamInput in) throws IOException {
            super(in);
            final Map<String, Object> body = readBody(in);
            this.bucketKey = requireString(body, KEY_BUCKET);
            this.permitId = requireString(body, KEY_PERMIT_ID);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            writeBody(out, Map.of(KEY_BUCKET, bucketKey, KEY_PERMIT_ID, permitId));
        }
    }

    /**
     * {@code coord -> owner}: the outcome of a grant. Either the coordinator task the grant admitted, which then holds the
     * reserved permit, or none, when the coordinator had no request to admit and the owner reclaims the permit.
     */
    static final class GrantPermitResponse extends TransportResponse {
        // The admitted coordinator task as a list of zero or one ids: empty means nothing was admitted, so no task id value
        // has to be reserved to say so.
        static final String KEY_ADMITTED_TASK_IDS = "admitted_task_ids";

        static final GrantPermitResponse NOT_ADMITTED = new GrantPermitResponse(OptionalLong.empty());

        final OptionalLong admittedTaskId;

        GrantPermitResponse(OptionalLong admittedTaskId) {
            this.admittedTaskId = Objects.requireNonNull(admittedTaskId);
        }

        GrantPermitResponse(StreamInput in) throws IOException {
            final Map<String, Object> body = readBody(in);
            final List<?> ids = requireList(body, KEY_ADMITTED_TASK_IDS, 1);
            this.admittedTaskId = ids.isEmpty()
                ? OptionalLong.empty()
                : OptionalLong.of(requireElement(ids.get(0), Number.class, KEY_ADMITTED_TASK_IDS).longValue());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            final List<Long> ids = admittedTaskId.isPresent() ? List.of(admittedTaskId.getAsLong()) : List.of();
            writeBody(out, Map.of(KEY_ADMITTED_TASK_IDS, ids));
        }
    }
}
