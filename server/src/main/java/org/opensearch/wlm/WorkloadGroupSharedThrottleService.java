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
import org.opensearch.wlm.WorkloadGroupQueue.QueuedRequest;
import org.opensearch.wlm.WorkloadGroupQueue.WaitingTransition;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

import static org.opensearch.wlm.WorkloadGroupThrottleSettings.sharedLimitOrUnset;

/**
 * Cluster-level ({@code shared_limit}) throttle tier. Each throttle bucket has one authoritative in-flight counter on
 * the node that owns it per a consistent-hash ring ({@link ThrottleOwnerSelector}). This service is both the
 * coordinator-side client that acquires and releases shared permits and the owner-side host of the
 * {@link SharedThrottleTracker} for the buckets this node owns.
 * <p>
 * The acquire is asynchronous so the calling thread never blocks on the round trip; when the coordinator owns the
 * bucket itself it short-circuits to the local tracker with no network hop.
 * <p>
 * This tier fails closed. If the owner gives no answer (timeout, disconnect, missing handler, not_owner), the caller is
 * told the shared tier is unavailable ({@link #isUnavailable}) and never admits the request untracked, so
 * {@code shared_limit} is never silently exceeded. The request parks when it may wait in its group's queue and the queue
 * has room (see the queueing paragraph below), and is rejected otherwise (MONITOR still admits). The cost is that
 * overflow for an unreachable owner's buckets waits, or is rejected without a queue. With no eligible owner at all
 * ({@link #hasEligibleOwner}), no node counts {@code shared_limit}, so {@link WorkloadGroupService} treats it as unset
 * instead.
 * <p>
 * Release ordering: an acquire answered too late is reported unavailable by the coordinator's own timer, but its
 * response handler stays registered and releases a late grant when it arrives. A release is therefore only ever sent
 * after the owner granted, so it can never overtake the acquire and strand the permit. A permit whose release never
 * arrives is purged when its coordinator leaves the cluster. At TTL expiry, the owner checks the coordinator's existing
 * task manager. Active searches renew their permits, and finished searches free their slots. A search still waiting in
 * the coordinator's queue holds no permit, so its check frees the slot too (a grant whose reply was lost), which is
 * then offered to the bucket's waiters. An owner-push reservation names a placeholder task (see RESERVATION_TASK_ID)
 * only until its grant's outcome re-keys it to the search it admitted (the GRANT's reply, or in place for a local
 * waiter), so its checks then follow that search like any other permit's. A failed check extends the permit briefly, so
 * admission and the periodic sweep can retry without a separate backoff timer.
 * <p>
 * Queueing (owner-push): a coordinator that retains a request asks, with its acquire, that the owner register it as a
 * waiter on the bucket if the acquire is denied. When a slot frees (a release, a task check that finds its search
 * finished or waiting in its coordinator's queue, a coordinator purge, or a {@code shared_limit} increase), or a
 * coordinator registers as a waiter, the owner reserves a permit and pushes it to a registered coordinator
 * ({@link #GRANT_ACTION_NAME}), which admits its oldest retained request with it. A request also parks when the owner
 * denied it without registering this coordinator, or could not be asked at all. The coordinator's backstop pass
 * ({@link #reconcileRetainedWaiters}, about every 5s) then registers the coordinator with the bucket's current owner,
 * as it does for any lost wake-up. A registration that cannot be confirmed (refused, failed, timed out, or an owner
 * that is not connected) rejects nothing, and the parked requests wait for the next pass. A coordinator lets a request
 * wait for this tier only while every node that can own a bucket supports queueing ({@link #ownersSupportQueueing}).
 */
@ExperimentalApi
public class WorkloadGroupSharedThrottleService implements ClusterStateListener {

    static final String ACQUIRE_ACTION_NAME = "internal:wlm/throttle/shared/acquire";
    static final String RELEASE_ACTION_NAME = "internal:wlm/throttle/shared/release";
    static final String CHECK_TASKS_ACTION_NAME = "internal:wlm/throttle/shared/check_tasks";
    // Owner -> coordinator: a shared permit the owner reserved for a coordinator waiting on the bucket. The coordinator
    // admits its oldest retained request with it.
    static final String GRANT_ACTION_NAME = "internal:wlm/throttle/shared/grant";
    // Coordinator -> the bucket's current owner. Idempotently registers this coordinator as a waiter for a bucket where
    // it retains requests, and has the owner immediately offer any capacity already free there. Sent when an owner-ring
    // change moves a retained bucket, and by every waiter reconcile pass (see reconcileRetainedWaiters) for each
    // remote-owned bucket with waiting requests whose group still has a shared tier.
    static final String REGISTER_WAITER_ACTION_NAME = "internal:wlm/throttle/shared/register_waiter";

    // Fixed constants rather than cluster settings: internal coordination knobs an operator should not need to tune.
    //
    // How long a request waits for the owner's acquire reply before the shared tier is reported unavailable (the caller
    // then parks the request if it may wait in its group's queue and the queue has room, else rejects it). Enforced by
    // a coordinator-side timer, not a transport timeout. The response handler outlives it (up to
    // ACQUIRE_REPLY_BACKSTOP), so a late grant is still seen and released after the owner granted it.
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
    // A pushed grant is off the request hot path, since its request is already retained on the coordinator. Give a
    // temporarily paused coordinator substantially longer to respond than an acquire gives its owner, while still
    // reclaiming the reservation promptly enough that one unresponsive waiter cannot hold a shared slot for the permit
    // TTL. A waiter registration (REGISTER_WAITER) is off the hot path too and uses the same timeout, which there only
    // bounds how long the reply handler stays registered, since the coordinator only logs the outcome (see
    // registerWaiterWithOwner). A reply after the timeout makes TransportService log a late-response WARN, which the
    // 200ms acquire budget would cause for any slow owner.
    static final TimeValue GRANT_TIMEOUT = TimeValue.timeValueSeconds(5);
    // How often a coordinator runs its waiter reconcile, the backstop pass that re-registers it with the owner of every
    // bucket where it has waiting requests (see reconcileWaitingBuckets). It bounds the extra wait of a request whose
    // owner-push wake-up was lost or never set up (a failed GRANT, a denial the owner could not register, an unanswered
    // acquire, or an owner change that raced the re-registration) to about one interval, once the owner can register this
    // coordinator. Each pass sends at most one REGISTER_WAITER per remote-owned bucket with waiting requests. So the
    // interval trades that registration traffic, which every coordinator holding a backlog sends whether or not a wake-up
    // went missing, against an extra wait that only a missing wake-up causes.
    static final TimeValue WAITER_RECONCILE_INTERVAL = TimeValue.timeValueSeconds(5);
    // Only expired permits trigger task checks. Short searches add no task lookup, renewal message, or scheduled timer.
    // A checked permit stays counted until its task is confirmed finished or found waiting in its coordinator's queue
    // (see checkTasks). An active task renews it for another TTL.
    // An owner-push reservation is checked against the search its GRANT admitted (see RESERVATION_TASK_ID).
    static final long PERMIT_TTL_NANOS = TimeValue.timeValueMinutes(5).nanos();
    // How often the owner sweeps expired permits. A full bucket also finds expired permits in tracker.tryAcquire, which
    // runs on every acquire while the bucket has no registered waiter, and on every offer that reaches a reservation,
    // including the offer each waiter registration triggers (reconcileRetainedWaiters, about every 5s from each coordinator
    // holding waiting requests for the bucket). So a lost permit in a bucket with parked requests is found about one
    // backstop pass after its TTL, and the task check that finds its search finished (a lost release), or waiting in its
    // coordinator's queue (a lost grant reply), offers the slot (see completeCheck). This sweep covers buckets that see
    // neither, where TTL + SWEEP_INTERVAL bounds only how long a leaked permit stays counted.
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
    // Placeholder coordinator task id recorded on an owner-push reservation (see offerSharedSlots). The owner cannot
    // know which retained request the grant will admit, so the reservation first names a task that cannot exist
    // (TaskManager assigns positive ids). The placeholder lasts only until the GRANT's reply. A reply that names the
    // admitted task re-keys the reservation to it (SharedThrottleTracker#rekeyTask), so its expiry checks renew it
    // while that search runs. A reply that admitted nothing, or a failed GRANT, releases it. A local waiter's grant is
    // re-keyed the same way, in place. Were neither callback ever to run, the reservation's first expiry check would
    // find no such task and free the slot.
    static final long RESERVATION_TASK_ID = -1L;

    private static final Logger logger = LogManager.getLogger(WorkloadGroupSharedThrottleService.class);

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final TransportService transportService;
    private final TaskManager taskManager;
    private final SharedThrottleTracker tracker;
    private final TimeValue acquireTimeout;
    // Owner-side queue only for expired permits; no coordinator registry or per-search renewal timer.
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

    // Owner-side waiter registry for owner-push queue draining. For each bucket this node owns, it holds the ordered
    // set of coordinator process incarnations that have at least one retained request for the bucket. A set, not a
    // count, makes registration idempotent per exact DiscoveryNode, so repeated acquires from one incarnation do not
    // inflate it. A stale and a replacement incarnation can coexist during topology convergence, so this is not
    // strictly bounded by the current node count. The set keeps insertion order (LinkedHashSet), so a waiter rotates to
    // the tail once a slot is reserved for it (see offerSharedSlots). Membership persists across a successful hand-off,
    // since the coordinator may still retain more requests, and successive freed slots go round-robin across
    // coordinators instead of repeatedly serving whichever one hashes first. A coordinator is removed when a grant to
    // it admits nothing (a local grant that finds the queue empty, or a remote GRANT whose reply reports nothing
    // admitted or that fails, unless the coordinator registered again while it was in flight), when an offer selects it
    // while disconnected, when its group loses the shared tier, when the coordinator leaves the cluster, or when this
    // node loses ownership, including a registration that races the loss. A grant pushed for a denied acquire never
    // changes membership (see pushGrantForDeniedAcquire). No request identity is held, since the requests live on their
    // coordinators.
    // LinkedHashSet is not thread-safe, so every access to an inner set (read, size, add, remove, rotate) goes through
    // compute or computeIfPresent on this map, whose per-key exclusive remapping is the only lock guarding that set.
    // Removing a whole entry and containsKey touch no inner set, so they need no remapping.
    private final Map<String, LinkedHashSet<DiscoveryNode>> waitersByBucket = new ConcurrentHashMap<>();
    // Owner-side transient delivery state. During one uninterrupted ownership tenure, at most one remote GRANT sent by
    // an offer may await a response for the same bucket and exact coordinator process incarnation. Without this fence a
    // bulk capacity event can rotate back to one waiter and send several grants before the first response arrives, and
    // if that waiter is paused, it can reserve every shared slot. A grant pushed for a coordinator's own denied acquire
    // is outside this fence (see pushGrantForDeniedAcquire).
    //
    // This is deliberately not a permit ledger, since the response handler already closes over the permit id. Each
    // value is only a unique callback token plus whether the coordinator registered again while its grant was pending.
    // Ownership cleanup cannot cancel an already-sent transport request, so if the bucket maps away and back an older
    // hand-off may briefly coexist with a newer one. The token prevents the older callback from clearing the newer
    // marker. When a GRANT fails or its reply reports nothing admitted, an unchanged registration is removed before the
    // permit is released. A fresh registration is kept, because it is evidence that the coordinator is communicating
    // and has demand the grant did not see.
    private final Map<PendingGrantKey, PendingGrant> grantsAwaitingResponse = new ConcurrentHashMap<>();

    // Coordinator side. This node's request queues (see setQueueService).
    private volatile WorkloadGroupQueueService queueService;
    // Coordinator side. The node tier's settle step for one bucket (WorkloadGroupNodeThrottleService#settle), given the
    // group id and bucket key. acquireOrPark runs it once a refused request starts waiting. Wired with queueService.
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
        this.acquireTimeout = acquireTimeout;
        // Start with an empty ring: there is no applied cluster state yet during node construction. The first
        // clusterChanged populates it (see there).
        this.ring.set(ThrottleOwnerSelector.fromDiscoveryNodes(DiscoveryNodes.EMPTY_NODES));
        clusterService.addListener(this);
        // None of the handlers trips the in-flight breaker: messages are small and bounded, and tripping it would turn one
        // owner's heap pressure into fail-closed 429s for every bucket it owns and strand breaker-rejected releases (and
        // breaker-rejected grants until GRANT_TIMEOUT).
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

    /**
     * Starts the owner's periodic TTL sweep and the coordinator's waiter reconcile. Call exactly once, at node start. A
     * second call would schedule each task twice.
     */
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

        // The hooks below react to workload group changes only, so skip the cluster state changes that leave the workload
        // group metadata alone, such as an index creation or a mapping update.
        if (event.changedCustomMetadataSet().contains(WorkloadGroupMetadata.TYPE) == false) {
            return;
        }
        final Map<String, WorkloadGroup> previousGroups = event.previousState().metadata().workloadGroups();
        final Map<String, WorkloadGroup> currentGroups = event.state().metadata().workloadGroups();

        // Deleting a group or removing its shared tier ends the shared-tier demand of its buckets. Their coordinators release
        // or keep their retained requests under the new config, and no per-bucket deregistration RPC reaches this owner. So
        // prune the corresponding owner-side waiter memberships here, without waiting for a permit event in the bucket. A
        // coordinator that has not applied the change yet can still register after this runs, and a later offer for the
        // bucket drops it (see offerSharedSlots).
        scheduleWaiterRemovalForLostSharedTiers(previousGroups, currentGroups);

        // A numeric shared_limit increase creates several slots without any corresponding release RPC. Offer exactly the
        // added capacity from this configuration-change hook. Ordinary request completion remains a one-slot event and
        // therefore never runs a fill-to-limit loop on the hot release path.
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
        // Free a departed coordinator's permits now rather than after the TTL, and drop its waiter registrations (its
        // retained requests went with it). Intentional: a coordinator removed while still alive (e.g. failed follower
        // checks during a long GC) keeps running its in-flight searches, so the bucket can briefly admit up to that
        // coordinator's share above shared_limit until they drain, and their later releases are no-ops. Removal is by
        // ephemeral id (a same-id restart purges the old incarnation) and independent of the ring comparison below,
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

            // This node is no longer authoritative for waiters on buckets that moved away. Drop that owner-only routing
            // state immediately. Old permit records deliberately remain until release or TTL, and while ownership is
            // elsewhere, the former-owner fence prevents them from creating another permit.
            removeWaitersForLostOwnership(currentRing);

            // Every coordinator owns the authoritative request queue for searches that arrived there. Re-register only
            // its retained buckets whose exact owner incarnation changed. Never enumerate queues or send transport
            // requests on the cluster-applier thread.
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
        for (String bucketKey : waitersByBucket.keySet()) {
            waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
                nodes.removeIf(n -> removed.contains(n.getEphemeralId()));
                return nodes.isEmpty() ? null : nodes;
            });
        }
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
            // Shutdown can reject the hand-off. Later releases and the sweep still drive owner-push.
            logger.debug("Could not schedule shared-throttle grants after a coordinator purge", e);
        }
    }

    private void removeWaitersForLostOwnership(ThrottleOwnerSelector currentRing) {
        for (String bucketKey : waitersByBucket.keySet()) {
            if (isLocalOwner(currentRing, bucketKey) == false) {
                waitersByBucket.remove(bucketKey);
            }
        }
        // A callback for a hand-off sent during an earlier ownership tenure must not remove a waiter if this bucket
        // quickly maps back here and the coordinator re-registers. Clearing the marker stops that callback from
        // removing the waiter. The callback still settles its own reservation, re-keying it to the search it admitted
        // (it then stays counted until that search's release or expiry check) or releasing it and offering the freed
        // slot. A reservation still recorded when this process regains the bucket counts against the live limit.
        grantsAwaitingResponse.keySet().removeIf(key -> isLocalOwner(currentRing, key.bucketKey) == false);
    }

    private void scheduleWaiterRemovalForLostSharedTiers(
        Map<String, WorkloadGroup> previousGroups,
        Map<String, WorkloadGroup> currentGroups
    ) {
        final Set<String> groupsWithoutSharedTier = new HashSet<>();
        for (Map.Entry<String, WorkloadGroup> entry : previousGroups.entrySet()) {
            final WorkloadGroup currentGroup = currentGroups.get(entry.getKey());
            if (currentGroup == entry.getValue()) {
                continue; // the same instance, so the group did not change and cannot have lost its shared tier
            }
            if (sharedLimitOrUnset(entry.getValue().getMutableWorkloadGroupFragment().getThrottling()) < 1) {
                continue;
            }
            if (currentGroup == null || sharedLimitOrUnset(currentGroup.getMutableWorkloadGroupFragment().getThrottling()) < 1) {
                groupsWithoutSharedTier.add(entry.getKey());
            }
        }
        if (groupsWithoutSharedTier.isEmpty()) {
            return;
        }

        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                // Snapshot on the worker, not the cluster-applier thread. This also captures waiter registrations that
                // raced the cluster-state update but completed before the cleanup task began.
                for (String bucketKey : Set.copyOf(waitersByBucket.keySet())) {
                    if (groupsWithoutSharedTier.contains(WorkloadGroupService.groupIdOf(bucketKey))) {
                        try {
                            // A newer cluster state may have restored the shared tier before this asynchronous task ran.
                            // Re-check under the same per-bucket map lock used by waiter registration so stale cleanup
                            // cannot erase a waiter registered against the restored configuration.
                            waitersByBucket.computeIfPresent(bucketKey, (key, nodes) -> currentSharedLimit(key) < 1 ? null : nodes);
                        } catch (Exception e) {
                            logger.debug("Failed to remove stale shared-throttle waiters for bucket [" + bucketKey + "]", e);
                        }
                    }
                }
                // Leave grantsAwaitingResponse intact, since their transport callbacks still own reserved permits and
                // will settle those exact records. Removing waiter membership prevents further grants while keeping the
                // callbacks' race handling.
            });
        } catch (Exception e) {
            // Shutdown may reject cleanup. The process is already discarding this in-memory owner state in that case.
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
                        // A later cluster state may already have superseded this task. Its own listener invocation will
                        // reconcile against the newer ring, so never send a stale registration to an intermediate owner.
                        if (Objects.equals(ring.get().ownerFor(bucketKey).orElse(null), currentOwner) == false) {
                            continue;
                        }
                        if (currentSharedLimit(bucketKey) < 1) {
                            continue; // node-only queue, deleted group, or shared tier removed in the same state
                        }
                        if (currentOwner == null) {
                            // The ring emptied, so no node counts shared_limit and admission treats it as unset. The node
                            // tier's backstop sweep then admits or releases the bucket's requests (see
                            // WorkloadGroupNodeThrottleService#canWaitIn).
                            continue;
                        }
                        registerWaiterWithOwner(bucketKey, currentOwner);
                    } catch (Exception e) {
                        // One malformed/deleted bucket or one send failure must not prevent reconciliation of every
                        // retained bucket that follows it in this snapshot.
                        logger.debug("Failed to re-register shared-throttle waiter for bucket [" + bucketKey + "] after owner change", e);
                    }
                }
            });
        } catch (Exception e) {
            // Shutdown can reject the executor hand-off, and queued executor tasks are cancelled then anyway. If the
            // node stays alive, the waiter reconcile still re-registers the buckets that hold waiting requests.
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
            // Only a numeric increase while the tier stays active. A group that gains the shared tier has no waiter
            // registered here yet. Its coordinators register their buckets with waiting requests on their next backstop
            // pass, and each registration offers the free capacity (see handleRegisterWaiter).
            if (previousLimit >= 1 && currentLimit > previousLimit) {
                addedSlotsByGroup.put(entry.getKey(), currentLimit - previousLimit);
            }
        }
        if (addedSlotsByGroup.isEmpty()) {
            return;
        }

        try {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
                // Snapshot the keys because grant outcomes can concurrently prune the waiter map.
                for (String bucketKey : Set.copyOf(waitersByBucket.keySet())) {
                    final String groupId = WorkloadGroupService.groupIdOf(bucketKey);
                    final Integer addedSlots = addedSlotsByGroup.get(groupId);
                    if (addedSlots == null || isStillOwner(bucketKey) == false) {
                        continue;
                    }
                    // Keep this hook disjoint from the coordinators' live-config release. They release, untracked, the
                    // retained requests of a bucket the new config no longer queues in (see
                    // WorkloadGroupNodeThrottleService#canWaitIn), so pushing shared permits at it is unnecessary. This
                    // node owns the bucket, so the ring has an eligible owner, and a positive shared_limit admits.
                    if (WorkloadGroupNodeThrottleService.canWaitIn(currentGroups.get(groupId), bucketKey, limit -> limit >= 1) == false) {
                        continue;
                    }
                    try {
                        offerSharedSlots(bucketKey, addedSlots);
                    } catch (Exception e) {
                        // One malformed/deleted bucket or one transport failure must not prevent the hook from offering
                        // added capacity to every other affected bucket.
                        logger.debug("Failed to offer added shared capacity for bucket [" + bucketKey + "]", e);
                    }
                }
            });
        } catch (Exception e) {
            // Shutdown can reject the executor hand-off. No safety invariant depends on filling newly-added capacity.
            // The next acquire for the bucket offers it to the waiters first (see tryAcquireBehindWaiters), and
            // ordinary releases keep draining the backlog.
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
     * Whether every node that can own a bucket supports request queueing, read from the current ring (see
     * {@link ThrottleOwnerSelector#ownersSupportQueueing}). Only then may a coordinator let a request wait for this tier,
     * since the owner of the request's bucket must register the coordinator and push it a grant. A node that can never own
     * a bucket, such as a dedicated cluster-manager or a coordinating-only node, does not count, whatever its version. True
     * while no node can own a bucket, which {@link #hasEligibleOwner} reports.
     */
    boolean ownersSupportQueueing() {
        return ring.get().ownersSupportQueueing();
    }

    /**
     * Asynchronously acquires one shared permit for {@code bucketKey}. The {@code listener} gets one of these outcomes.
     * <ul>
     *   <li>{@code onResponse} with a {@link Releasable} when granted. Close it when the request completes.</li>
     *   <li>{@code onFailure} with a message-less marker, {@link #isDenial} (bucket at its shared limit, or behind the
     *       bucket's waiters) or {@link #isUnavailable} (no authoritative answer from the owner). The caller decides
     *       whether the request parks or is rejected, and {@link WorkloadGroupService} composes the user-facing 429, since
     *       this service only knows the opaque bucket key.</li>
     *   <li>{@code onFailure} with any other {@link OpenSearchRejectedExecutionException} when the search pool rejected the
     *       hand-off of a grant, which was already released. Never delivered when {@code proceedsOnDenial} is true.</li>
     * </ul>
     * <p>
     * Threading. The local short-circuit notifies inline. A remote outcome after which the search continues (every grant,
     * and every outcome when {@code proceedsOnDenial}) is delivered on the {@link ThreadPool.Names#SEARCH} pool, so the
     * coordinator's pre-fan-out work does not run on the few network threads of one hot owner's connections. A refusal
     * that the caller turns into a 429 or a park is delivered inline, so a throttled tenant's overflow does not queue
     * ahead of other tenants' shard work (see {@code deliverRefusal}). If the search pool rejects the hand-off, refusals
     * and MONITOR grants are delivered inline, and any other grant is released and the rejection passed through.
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
     * As {@link #acquireAsync(String, int, long, boolean, ActionListener)}, with {@code wantsQueue} set by a caller that
     * retained the exact request as pending before this RPC (see {@link #acquireOrPark}). On a denial the owner then
     * registers this coordinator as a waiter for the bucket, so a slot that frees later is pushed back here as a grant that
     * admits the bucket's oldest retained request. A denial is reported the same way whether or not the owner could
     * register this coordinator (see {@link AcquirePermitResponse#registered}), because the caller parks the request either
     * way, and the waiter reconcile registers this coordinator later if the owner did not (see
     * {@link #reconcileRetainedWaiters}). An unavailable outcome registers no waiter, and a caller that parks on it relies on
     * the same reconcile. Asking for registration requires {@code proceedsOnDenial == false}, since a caller that proceeds
     * on every outcome (MONITOR) never retains a request.
     *
     * @param coordinatorTaskId the local task holding the permit, whose liveness the owner checks once the permit's TTL
     *        expires
     * @param wantsQueue        whether the owner should register this coordinator as a waiter when it denies the acquire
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
                // The waiter is this very node, always resolvable and reachable, so registration can only fail because
                // ownership moved after the ring was read, and then no authoritative answer was obtained.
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

        // The outcome arrives on another thread, so it is delivered with the caller's thread context restored.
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
     * Coordinator-side shared-tier admission for a request that may wait in its group's queue, the shared-tier twin of
     * {@link WorkloadGroupNodeThrottleService#park}. It is enqueue-first. The exact request is retained as pending
     * before the owner is asked, so a grant the owner pushes before this acquire's own reply finds it, and it takes
     * {@code queue.size_per_bucket} room only once a refusal makes it wait. The acquire's outcome then acts on that
     * exact entry.
     * <ul>
     *   <li>A direct grant admits it.</li>
     *   <li>A denial, whether or not the owner registered this coordinator as a waiter, or an acquire the shared tier could
     *       not answer (owner not connected, acquire timeout, not_owner, transport failure, or any unexpected failure)
     *       moves it to WAITING if its bucket has room under {@code sizePerBucket}, read then. The bucket is then settled once,
     *       as the node-tier park does after it queues a request (see {@link WorkloadGroupNodeThrottleService#settle}). The
     *       owner's pushed grant wakes a registered denial. For the other refusals the next waiter reconcile registers this
     *       coordinator with the bucket's owner (see {@link #reconcileRetainedWaiters}), which then offers any capacity
     *       already free.</li>
     *   <li>A refusal that cannot wait gets {@code onBreach}, which says the queue is full when the bucket had no room, and
     *       the queue then counts a queue rejection. A live {@code sizePerBucket} of 0 means the group stopped queueing while
     *       the acquire was in flight, so the request gets the breach a request that read that config gets, and no queue
     *       rejection is counted.</li>
     *   <li>A search-pool rejection of a direct grant's hand-off, which already released the permit, takes the entry back
     *       and is passed to {@code listener} as it is, a real 429 rather than a throttle breach.</li>
     * </ul>
     * When the group's fixed ceiling on retained requests is reached, the request is not retained. The owner is still
     * asked, since its bucket may have shared capacity and a full queue must never reject a request the non-queueing path
     * would admit. A refusal then gets {@code onBreach} with the queue-full wording and counts a queue rejection, since it
     * would have waited had the request fit.
     * <p>
     * Every outcome targets the exact entry, so a late outcome is a no-op once a pushed grant, a node permit, a release or a
     * cancellation has taken it, and can never complete a later request. This fails closed, so a request is never admitted
     * untracked because the shared tier could not answer. The caller excludes MONITOR and scroll pages, which never park.
     *
     * @param groupId       the workload group id (queue identity and stat key)
     * @param bucketKey     the throttle bucket the request acquires on
     * @param sharedLimit   the group's {@code shared_limit} as admission read it
     * @param task          the search task, observed for cancellation while it is retained
     * @param sizePerBucket supplies the {@code queue.size_per_bucket} that applies when a refused request is about to wait
     * @param listener      the admission listener
     * @param onBreach      delivers the throttle breach for a request that cannot wait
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
        // proceedsOnDenial is false, since MONITOR never takes this path. So every refusal is delivered inline, on the
        // network or timer thread for a remote owner. It moves or rejects this entry, and once the entry waits,
        // parkPendingAcquire also settles the bucket on that thread. Every admission that follows, from that settle, a
        // pushed grant or a node permit, is dispatched on an executor by the queue service, and a direct grant from a
        // remote owner arrives on the search pool.
        acquireAsync(bucketKey, sharedLimit, task.getId(), false, true, ActionListener.wrap(permit -> {
            // A direct grant admits this exact request, and the queue marks it counted. If another path already took the
            // request, return the now-unused permit.
            if (queueService.admitPendingAcquire(pending, permit) == false) {
                permit.close();
            }
        }, e -> {
            if (isDenial(e)) {
                parkPendingAcquire(groupId, bucketKey, pending, false, sizePerBucket, onBreach);
            } else if (e instanceof OpenSearchRejectedExecutionException) {
                // The search pool rejected the grant's hand-off, which already released the permit. That is a real 429,
                // not a throttle breach.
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

    // Moves the exact pending request to WAITING, the only step that takes queue.size_per_bucket room, and then settles its
    // bucket once (see acquireOrPark). If the bucket's waiting budget filled while the acquire was in flight, the queue
    // removes this exact request and counts a queue rejection, and the breach says the queue is full. The existing waiters,
    // and any owner registration of this coordinator, stay as they are. An outcome whose entry a pushed grant, a node
    // permit, a release or a cancellation already took changes nothing and counts no throttle.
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
            // The group stopped queueing while the acquire was in flight. The request gets the breach a request that read
            // that config gets, which is not a queue rejection.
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

    // acquireOrPark for a request its group's queue had no room to retain. The owner is still asked, and a refusal gets the
    // queue-full breach and counts a queue rejection (see acquireOrPark).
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
                // The search pool rejected the grant's hand-off, which already released the permit. That is a real 429,
                // not a throttle breach.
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

    /**
     * Delivers the throttle breach for a request that {@link #acquireOrPark} cannot let wait. {@link WorkloadGroupService}
     * implements it, since it composes the user-facing 429 and this service only knows the opaque bucket key.
     */
    @FunctionalInterface
    interface ThrottleBreach {
        /**
         * Completes the request's listener with the throttle breach.
         *
         * @param sharedUnavailable whether the shared tier could not answer the acquire, rather than denied it
         * @param queueFull         whether the group queues but had no room for the request
         */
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
        // Whether the owner should register this coordinator as a waiter on a denial (see AcquirePermitResponse#registered).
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
                // is released by handleResponse once it arrives, and admits nothing. A queueing caller makes its
                // pending entry wait, or rejects it as unavailable when its queue is full. If the owner's late reply
                // was a denial that registered this coordinator, the owner's next pushed grant can admit the entry.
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
                // Denied, and the owner cannot push this node a grant, since this node is absent from its applied cluster
                // state or not connected to it. The caller still parks the retained request, and the waiter reconcile
                // registers this node later.
                logger.debug("Owner [{}] denied bucket [{}] without registering this node as a waiter", owner.getId(), bucketKey);
            }
            deliverRefusal(claimed, deniedMarker());
        }

        @Override
        public void handleException(TransportException exp) {
            // A RemoteTransportException means a reply came back (an error, or one we could not read, which the native
            // transport also wraps): the owner already processed the acquire, so a release now follows any grant and is a
            // no-op otherwise. Any other failure gives no such ordering, so nothing is sent, and the purge or TTL
            // reclaims any grant, also when the request parks on this outcome (its task check then reports it inactive,
            // see checkTasks).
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

        // Inline when the caller does not proceed on it (it rejects or parks the request), otherwise on the search pool
        // (inline if the pool rejects it).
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
        final boolean grantInFlight = request.wantsQueue
            && grantsAwaitingResponse.containsKey(new PendingGrantKey(request.bucketKey, request.coordinatorId));
        // Intentional: the owner trusts the coordinator's limit rather than re-resolving it, so while a shared_limit change
        // propagates, coordinators that have not applied it yet enforce the old value. Short and self-correcting.
        if (tryAcquireBehindWaiters(request) == false) {
            return request.wantsQueue ? registerRemoteWaiterOnDenial(request, grantInFlight) : AcquirePermitResponse.DENIED;
        }
        return ringInitialized && fenceIfOwnershipLost(request.bucketKey, request.permitId)
            ? AcquirePermitResponse.NOT_OWNER
            : AcquirePermitResponse.GRANTED;
    }

    // Admits a direct acquire (an ACQUIRE, or this node's own short-circuit) only behind the bucket's waiters, the shared-tier
    // twin of the node-tier rule in WorkloadGroupNodeThrottleService#tryAcquire. While coordinators wait for the bucket, the
    // slots free under the acquire's limit are offered to them first. An offer gives each remote waiter at most one grant in
    // flight (see pickEligibleWaiter), so slots can stay free while every waiter awaits a reply. The acquire then takes one
    // only if more are free than coordinators wait, which keeps one for each waiter's next grant. A denied acquire that
    // queues does not take another coordinator's held slot either. Registering its coordinator offers a slot only when no
    // other coordinator waits (see registerDeniedWaiter), and a coordinator whose grant is in flight is pushed its own held
    // slot only while every waiter still has one (see pushGrantForDeniedAcquire). Holding back every free slot would queue
    // new requests, and reject them once the queue is full, for as long as a coordinator whose queue has drained stays
    // registered, because the owner sees which coordinators wait but not how many requests each holds. The offer drops a
    // disconnected waiter, and a local one with nothing left to admit, at once. A remote waiter with nothing left is
    // dropped when its grant's reply returns.
    // Accepted: the held slots are a count, not one reserved for each coordinator. Each offer gives one to the first
    // eligible waiter in the rotation, so across coordinators the order is round-robin, not arrival order, and a
    // registered coordinator's grant admits its oldest retained request, a new one once its queue has drained. Offers
    // send a waiter one grant per round trip, so when more slots are free than coordinators wait (after a large
    // shared_limit increase, or while releases outpace the grants), a new request can take one ahead of a deeper
    // backlog. A waiting request the owner does not know about (parked on an unanswered acquire or an unregistered
    // denial, or after a failed grant dropped its coordinator) can be passed by a new arrival on the same coordinator
    // until the next backstop pass registers its coordinator, about 5s later. An acquire that cannot queue is denied
    // rather than take a held slot, and a denial behind waiters runs no expiry scan (see SWEEP_INTERVAL).
    private boolean tryAcquireBehindWaiters(AcquirePermitRequest request) {
        final String bucketKey = request.bucketKey;
        if (waitersByBucket.containsKey(bucketKey)) {
            final int freeSlots = request.sharedLimit - tracker.inFlight(bucketKey);
            if (freeSlots > 0) {
                offerSharedSlots(bucketKey, freeSlots);
            }
            final int waiters = waiterCount(bucketKey);
            if (waiters > 0 && request.sharedLimit - tracker.inFlight(bucketKey) <= waiters) {
                return false;
            }
        }
        return tracker.tryAcquire(request);
    }

    // A denied acquire whose coordinator retained the request. Registers the coordinator so a freed slot is pushed back
    // to it as a grant. The waiter set must hold the real DiscoveryNode because sendGrant needs its transport address,
    // so look coordinator_node_id (the ephemeral id, which the purge and the expiry check use too) up in this node's
    // applied membership.
    //
    // Register only if that exact process is a member here and connected, and tell the coordinator either way (the
    // `registered` bit on the response). The lookup is by exact process, and this node's applied state can lag the
    // coordinator's. A node that just joined, or a restarted coordinator under its new ephemeral id, is absent until
    // this node applies its join or rejoin, and is never resolved to a previous incarnation. Its registration is
    // refused, and the coordinator's next backstop pass retries it with REGISTER_WAITER. Told `registered=false`, the
    // coordinator still parks the request if its queue has room. The nodeConnected check also refuses a coordinator
    // that is transiently disconnected, in one lock-free connection-map lookup. Losing ownership while registering is
    // reported as not_owner, the same as the fences above.
    // Accepted: coordinatorsByEphemeralId is refreshed by this service's cluster-state listener just after the applier sets
    // the new state, so a registration that arrives in that window is refused and retried, as one arriving before it is.
    // grantInFlight: whether the coordinator already had an offered grant in flight when this acquire arrived.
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

    // Offers skip a coordinator whose grant is still in flight (see pickEligibleWaiter), and its new acquire is denied while
    // the free slots are held for the waiters' next grants (see tryAcquireBehindWaiters). So while every waiter still has
    // its held slot, push the coordinator one more grant, which uses its own and admits its oldest retained request. Its
    // queue then drains as fast as its requests arrive, not at one grant per round trip, and the push never takes a slot
    // held for another waiter. The acquire shows the coordinator is responsive and retains one more request, and each
    // denied acquire adds at most one such grant, so a paused coordinator cannot pile up reservations this way. The grant
    // has no pending marker, so its outcome never changes waiter membership.
    private void pushGrantForDeniedAcquire(AcquirePermitRequest request, DiscoveryNode coordinator) {
        final int freeSlots = request.sharedLimit - tracker.inFlight(request.bucketKey);
        if (freeSlots < 1 || freeSlots < waiterCount(request.bucketKey)) {
            return;
        }
        final String reservedPermitId = permitId();
        final AcquirePermitRequest reservation = new AcquirePermitRequest(
            request.bucketKey,
            request.sharedLimit,
            reservedPermitId,
            PERMIT_TTL_NANOS,
            coordinator.getEphemeralId(),
            RESERVATION_TASK_ID,
            false
        );
        if (tracker.tryAcquire(reservation) && fenceIfOwnershipLost(request.bucketKey, reservedPermitId) == false) {
            sendGrant(coordinator, request.bucketKey, reservedPermitId, new PendingGrantSelection(coordinator, null, null));
        }
    }

    // Owner side. Returns the coordinator process a waiter registration names by its ephemeral id, or null if this node
    // cannot register it because the id is absent from this node's applied membership or the node is not connected (see
    // registerRemoteWaiterOnDenial).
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

    // Owner side. Registers the coordinator of a queueing acquire that was just denied, and returns false only if this
    // node does not own the bucket. As the bucket's first waiter it also closes the deny-then-register race. A release
    // that lands between the failed tryAcquire and the registration sees no waiter and offers its slot to nobody, so
    // without this re-check the newly registered request would wait for an unrelated later release. Offering now is
    // safe even before the coordinator has seen the denial, because a grant admits its still-pending request and the
    // denial that follows finds the entry gone. offerSharedSlots re-reads the live limit and reserves through
    // tryAcquire, so this can never over-admit. A registration that finds other waiters offers nothing. A slot freed
    // meanwhile was offered to them, and each of their grants in flight offers a slot again when answered, so an offer
    // here could only give the new request a slot held for their next grants (see tryAcquireBehindWaiters).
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
     * Checks permits whose TTL expired (found by the periodic sweep, by an acquire on a full bucket with no registered
     * waiter, or by an offer's reservation, see {@link #SWEEP_INTERVAL}). Each check ends in exactly one of these outcomes.
     * <ul>
     *   <li>task still registered on its coordinator, and not waiting in its queue: the permit is renewed for the full TTL.</li>
     *   <li>task finished (which also covers a lost release), or waiting in its coordinator's queue (which covers a grant
     *       whose reply was lost, see {@link #checkTasks}): the permit is removed and its slot freed.</li>
     *   <li>coordinator no longer in cluster membership: the permit is removed, as in the departed-coordinator purge.</li>
     *   <li>check could not complete (coordinator still a member but not connected, RPC failure or timeout, executor
     *       rejection, shutdown, or a full check queue): the permit is extended by {@link #FAILED_CHECK_TTL}.</li>
     * </ul>
     * The last outcome repeats for as long as its cause persists, but paced: an extended permit is checked again only when
     * a later scan finds it expired, so at most once per {@link #FAILED_CHECK_TTL}, batched per coordinator. Retries end
     * when a check succeeds or the coordinator leaves the cluster; until then the permit stays counted (extra 429s rather
     * than over-admission). A check that removes a permit offers the freed slot to the bucket's waiters, since no release
     * RPC will ever do so.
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
        // ACQUIRE/RELEASE do. CHECK_TASKS only reads the coordinator's task manager, and a GRANT it triggers resumes
        // the admitted request in that request's own context, which the queue captured when it retained the request.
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
            // Cancellation is not completion, so a cancelled task stays counted while still registered. A task waiting
            // in this coordinator's queue is reported inactive although it is registered. A waiting request never holds
            // a shared permit, since every admission takes the request out of the queue, so a permit recorded for its
            // task is a grant whose reply was lost (a transport failure, which sends no release), after which the
            // request parked. Renewed, that orphan would hold its slot for as long as the request waits, and in a full
            // bucket the request would wait for a slot only it holds. Freed, the slot goes to the bucket's waiters.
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

    // The permit of a task reported inactive (finished, or waiting in its coordinator's queue) frees a shared slot with no
    // release RPC behind it, so drive owner-push here.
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

    // A local release must also drive owner-push when this node owns the bucket, since releasing frees a slot that a
    // registered waiter should get. The remote path's handleRelease applies the same rule, so both owners behave alike.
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
     * Wires this coordinator's request queues and the node tier's settle step into the shared tier.
     * {@link #acquireOrPark} retains its requests in the queues and settles a bucket once a refused request starts waiting
     * there. A pushed grant admits the oldest retained request of its bucket, an owner-ring change and the waiter reconcile
     * re-register the queues' buckets with their owners, and a task check reports a task waiting in them inactive.
     * {@link WorkloadGroupService#setSharedThrottleService} calls it once, during node construction, before the transport
     * service starts or a cluster state is applied, so no handler, listener or scheduled task of this service runs before
     * it.
     *
     * @param queueService this coordinator's request queues
     * @param settleBucket settles one bucket given its group id and bucket key (see
     *                     {@link WorkloadGroupNodeThrottleService#settle})
     */
    void setQueueService(WorkloadGroupQueueService queueService, BiConsumer<String, String> settleBucket) {
        this.queueService = Objects.requireNonNull(queueService);
        this.settleBucket = Objects.requireNonNull(settleBucket);
    }

    /**
     * Coordinator-side waiter reconcile, the backstop pass that runs every {@link #WAITER_RECONCILE_INTERVAL}.
     * Re-confirms this coordinator's waiter registration for every bucket where it holds waiting requests (see
     * {@link #reconcileRetainedWaiters}). A bucket with only pending requests is left out, since each of their acquires
     * is still in flight and decides on its own. The pass runs whether or not a wake-up was lost, which is intentional.
     * It sends at most one REGISTER_WAITER per bucket holding waiting requests, none for a bucket this node owns, so at
     * most {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} per throttled group, and a high-cardinality
     * {@code by=username} or {@code by=role} group is the worst case. The owner handles each one idempotently, and on a
     * still-full bucket its offer stops at the first failed reservation. Package-private for tests.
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
     * Coordinator-side backstop for the waiting requests of one bucket, run by every waiter reconcile pass (see
     * {@link #reconcileWaitingBuckets}). Owner-push is this coordinator's only shared-tier wake-up for a waiting
     * request, and the owner may not have this coordinator registered. A failed or timed-out GRANT drops the waiter, a
     * local grant that found the queue empty can drop a registration that raced it, an owner change can race the
     * re-registration, and a request that parked on a denial the owner could not register, or on an acquire the shared
     * tier could not answer, was never registered at all. Re-registering with the bucket's current owner is idempotent
     * and makes that owner offer any capacity that is already free. So once the owner can register this coordinator, a
     * lost or missing wake-up costs at most one {@link #WAITER_RECONCILE_INTERVAL}, not the owner's {@link #SWEEP_INTERVAL}.
     * <p>
     * A bucket whose group has no {@code shared_limit} is skipped, since only the node tier admits its requests. With
     * an empty ring there is no owner to register with, and no node counts the bucket's {@code shared_limit}, so
     * admission treats it as unset. The node tier's backstop sweep then admits the bucket's requests on free node
     * permits, or releases them untracked without a {@code node_limit} (see
     * {@link WorkloadGroupNodeThrottleService#canWaitIn}). A registration that cannot be confirmed rejects nothing
     * either (see {@link #registerWaiterWithOwner}). The waiting requests stay parked and the next pass tries again.
     * <p>
     * A coordinator that cannot reach a bucket's owner while both stay in the cluster, after a link failure between only
     * those two nodes, keeps that bucket's parked requests, and parks new ones up to the queue limits, until a registration
     * goes through, a grant arrives, or the requests are cancelled, which is accepted. The requests wait rather than fail,
     * bounded by the queue limits and by cancellation (on client disconnect or at the search's
     * {@code cancel_after_time_interval}), and every pass retries the registration, so they resume once the link is back.
     * A scroll page never parks, so none waits this way.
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
     * Coordinator-side waiter registration, or re-registration, with the bucket's current owner. The request queue
     * lives here, so this node tells the owner it still has demand for {@code bucketKey}, and the owner registers it
     * idempotently and offers any free capacity. Called for retained buckets whose owner changed after a ring remap,
     * and by {@link #reconcileRetainedWaiters} on every waiter reconcile pass. The call is asynchronous, and an outcome
     * other than a registration is only logged. A refusal (an owner that has not applied its first cluster state,
     * applied a ring change after this node, has not applied the group's shared tier yet, or cannot resolve or reach
     * this node yet), an RPC that fails or outlasts {@code GRANT_TIMEOUT}, and an owner this node is not connected to
     * all leave the bucket's requests in the queue, and the next pass sends the registration again. There is
     * deliberately no retry timer and no time limit. A parked request leaves the queue only through a grant, a node
     * permit, cancellation of its task, a live configuration change, WLM leaving {@code ENABLED}, or the node tier's
     * backstop sweep once only {@code shared_limit} could admit it and no node can own the bucket or a node that can
     * own one predates request queueing (see {@link WorkloadGroupNodeThrottleService#canWaitIn}).
     */
    void registerWaiterWithOwner(String bucketKey, DiscoveryNode owner) {
        if (isCurrentOwner(bucketKey, owner) == false) {
            return; // superseded by a newer ring before this asynchronous reconciliation ran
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
            // An owner that predates request queueing has no REGISTER_WAITER handler, so send it nothing. While such an
            // owner is in the ring, this node lets no request wait for shared_limit (see ownersSupportQueueing). The
            // node tier's backstop sweep then admits the bucket's requests untracked if only shared_limit could admit
            // them, and any others keep waiting for node permits.
            logger.debug("Cannot register waiter for bucket [{}]: owner [{}] predates request queueing", bucketKey, owner.getId());
            return;
        }
        if (transportService.nodeConnected(owner) == false) {
            logger.debug("Cannot register waiter for bucket [{}]: owner [{}] is not connected", bucketKey, owner.getId());
            return;
        }
        // Off the request hot path like GRANT (see GRANT_TIMEOUT), not the 200ms acquire budget.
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

    // Whether this node's ring still maps bucketKey to owner, so a registration with owner is the one that counts.
    private boolean isCurrentOwner(String bucketKey, DiscoveryNode owner) {
        return Objects.equals(ring.get().ownerFor(bucketKey).orElse(null), owner);
    }

    // Owner side. Registers one coordinator as a waiter, or confirms its registration, and offers any capacity that is
    // already free. Registration alone is not enough, since after an ownership change, after a lost wake-up that the
    // coordinator's periodic reconcile is recovering, or for requests that parked without a registration, no later
    // release may arrive to trigger owner-push. Package-private for tests.
    RegisterWaiterResponse handleRegisterWaiter(RegisterWaiterRequest request) {
        if (isStillOwner(request.bucketKey) == false) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        final int sharedLimit = currentSharedLimit(request.bucketKey);
        if (sharedLimit < 1) {
            return RegisterWaiterResponse.NOT_REGISTERED;
        }
        // This node registers itself without a lookup. Any other coordinator is looked up as on a denial (see
        // registerRemoteWaiterOnDenial), by the exact process its ephemeral id names.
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
        // Offer up to the entire live limit so retained demand can resume without waiting for a release event that may
        // never arrive on this owner. tryAcquire enforces the actual availability, including any old records retained
        // if this same process previously owned and then regained the bucket.
        offerSharedSlots(request.bucketKey, sharedLimit);
        return isStillOwner(request.bucketKey) ? RegisterWaiterResponse.REGISTERED : RegisterWaiterResponse.NOT_REGISTERED;
    }

    // Owner side. Records that a coordinator is waiting on a bucket this node owns. Idempotent (a set). Re-registering
    // an already-known waiter keeps its place in the rotation (LinkedHashSet.add does not reorder an element already
    // present), so re-registration cannot let a coordinator jump ahead, and it marks the coordinator's grant in flight,
    // if any, as registered again (see grantsAwaitingResponse). During topology convergence, stale and replacement
    // incarnations may coexist until the stale one is selected while disconnected, purged with its departed
    // incarnation, or dropped with ownership. Returns NOT_OWNER only if this node does not own the bucket.
    private WaiterRegistration registerWaiter(String bucketKey, DiscoveryNode coordinator) {
        if (isStillOwner(bucketKey) == false) {
            return WaiterRegistration.NOT_OWNER;
        }
        final boolean[] first = new boolean[1];
        waitersByBucket.compute(bucketKey, (k, nodes) -> {
            if (nodes == null) {
                nodes = new LinkedHashSet<>();
                first[0] = true;
            }
            nodes.add(coordinator);
            final PendingGrantKey pendingGrantKey = pendingGrantKey(bucketKey, coordinator);
            if (pendingGrantKey != null) {
                grantsAwaitingResponse.computeIfPresent(pendingGrantKey, (ignored, pendingGrant) -> {
                    pendingGrant.registeredAgain = true;
                    return pendingGrant;
                });
            }
            return nodes;
        });
        // Close the race where ownership moved after the pre-check but before insertion. This post-check cleans up if
        // clusterChanged already pruned before this insertion, and clusterChanged cleans up if it runs afterwards.
        if (isStillOwner(bucketKey) == false) {
            removeWaiter(bucketKey, coordinator);
            return WaiterRegistration.NOT_OWNER;
        }
        return first[0] ? WaiterRegistration.FIRST : WaiterRegistration.ADDED;
    }

    private enum WaiterRegistration {
        // This node does not own the bucket, so nothing was registered.
        NOT_OWNER,
        // The bucket had no waiter, so a slot freed just before may have been offered to nobody (see registerDeniedWaiter).
        FIRST,
        // The bucket already had waiters, this coordinator possibly among them.
        ADDED
    }

    /**
     * Owner-side release. Frees the permit and drives owner-push if a slot really freed. A RELEASE carries no
     * waiter-membership signal, since a grant that admitted nothing is returned by the GRANT's reply (see sendGrant).
     * The offer a freed slot drives can still drop a waiter, as any offer can. Package-private and shared with the
     * transport handler rather than duplicated, so a test can drive it without the two copies drifting apart.
     * <p>
     * The owner decides, not the coordinator. Whether a slot freed depends on whether the remove hit a recorded permit,
     * which the coordinator cannot know, since its release may be speculative (after an acquire failed with a remote
     * error). The ceiling is resolved from this node's cluster state, whose view is the one being enforced. Deciding here
     * means a no-op release never produces a phantom grant, and a release that did free a slot always drives an offer.
     */
    void handleRelease(ReleasePermitRequest request) {
        if (tracker.release(request.bucketKey, request.permitId)) {
            offerSharedSlots(request.bucketKey, 1);
        }
    }

    // Owner side. Drops a coordinator from a bucket's waiter set (a local grant found nothing to admit, it was selected
    // while disconnected, or its registration raced an ownership loss). DiscoveryNode equality uses the ephemeral id,
    // so this removes only the exact process incarnation, never a replacement node that reused the persistent id.
    private void removeWaiter(String bucketKey, DiscoveryNode coordinator) {
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            nodes.remove(coordinator);
            return nodes.isEmpty() ? null : nodes;
        });
    }

    /**
     * The current {@code shared_limit} for a bucket, resolved from the applied cluster state, or
     * {@link WorkloadGroupThrottleSettings#UNSET_LIMIT} if the group is gone, the shared tier is not configured, or this
     * node cannot interpret it (see {@link WorkloadGroupThrottleSettings#sharedLimitOrUnset}). All owner-push paths
     * resolve the live value before reserving capacity, including releases, expiry sweeps, numeric limit increases, and
     * owner-change recovery, and so do the coordinator's waiter registrations. A bucket without a positive limit skips
     * owner-push rather than guessing one.
     */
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
     * Offers a bounded number of newly available shared slots to the coordinators registered with this owner.
     * <p>
     * The caller supplies the event's exact slot budget.
     * <ul>
     *   <li>A permit return offers one. So does a grant's reply that admitted a request and ended its offer's hand-off,
     *       since a bulk offer may have stopped at that waiter's pending marker.</li>
     *   <li>A coordinator purge offers the permits it freed.</li>
     *   <li>A {@code shared_limit} increase offers {@code newLimit - oldLimit} once, from the cluster-change hook.</li>
     *   <li>A task check that finds an expired permit's search finished, or waiting in its coordinator's queue, offers
     *       one. A sweep only starts checks.</li>
     *   <li>An owner answering a waiter registration (REGISTER_WAITER, sent after an owner change and by every waiter
     *       reconcile) may offer up to the live limit, because no later release may trigger a drive. tryAcquire stops
     *       at the capacity actually free, so a full bucket costs one failed reservation.</li>
     *   <li>A denied acquire's registration offers one when it is the bucket's first waiter (see registerDeniedWaiter).</li>
     *   <li>A direct acquire behind waiters offers the slots free under its own limit (see tryAcquireBehindWaiters).</li>
     * </ul>
     * A grant pushed for a denied acquire reserves its one slot outside this method (see pushGrantForDeniedAcquire).
     * Thus normal request completion stays O(one grant), and a direct acquire's offer sends each remote waiter at most
     * one. Only the uncommon events that can find several slots free run a bulk offer. The owner intentionally tracks
     * only waiter membership, not remote queue depth, so a bulk event can speculatively send excess grants to a shallow
     * queue. Their replies report nothing admitted, which returns them. The speculative batch is capped by the maximum
     * possible retained demand represented by the registered coordinators, preventing an extreme configured limit from
     * creating an unbounded message burst.
     */
    private void offerSharedSlots(String bucketKey, int slotsToOffer) {
        // With no registered waiter (always the case for a group without a queue) there is nothing to offer or prune,
        // so skip the ring lookup. Lock-free. A denied acquire's registration that finds no waiter offers again right
        // after registering (registerDeniedWaiter), as does every REGISTER_WAITER (handleRegisterWaiter), so a slot
        // freed before the bucket's first waiter registers is still offered.
        if (waitersByBucket.containsKey(bucketKey) == false) {
            return;
        }
        if (isStillOwner(bucketKey) == false) {
            // Old permit records are allowed to drain or expire after a remap. While this node is the former owner it
            // must never turn one into a new reservation. Prune any late waiter insertion left by an ownership race too.
            waitersByBucket.remove(bucketKey);
            return;
        }
        if (slotsToOffer <= 0) {
            return;
        }

        final int initialWaiterCount = waiterCount(bucketKey);
        if (initialWaiterCount == 0) {
            return;
        }
        // Every coordinator can retain at most MAX_GROUP_QUEUE_DEPTH requests for this group, across all buckets.
        // Multiplying by registered coordinators is therefore a conservative upper bound for this bucket's demand.
        final long maximumRepresentedDemand = (long) initialWaiterCount * WorkloadGroupQueueSettings.MAX_GROUP_QUEUE_DEPTH;
        final int offerBudget = (int) Math.min((long) slotsToOffer, Math.min(maximumRepresentedDemand, Integer.MAX_VALUE));

        // A cap on the loop's passes, so registrations that keep arriving cannot keep it running. Each pass hands a
        // reserved slot to a waiter, which spends the budget, or drops at least one waiter (a local one with nothing
        // retained, a disconnected one, or all of them once ownership moved), or ends the loop. So without
        // registrations during the loop, it ends within offerBudget passes plus one for each waiter present at the
        // start. The cap allows one more pass for each of those waiters, plus 8, so that even a bucket with few waiters
        // leaves room for a few coordinators that register while the loop runs. A dropped local waiter can register
        // again at once, since this node's own requests keep arriving. Reaching the cap only ends this offer early, and
        // the next release, expiry check or waiter registration offers what is still free.
        final long maxAttempts = Math.max(1L, (long) offerBudget + (long) initialWaiterCount * 2L + 8L);
        int offered = 0;
        for (long attempt = 0; attempt < maxAttempts && offered < offerBudget; attempt++) {
            final PendingGrantSelection selection = pickEligibleWaiter(bucketKey);
            if (selection == null) {
                return; // no waiters, or every remote waiter already has an unacknowledged grant
            }
            final DiscoveryNode target = selection.coordinator;
            // Re-read the live limit for each speculative reservation. Bulk offers are uncommon, and this O(1)
            // cluster-state map lookup prevents an overlapping limit decrease from continuing to reserve against the
            // stale, higher ceiling that originally triggered the batch.
            final int sharedLimit = currentSharedLimit(bucketKey);
            if (sharedLimit < 1) {
                clearPendingGrant(selection);
                // No grant can follow while the group is gone or has no shared tier, so drop the bucket's waiters. That also
                // drops a coordinator that registered on a denial after the cluster-change cleanup ran, because it had not
                // applied the change yet (see scheduleWaiterRemovalForLostSharedTiers). The limit is read again under the
                // bucket's map lock, as that cleanup does, so a waiter registered against a restored tier stays. If this
                // owner applies a new shared tier later than a coordinator, it drops that coordinator's registration here
                // too, and the coordinator's waiter reconcile registers it again once this owner has applied the tier.
                waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> currentSharedLimit(k) < 1 ? null : nodes);
                return;
            }
            final String reservedPermitId = permitId();
            // Reserve the freed slot so a concurrent acquire cannot take it before the grant lands, recorded against
            // the target coordinator so its purge covers the reservation too. If the bucket is at its limit again (a
            // racing acquire beat us), stop rather than over-grant. The pick did not rotate the waiter, so it keeps its
            // place at the head and the next freed slot goes to it.
            // The owner does not know yet which retained request the grant will admit, so the reservation names the
            // RESERVATION_TASK_ID placeholder until the grant's outcome re-keys it to the admitted task
            // (consumeGrantLocal for a local waiter, the GRANT's reply for a remote one, see sendGrant) or releases it.
            // From then on its expiry checks renew it while the admitted search runs, like any directly acquired permit.
            if (tracker.tryAcquire(
                new AcquirePermitRequest(
                    bucketKey,
                    sharedLimit,
                    reservedPermitId,
                    PERMIT_TTL_NANOS,
                    target.getEphemeralId(),
                    RESERVATION_TASK_ID,
                    false
                )
            ) == false) {
                clearPendingGrant(selection);
                return;
            }
            if (fenceIfOwnershipLost(bucketKey, reservedPermitId)) {
                // Ownership moved between the fence at method entry and the reservation, which has been reclaimed rather
                // than handed to either a local or remote coordinator as a fresh former-owner permit.
                clearPendingGrant(selection);
                waitersByBucket.remove(bucketKey);
                return;
            }
            // The turn is used only once a slot is reserved, so move the waiter to the tail now (it stays registered).
            // A failed reservation above leaves it at the head, so the next freed slot still goes to it. Accepted: two
            // offers running at once can both pick a local head waiter, which carries no pending marker. The second
            // one's grant then admits its next retained request, or finds none and moves on to the next waiter.
            waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
                if (nodes.remove(target)) {
                    nodes.add(target);
                }
                return nodes.isEmpty() ? null : nodes;
            });
            if (selection.pendingGrantKey == null) {
                final LocalGrantResult result = consumeGrantLocal(bucketKey, reservedPermitId, target);
                if (result == LocalGrantResult.STOP) {
                    return;
                }
                if (result == LocalGrantResult.ADMITTED) {
                    offered++;
                }
                // NO_DEMAND released the reservation and removed this waiter, so retry the same event slot elsewhere.
            } else if (transportService.nodeConnected(target) == false) {
                // The waiter is disconnected. Drop it, return the reserved slot, and loop to the next waiter, here in
                // the bounded loop rather than by recursing through sendGrant.
                removeWaiter(bucketKey, target);
                clearPendingGrant(selection);
                tracker.release(bucketKey, reservedPermitId);
            } else {
                // pickEligibleWaiter installed this coordinator/bucket's transient pending marker before the reservation. A
                // concurrent capacity event therefore skips this waiter until the response resolves.
                if (sendGrant(target, bucketKey, reservedPermitId, selection)) {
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

    // Owner side. Consumes a grant for a local waiter without a network hop. The explicit result distinguishes a real
    // admission (consume one event slot) from an empty queue (release and retry that slot elsewhere) and an unexpected
    // dispatch failure (stop, because retrying could poll and drop more requests). An admission re-keys the reservation
    // to the admitted task in place, as a remote GRANT's reply does (see sendGrant).
    //
    // Recursion safety. An admission hands over a permit whose close() drives owner-push again, but close() runs later,
    // when the request completes, so that drive is not re-entrant. When nothing is admitted, the reserved permit is
    // released directly rather than by closing that permit, so the caller's bounded loop advances without recursion.
    private LocalGrantResult consumeGrantLocal(String bucketKey, String reservedPermitId, DiscoveryNode self) {
        final OptionalLong admitted;
        try {
            admitted = queueService.admitWithPermit(bucketKey, releaseLocal(bucketKey, reservedPermitId));
        } catch (Exception e) {
            // A throw means dispatch is unavailable (typically executor shutdown). Release the reserved slot and stop
            // the loop without a retry. The queue polls the head request before its dispatch can throw, so a retry
            // against the still-registered waiter would poll and drop a further request on every iteration during a
            // dispatch outage. The waiter stays registered, and a later release drives it again.
            logger.debug("Queue grant admit failed for bucket [" + bucketKey + "]", e);
            tracker.release(bucketKey, reservedPermitId);
            return LocalGrantResult.STOP;
        }
        if (admitted.isEmpty()) {
            // The queue does not close the permit when it admits nothing, so release the reserved permit directly and this
            // loop reuses the slot. Closing the permit instead would re-drive owner-push inline.
            tracker.release(bucketKey, reservedPermitId);
            removeWaiter(bucketKey, self); // this coordinator retains nothing for the bucket
            return LocalGrantResult.NO_DEMAND;
        }
        // The admitted search may already have finished and released the reservation, and the re-key never re-creates it.
        tracker.rekeyTask(bucketKey, reservedPermitId, RESERVATION_TASK_ID, admitted.getAsLong());
        return LocalGrantResult.ADMITTED;
    }

    // Current number of coordinators waiting on a bucket (0 if none). Reads the size under the map's per-key remapping
    // lock (returning the set unchanged), since the LinkedHashSet is not safe to size concurrently with a rotate/add.
    int waiterCount(String bucketKey) {
        final int[] count = new int[1];
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            count[0] = nodes.size();
            return nodes;
        });
        return count[0];
    }

    // Owner side. Picks the first eligible waiter, and installs the pending marker for a remote one, without rotating.
    // offerSharedSlots rotates the waiter once a slot is reserved for it, so a failed reservation does not cost the
    // head waiter its turn. A local waiter is always eligible because it is consumed synchronously. A remote waiter is
    // eligible only if this method can atomically install its transient "grant awaiting response" marker. Thus
    // concurrent capacity events and one bulk event cannot send two unacknowledged grants to the same coordinator and
    // bucket. Re-registration while a grant is pending preserves membership but does not clear the marker.
    private PendingGrantSelection pickEligibleWaiter(String bucketKey) {
        final PendingGrantSelection[] picked = new PendingGrantSelection[1];
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            final DiscoveryNode localNode = clusterService.localNode();
            for (DiscoveryNode candidate : nodes) {
                if (candidate.equals(localNode)) {
                    picked[0] = new PendingGrantSelection(candidate, null, null);
                    break;
                }
                final PendingGrantKey pendingGrantKey = pendingGrantKey(bucketKey, candidate);
                final PendingGrant pendingGrant = new PendingGrant();
                if (grantsAwaitingResponse.putIfAbsent(pendingGrantKey, pendingGrant) == null) {
                    picked[0] = new PendingGrantSelection(candidate, pendingGrantKey, pendingGrant);
                    break;
                }
            }
            return nodes;
        });
        return picked[0];
    }

    private PendingGrantKey pendingGrantKey(String bucketKey, DiscoveryNode coordinator) {
        if (coordinator.equals(clusterService.localNode())) {
            return null;
        }
        return new PendingGrantKey(bucketKey, coordinator.getEphemeralId());
    }

    private void clearPendingGrant(PendingGrantSelection selection) {
        if (selection.pendingGrantKey != null) {
            grantsAwaitingResponse.remove(selection.pendingGrantKey, selection.pendingGrant);
        }
    }

    /**
     * Ends a remote hand-off whose grant admitted nothing this owner learned of (its reply reported no admitted
     * request, or it failed or timed out). First the coordinator is deregistered, unless it registered again while the
     * grant was in flight. This is atomic against waiter registration for the same bucket, since selection and
     * registration use the same {@code waitersByBucket.compute*} lock, so no capacity event can select the coordinator
     * between clearing its pending marker and removing its unchanged registration. Only then is the reservation
     * released, so an unchanged registration cannot be offered the slot it frees. The release is by exact permit id
     * even if an ownership change already cleared the marker. The id cannot affect a newer hand-off, and reclaiming it
     * avoids carrying an old reservation until TTL if this node later becomes the bucket owner again. A slot that freed
     * is offered to the next waiter. A grant without a pending marker leaves waiter membership alone.
     */
    private void reclaimUnusedGrant(String bucketKey, PendingGrantSelection selection, String reservedPermitId) {
        if (selection.pendingGrantKey != null) {
            waitersByBucket.compute(bucketKey, (k, nodes) -> {
                if (grantsAwaitingResponse.remove(selection.pendingGrantKey, selection.pendingGrant) == false) {
                    return nodes; // ownership loss or another terminal callback already resolved it
                }
                if (selection.pendingGrant.registeredAgain == false && nodes != null) {
                    nodes.remove(selection.coordinator);
                }
                return nodes == null || nodes.isEmpty() ? null : nodes;
            });
        }
        if (tracker.release(bucketKey, reservedPermitId)) {
            offerSharedSlots(bucketKey, 1);
        }
    }

    // Owner side. Pushes one reserved permit to a waiting coordinator. An offer has installed the selection's pending
    // marker, which remains until a transport terminal callback resolves it or ownership cleanup removes it. A grant
    // for a denied acquire has none (see pushGrantForDeniedAcquire). The reply names the task the grant admitted, which
    // the reservation is re-keyed to, or none, which returns the reservation. Returns whether the asynchronous hand-off started.
    private boolean sendGrant(DiscoveryNode coordinator, String bucketKey, String reservedPermitId, PendingGrantSelection selection) {
        // Ownership may have changed after the permit was reserved. Reclaim it locally and stop. The coordinator-side
        // cluster-change hook registers retained demand with the new owner.
        if (isStillOwner(bucketKey) == false) {
            tracker.release(bucketKey, reservedPermitId);
            clearPendingGrant(selection);
            waitersByBucket.remove(bucketKey);
            return false;
        }
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(GRANT_TIMEOUT).build();
        transportService.sendRequest(
            coordinator,
            GRANT_ACTION_NAME,
            new GrantPermitRequest(bucketKey, reservedPermitId),
            options,
            new TransportResponseHandler<GrantPermitResponse>() {
                @Override
                public GrantPermitResponse read(StreamInput in) throws IOException {
                    return new GrantPermitResponse(in);
                }

                @Override
                public void handleResponse(GrantPermitResponse response) {
                    if (response.admittedTaskId.isEmpty()) {
                        // The coordinator had no request to admit. Return the reservation, and for a grant an offer sent,
                        // drop the waiter unless it registered again while this grant was in flight.
                        reclaimUnusedGrant(bucketKey, selection, reservedPermitId);
                        return;
                    }
                    // Re-key the reservation to the admitted search, so its expiry checks renew it while that search
                    // runs, and only then clear the marker that ends the hand-off. A release that overtook this reply
                    // already removed the record, and the re-key never re-creates it. A check pending on the
                    // placeholder is fenced by the record's identity. The re-key is done even if an ownership change
                    // cleared the marker, since the record still counts a running search.
                    tracker.rekeyTask(bucketKey, reservedPermitId, RESERVATION_TASK_ID, response.admittedTaskId.getAsLong());
                    if (selection.pendingGrantKey != null
                        && grantsAwaitingResponse.remove(selection.pendingGrantKey, selection.pendingGrant)) {
                        // A bulk capacity event may have stopped because this was the only waiter and it was pending.
                        // Continue one slot at a time, and tracker.tryAcquire keeps this within the live limit.
                        offerSharedSlots(bucketKey, 1);
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    // No GRANT retry, since delivery is ambiguous after a failure or timeout. The hand-off ends as if
                    // the coordinator had admitted nothing. A registration that arrived while this grant was pending is
                    // kept as evidence that the coordinator is responsive again.
                    // Accepted: if the coordinator did admit a request with this grant (its reply was lost, or slower
                    // than GRANT_TIMEOUT), the reservation is reclaimed anyway and never re-keyed. That search then
                    // runs uncounted until it finishes, and its later release is a no-op, so at most one search runs
                    // beyond shared_limit per lost reply. This is rare, since the coordinator replies right after one
                    // in-memory queue poll.
                    logger.debug(
                        "Shared throttle grant to [{}] for bucket [{}] failed; resolving waiter and reclaiming",
                        coordinator.getId(),
                        bucketKey
                    );
                    reclaimUnusedGrant(bucketKey, selection, reservedPermitId);
                }

                @Override
                public String executor() {
                    return ThreadPool.Names.SAME;
                }
            }
        );
        return true;
    }

    // Coordinator side. A grant arrived. Hand the reserved permit to the queue service to admit one retained request,
    // and answer with that request's task id, which the owner re-keys the reservation to. Answer with none when there
    // is no request or dispatch failed. The issuing owner then reclaims the reservation, and for a grant an offer sent
    // deregisters this coordinator unless it registered again while the grant was in flight. Either way the reply goes
    // to the owner that issued the grant, even if this node's ring has moved the bucket since. Runs on the transport
    // thread, where the queue only polls its head under a short lock and completes the admitted request's listener on
    // an executor. Package-private for tests.
    GrantPermitResponse handleGrant(GrantPermitRequest request) {
        // The permit handed to an admitted request releases the reserved permit on completion, which drives owner-push
        // again at the owner. An admitted coordinator stays a waiter, since it may retain more requests.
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

    // A Releasable for a consumed grant. It releases to the owner that this coordinator's ring named when the grant was
    // received, locally if that is this node and otherwise by a RELEASE RPC. A grant that admitted nothing is never
    // released this way, since its reply returns it.
    // Accepted: that release deliberately does not go to the node that issued the grant, which the grant does not name.
    // If this coordinator's ring had already moved the bucket by then, the release is a no-op on that node, and the
    // issuing owner frees the slot at its expiry check, once the admitted search its reservation was re-keyed to is
    // gone. Until then that owner counts the slot, for up to PERMIT_TTL, which only affects requests still routed to it,
    // during the membership apply window or if the bucket returns to it. A ring change after the grant arrived does not
    // redirect the release.
    private Releasable reservedPermit(DiscoveryNode owner, String bucketKey, String permitId) {
        if (owner == null) {
            return () -> {}; // ring empty, so the re-keyed reservation's expiry check reclaims it once its search ends
        }
        if (owner.equals(clusterService.localNode())) {
            return releaseLocal(bucketKey, permitId);
        }
        return releaseRemote(owner, bucketKey, permitId);
    }

    // The number of remote coordinator incarnations with an unacknowledged GRANT sent by an offer. Visible for tests.
    int pendingGrantCount(String bucketKey) {
        int count = 0;
        for (PendingGrantKey key : grantsAwaitingResponse.keySet()) {
            if (key.bucketKey.equals(bucketKey)) {
                count++;
            }
        }
        return count;
    }

    private static final class PendingGrant {
        // Accessed only while holding the corresponding waitersByBucket.compute* lock.
        private boolean registeredAgain;
    }

    // The pending marker fields are null for a local waiter and for a grant pushed for a denied acquire.
    private record PendingGrantSelection(DiscoveryNode coordinator, @Nullable PendingGrantKey pendingGrantKey,
        @Nullable PendingGrant pendingGrant) {
    }

    private record PendingGrantKey(String bucketKey, String coordinatorEphemeralId) {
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
     * {@code owner -> coord}: which of these coordinator tasks are still active, meaning registered and not waiting in
     * the coordinator's queue (see {@link #checkTasks}). Task ids only, at most {@link #MAX_TASKS_PER_CHECK}, so the
     * coordinator performs map lookups without constructing task information.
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

    /**
     * {@code coord -> owner}: whether each task is still active (registered, and not waiting in the coordinator's queue),
     * in request order.
     */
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
        // The coordinator's ephemeral id, naming the exact process the owner purges on its removal, checks the task
        // with, and registers as a waiter on a denial.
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
     * whether a denial registered the asking coordinator for owner-push ({@code registered}).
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
         * Owner-push contract on a denial. {@code true} means "I have you in this bucket's waiter set and I will push a
         * grant when a slot frees", and {@code false} means "I could not register you, so no grant follows from this
         * denial". A coordinator that retained the request parks it either way, and after {@code false} its backstop
         * pass registers the coordinator with the owner (REGISTER_WAITER). Meaningful only when the acquire set
         * {@code wants_queue}. Added after 3.10, so a missing key reads as {@code false}.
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

    /**
     * {@code coord -> owner}: fire-and-forget, drop a previously granted permit. The bucket's shared limit is
     * deliberately not on the wire, since the owner resolves it from its own cluster state. A release carries no
     * waiter-membership signal, because a grant that admitted nothing is returned by the GRANT's reply instead (see
     * {@link GrantPermitResponse}).
     */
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
     * {@code coord -> owner}. Register this coordinator as a waiter for a bucket where it retains demand. Sent after the
     * bucket's ring owner changes and periodically by the coordinator's waiter reconcile. The owner looks the coordinator
     * up by its ephemeral id in its own applied membership, registers that exact process idempotently, and immediately
     * tries to use any free shared capacity.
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
     * {@code owner -> coord}. A reserved shared permit for a bucket the coordinator is waiting on. It carries no limit,
     * since the coordinator needs none, and the owner resolves its live limit from its own cluster state when the
     * permit is released or returned.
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
     * {@code coord -> owner}: the outcome of a grant. Either the coordinator task the grant admitted, which the owner
     * re-keys the reservation to so its expiry checks follow that search, or none, when the coordinator had no request to
     * admit. The owner then reclaims the reservation, and for a grant an offer sent deregisters the waiter unless it
     * registered again meanwhile.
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
