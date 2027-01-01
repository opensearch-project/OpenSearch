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
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.Randomness;
import org.opensearch.common.UUIDs;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.RemoteTransportException;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;
import org.opensearch.wlm.SharedThrottleTracker.ExpiredPermit;
import org.opensearch.wlm.SharedThrottleTracker.OwnerView;
import org.opensearch.wlm.SharedThrottleTracker.TicketAnswer;
import org.opensearch.wlm.SharedThrottleTracker.TicketHolder;
import org.opensearch.wlm.SharedThrottleTracker.TicketOutcome;
import org.opensearch.wlm.WorkloadGroupQueue.JoinResult;
import org.opensearch.wlm.WorkloadGroupQueue.QueuedRequest;
import org.opensearch.wlm.WorkloadGroupQueue.WaitingTransition;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.opensearch.wlm.WorkloadGroupThrottleSettings.isSharedTierActive;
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
 * Fail-closed: if the owner gives no answer (timeout, disconnect, missing handler), the caller is told the shared tier
 * is unavailable ({@link #isUnavailable}) and parks the request if it may wait in its group's queue and there is room,
 * or rejects it (MONITOR still admits), so {@code shared_limit} is never silently exceeded. With no eligible
 * owner at all ({@link #hasEligibleOwner}), no node counts {@code shared_limit}, so {@link WorkloadGroupService}
 * treats it as unset instead.
 * <p>
 * <b>Probes and tickets.</b> A request's own acquire is a probe. The owner grants it only if the bucket has room under
 * the request's limit and no ticket waits there, and its permit belongs to that request's search. A request that waits
 * for this tier ({@link #acquireOrPark}) is served by tickets. A ticket is an acquire the owner holds until it can grant
 * it, sent by a coordinator for a bucket's waiting requests, at most {@link #ticketWindow} per bucket. The owner keeps
 * the tickets in a FIFO beside the bucket's permits and grants its head whenever a slot frees, inside the step that
 * freed it, so no grant passes a waiting ticket. A ticket's grant admits the coordinator's oldest retained request of
 * the bucket, and its permit is checked by permit id. The owner holds a ticket at most the hold deadline, then answers
 * it expired and keeps its place for {@link #REATTACH_GRACE}, and the coordinator sends it again with the same permit id
 * to keep that place. While a bucket has waiting requests and an outstanding ticket, a new request waits behind them
 * without asking the owner. From a ticket granted without waiting, which shows the owner has room, until a later ticket
 * outcome or a denied probe shows it full again, new requests ask the owner instead.
 * <p>
 * <b>Release ordering.</b> A probe's release is sent after the owner's answer, or after a transport failure to an owner
 * known to keep tombstones. A ticket's release is sent after its answer or an error reply, and to an owner known to keep
 * tombstones also after its transport timeout, another transport failure, or a ring change that moved its bucket to
 * another owner. An owner that finds no permit for a release tombstones its id, so an acquire that its own release
 * overtook is refused rather than recorded with nobody to release it. A permit whose release never arrives is purged
 * when its coordinator leaves the cluster. At TTL expiry, the owner checks the coordinator. Active searches renew their
 * permits, finished searches free their slots, and a failed check extends the permit briefly. A ticket's permit is first
 * checked {@link #TICKET_FIRST_CHECK} after its grant, so a grant that never reached its coordinator frees its slot
 * then, while the owner can reach the coordinator.
 * <p>
 * <b>Maintenance.</b> Every maintenance interval the owner settles its tickets (deadlines, departed coordinators, lost
 * ownership, buckets that can no longer queue, a raised limit), and the coordinator tops up its tickets, retries deferred
 * releases and prunes idle ticket windows. So a workload group change applies within one interval. Requests wait for this
 * tier only while every node that can own a bucket supports queueing ({@link #ownersSupportQueueing}), and an owner holds
 * tickets only while its own ring says the same.
 */
@ExperimentalApi
public class WorkloadGroupSharedThrottleService implements ClusterStateListener {

    static final String ACQUIRE_ACTION_NAME = "internal:wlm/throttle/shared/acquire";
    static final String RELEASE_ACTION_NAME = "internal:wlm/throttle/shared/release";
    static final String CHECK_TASKS_ACTION_NAME = "internal:wlm/throttle/shared/check_tasks";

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
    // connection) keeps the handler registered. A grant later than this is freed by the release that the timeout defers
    // for an owner known to keep tombstones (see deferRelease), and otherwise by the coordinator purge or an expiry check
    // (see PERMIT_TTL_NANOS).
    static final TimeValue ACQUIRE_REPLY_BACKSTOP = TimeValue.timeValueSeconds(30);
    // Timeout for the fire-and-forget RELEASE. Nothing waits on it and expiry checks are the backstop, so it is long, but
    // bounded so a half-open connection cannot pin the response handler. Accepted as rare. An owner stalled longer than
    // these 30s windows while still a member makes TransportService log a late-response WARN per send of a pending acquire
    // or release when it recovers, and a deferred release is sent again about every RELEASE_TIMEOUT until the tombstone
    // TTL. An acquire it grants then has no handler left to release it, so a deferred release frees it if the owner keeps
    // tombstones, and otherwise an expiry check does (see PERMIT_TTL_NANOS). Fault detection normally removes an owner
    // stalled that long, moving its buckets, rather than adding a per-owner fast-fail.
    static final TimeValue RELEASE_TIMEOUT = TimeValue.timeValueSeconds(30);
    // Only expired permits trigger task checks. Short searches add no task lookup, renewal message, or scheduled timer.
    // A checked permit stays counted until its task is confirmed finished or waiting in its coordinator's queue (see
    // checkTasks). An active task renews it for another TTL. So an expiry check frees a permit whose release is lost, a
    // ticket's at its first check (see TICKET_FIRST_CHECK) and a probe's once a check finds its search ended, which is the
    // search's whole run if another path admitted that search.
    static final long PERMIT_TTL_NANOS = TimeValue.timeValueMinutes(5).nanos();
    // A full bucket also detects expired permits during admission, without waiting for the periodic sweep. That covers
    // every probe on a full bucket and every ticket that waits in one, and the maintenance settle scans a bucket with
    // waiting tickets once its earliest permit expired. So a lost permit in a bucket with waiting tickets is found about
    // one second after its TTL, and its task check pops a ticket into the freed slot. The sweep covers buckets that see
    // none of these, where TTL + SWEEP_INTERVAL only bounds how long a leaked permit stays counted.
    static final TimeValue SWEEP_INTERVAL = TimeValue.timeValueMinutes(5);
    static final TimeValue CHECK_TIMEOUT = TimeValue.timeValueSeconds(5);
    // Failed checks renew for this shorter TTL; the existing admission and sweep paths trigger the next check.
    // Intentional: repeated failures can keep permits counted indefinitely while the coordinator remains in membership,
    // preserving accounting for potentially active searches at the cost of extra 429s. A successful check resolves
    // liveness; node removal purges the coordinator's permits.
    static final TimeValue FAILED_CHECK_TTL = TimeValue.timeValueSeconds(30);
    static final int MAX_TASKS_PER_CHECK = 500;
    // Cap on expired permits waiting for a check. It holds permits that outlived their TTL and every ticket permit still
    // recorded at its first check (TICKET_FIRST_CHECK), so a burst of ticket grants into a large bucket can fill it. An
    // overflowing permit is treated like a failed check, extended by FAILED_CHECK_TTL and checked again by a later scan.
    static final int MAX_QUEUED_CHECKS = 1_000;

    // Tickets, the acquires an owner holds for a coordinator's waiting requests.
    //
    // How long an owner holds a ticket before it answers it expired. A long wait costs one expired answer and one re-attach
    // per deadline, and the ticket keeps its place. The owner shortens each deadline by a random amount of up to 2s of
    // these 25s, so expiry waves do not repeat in lockstep.
    static final TimeValue HOLD_DEADLINE = TimeValue.timeValueSeconds(25);
    // A ticket's transport timeout, and the hold_timeout_ms it carries. At least twice HOLD_DEADLINE, so the expired answer
    // of a late maintenance pass, or of an owner that stalled for seconds, still arrives first and the ticket keeps its
    // place. It is only the backstop for an owner that stopped answering.
    static final TimeValue HOLD_REPLY_TIMEOUT = TimeValue.timeValueSeconds(60);
    // How long an expired ticket keeps its FIFO place for its re-attach. It covers the round trip and a short pause.
    static final TimeValue REATTACH_GRACE = TimeValue.timeValueSeconds(5);
    // How long a tombstone lasts, twice HOLD_REPLY_TIMEOUT, so it outlives an acquire that its own release overtook. An
    // owner applies a hold_timeout_ms of at most half of it (see MAX_HOLD_TIMEOUT_MILLIS).
    static final TimeValue TOMBSTONE_TTL = TimeValue.timeValueSeconds(120);
    // Period of the owner's settle and of the coordinator's retries of deferred releases and ticket top-up. A lost ticket
    // refill costs about one interval, and a pass with nothing to settle, retry or top up is an in-memory scan.
    static final TimeValue MAINTENANCE_INTERVAL = TimeValue.timeValueSeconds(1);
    // Overrides MAINTENANCE_INTERVAL for tests. Deliberately not registered, like ACQUIRE_TIMEOUT_SETTING.
    static final Setting<TimeValue> MAINTENANCE_INTERVAL_SETTING = Setting.timeSetting(
        "wlm.workload_group.throttle.shared_maintenance_interval",
        MAINTENANCE_INTERVAL,
        Setting.Property.NodeScope
    );
    // How soon after its grant a ticket's permit is first checked by permit id, so a grant that never reached its
    // coordinator frees its slot about a minute later. An admitted permit then renews for its full TTL. The hold reply
    // timeout is at most this, so a grant still in flight at the first check finds its handler gone. Accepted. While the
    // owner cannot reach the coordinator, each failed check extends the permit, so at a shared_limit of 1 a partition
    // between the two idles the bucket until the link heals or the coordinator leaves.
    static final TimeValue TICKET_FIRST_CHECK = TimeValue.timeValueSeconds(60);
    // After a ticket refusal or failure, a window waits min(RETRY_BACKOFF_CAP, RETRY_BACKOFF_BASE x 2^(failures - 1)),
    // scaled by a random 0.5-1.0, before it sends a new ticket. A grant of one of its tickets whose admission did not throw,
    // or the re-home of a ring change that moves the bucket, ends it early and resets the doubling. An event that refuses
    // several tickets of a window counts once, since a refusal during the backoff counts nothing. A new owner that has not
    // applied the ring change yet refuses the re-homed tickets, which backs the window off again (see abandonTicketsNotAt).
    static final TimeValue RETRY_BACKOFF_BASE = TimeValue.timeValueSeconds(1);
    static final TimeValue RETRY_BACKOFF_CAP = TimeValue.timeValueSeconds(5);
    // The most a coordinator waits after its own ring change before it sends fresh tickets to the new owners, so the
    // coordinators that applied one change do not all send theirs at the same instant.
    static final TimeValue RESEND_JITTER = TimeValue.timeValueMillis(100);
    // A coordinator keeps min(k, waiting requests) tickets outstanding per bucket, where k is a quarter of the bucket's
    // shared_limit, at least 1 and at most this (see ticketWindow). A paused coordinator idles at most k popped slots per
    // bucket, so k stays a quarter of the limit, and the cap bounds the held tasks per coordinator and hot bucket while a
    // deep backlog still drains k per round trip. Accepted. Under saturation a coordinator nearer the owner, above all the
    // owner itself, whose tickets and probes need no network hop, gets a larger share of a busy bucket than a distant one.
    static final int MAX_TICKETS_PER_BUCKET = 4;
    // Attached tickets an owner holds per bucket and coordinator incarnation, twice MAX_TICKETS_PER_BUCKET. The headroom
    // covers re-sends after a timeout and a ring flap's old tickets that are still being released, not a larger k, which
    // never exceeds MAX_TICKETS_PER_BUCKET. An owner denies holds past this cap, so a later build that raises k past 4 may
    // use it only with owners known to accept more, which a Version check cannot show for builds of one version.
    static final int MAX_HELD_PER_COORDINATOR = 8;
    // Tombstones per bucket, beyond which the oldest is evicted, which bounds their memory per bucket. An acquire that
    // outlives its tombstone is freed by an expiry check (see PERMIT_TTL_NANOS).
    static final int MAX_TOMBSTONES = 1_000;
    // Deferred releases per coordinator, which bounds their memory. Overflow is dropped, and an expiry check frees its
    // permit (see PERMIT_TTL_NANOS).
    static final int MAX_PENDING_RELEASES = 10_000;
    // hold_timeout_ms of a hold that does not carry it.
    static final long DEFAULT_HOLD_TIMEOUT_MILLIS = 30_000L;
    // The largest hold_timeout_ms an owner applies, half of TOMBSTONE_TTL, so a tombstone outlives every requester timeout.
    static final long MAX_HOLD_TIMEOUT_MILLIS = TOMBSTONE_TTL.millis() / 2;

    /**
     * Every timing of tickets, so tests can shrink them. {@link #DEFAULT} holds the production values above.
     *
     * @param acquireTimeout      the probe's timer, see {@link #ACQUIRE_TIMEOUT}
     * @param holdDeadline        see {@link #HOLD_DEADLINE}
     * @param holdReplyTimeout    see {@link #HOLD_REPLY_TIMEOUT}
     * @param reattachGrace       see {@link #REATTACH_GRACE}
     * @param tombstoneTtl        see {@link #TOMBSTONE_TTL}
     * @param maintenanceInterval see {@link #MAINTENANCE_INTERVAL}
     * @param retryBackoffBase    see {@link #RETRY_BACKOFF_BASE}
     * @param retryBackoffCap     see {@link #RETRY_BACKOFF_CAP}
     * @param resendJitter        see {@link #RESEND_JITTER}
     */
    record Timings(TimeValue acquireTimeout, TimeValue holdDeadline, TimeValue holdReplyTimeout, TimeValue reattachGrace,
        TimeValue tombstoneTtl, TimeValue maintenanceInterval, TimeValue retryBackoffBase, TimeValue retryBackoffCap,
        TimeValue resendJitter) {
        static final Timings DEFAULT = of(ACQUIRE_TIMEOUT, HOLD_DEADLINE, MAINTENANCE_INTERVAL);

        // An owner's deadline ends at least two maintenance passes plus this long before its requester's timeout.
        private static final long DEADLINE_MARGIN_SLACK_NANOS = TimeValue.timeValueSeconds(1).nanos();

        Timings {
            for (TimeValue timing : List.of(
                acquireTimeout,
                holdDeadline,
                holdReplyTimeout,
                reattachGrace,
                tombstoneTtl,
                maintenanceInterval,
                retryBackoffBase,
                retryBackoffCap
            )) {
                if (timing.nanos() <= 0) {
                    throw new IllegalArgumentException("shared throttle timings must be positive, got " + timing);
                }
            }
            if (resendJitter.nanos() < 0) {
                throw new IllegalArgumentException("the ticket resend jitter must not be negative, got " + resendJitter);
            }
            // The owner's expired answer must reach the requester before its timeout, or the ticket loses its place.
            if (holdReplyTimeout.nanos() < 2 * holdDeadline.nanos()) {
                throw new IllegalArgumentException(
                    "the hold reply timeout [" + holdReplyTimeout + "] must be at least twice the hold deadline [" + holdDeadline + "]"
                );
            }
            // A tombstone must outlive an acquire that its own release overtook.
            if (tombstoneTtl.nanos() < 2 * holdReplyTimeout.nanos()) {
                throw new IllegalArgumentException(
                    "the tombstone TTL [" + tombstoneTtl + "] must be at least twice the hold reply timeout [" + holdReplyTimeout + "]"
                );
            }
            // A popped grant still in flight at its permit's first check must find its handler timed out, or it could admit
            // a search whose permit that check already freed.
            if (holdReplyTimeout.nanos() > TICKET_FIRST_CHECK.nanos()) {
                throw new IllegalArgumentException(
                    "the hold reply timeout [" + holdReplyTimeout + "] must not exceed the ticket first check [" + TICKET_FIRST_CHECK + "]"
                );
            }
            if (retryBackoffCap.nanos() < retryBackoffBase.nanos()) {
                throw new IllegalArgumentException(
                    "the retry backoff cap [" + retryBackoffCap + "] must not be below its base [" + retryBackoffBase + "]"
                );
            }
        }

        /** The production values, except the acquire timeout, the hold deadline and the maintenance interval, which tests choose. */
        static Timings of(TimeValue acquireTimeout, TimeValue holdDeadline, TimeValue maintenanceInterval) {
            return new Timings(
                acquireTimeout,
                holdDeadline,
                HOLD_REPLY_TIMEOUT,
                REATTACH_GRACE,
                TOMBSTONE_TTL,
                maintenanceInterval,
                RETRY_BACKOFF_BASE,
                RETRY_BACKOFF_CAP,
                RESEND_JITTER
            );
        }

        /** The most an owner shortens a hold deadline by, 2s of the default 25s, so a shorter deadline gets less. */
        long holdJitterBoundNanos() {
            return holdDeadline.nanos() * 2 / 25;
        }

        /** The owner's bounds for tickets and tombstones. */
        SharedThrottleTracker.Limits trackerLimits() {
            return new SharedThrottleTracker.Limits(
                holdDeadline.nanos(),
                2 * maintenanceInterval.nanos() + DEADLINE_MARGIN_SLACK_NANOS,
                reattachGrace.nanos(),
                tombstoneTtl.nanos(),
                TICKET_FIRST_CHECK.nanos(),
                MAX_HELD_PER_COORDINATOR,
                MAX_TOMBSTONES
            );
        }
    }

    private static final Logger logger = LogManager.getLogger(WorkloadGroupSharedThrottleService.class);

    // A RELEASE that was never deferred, see sendRelease.
    private static final long NOT_DEFERRED = Long.MIN_VALUE;

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final TransportService transportService;
    private final TaskManager taskManager;
    private final Timings timings;
    private final LongSupplier nanoTimeSupplier;
    // Jitter of hold deadlines, ticket backoff and ring-change re-sends. Thread-safe and lock-free.
    private final Random jitter;
    private final SharedThrottleTracker tracker;
    private final OwnerView ownerView = new AppliedOwnerView();
    // A context with no request's headers or transients, in which tickets and the answers to held acquires are sent.
    private final Supplier<ThreadContext.StoredContext> emptyContext;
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
    private volatile Scheduler.Cancellable maintenanceTask;

    // Coordinator side, wired by setQueueService.
    private volatile WorkloadGroupQueueService queueService;
    private volatile BiConsumer<String, String> settleBucket;
    // This coordinator's tickets by bucket key. A window exists while it has tickets or recent failures.
    private final Map<String, TicketWindow> windows = new ConcurrentHashMap<>();
    // The searches a ticket admitted, by the ticket's permit id, until their permits close. Owners check ticket permits
    // against it (see checkTasks).
    private final Map<String, TicketAdmission> ticketAdmissions = new ConcurrentHashMap<>();
    // Releases that failed without an answer, by the ephemeral id of their owner incarnation, sent again once it is
    // connected (see flushPendingReleases). Each key's list is only read and written inside a compute or a remove of it.
    private final Map<String, List<PendingRelease>> pendingReleases = new ConcurrentHashMap<>();
    private final AtomicInteger pendingReleaseCount = new AtomicInteger();
    // Whether each owner incarnation handles held acquires, by ephemeral id, learned from its acquire answers. An owner that
    // does writes the expired key on every answer. Only such an owner keeps tombstones, so only it gets a release before an
    // answer, and one that ignores hold gets no tickets. An entry is dropped when its node leaves.
    private final Map<String, Boolean> ownerHandlesHolds = new ConcurrentHashMap<>();

    public WorkloadGroupSharedThrottleService(ClusterService clusterService, ThreadPool threadPool, TransportService transportService) {
        this(
            clusterService,
            threadPool,
            transportService,
            Timings.of(
                ACQUIRE_TIMEOUT_SETTING.get(clusterService.getSettings()),
                HOLD_DEADLINE,
                MAINTENANCE_INTERVAL_SETTING.get(clusterService.getSettings())
            ),
            System::nanoTime,
            new Random(Randomness.get().nextLong())
        );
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
        this(
            clusterService,
            threadPool,
            transportService,
            Timings.of(acquireTimeout, HOLD_DEADLINE, MAINTENANCE_INTERVAL),
            nanoTimeSupplier,
            new Random(Randomness.get().nextLong())
        );
    }

    // Package-private, so tests can choose every timing, the clock and the jitter.
    WorkloadGroupSharedThrottleService(
        ClusterService clusterService,
        ThreadPool threadPool,
        TransportService transportService,
        Timings timings,
        LongSupplier nanoTimeSupplier,
        Random jitter
    ) {
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.transportService = transportService;
        this.taskManager = transportService.getTaskManager();
        this.timings = Objects.requireNonNull(timings);
        this.nanoTimeSupplier = nanoTimeSupplier;
        this.jitter = jitter;
        // Captured at node construction, where no request runs. A stash alone keeps X-Opaque-Id and X-Request-Id.
        final ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            this.emptyContext = threadContext.newRestorableContext(false);
        }
        final long holdJitterBound = timings.holdJitterBoundNanos();
        this.tracker = new SharedThrottleTracker(
            nanoTimeSupplier,
            this::checkExpiredPermits,
            timings.trackerLimits(),
            () -> (long) (jitter.nextDouble() * holdJitterBound)
        );
        // Start with an empty ring: there is no applied cluster state yet during node construction. The first
        // clusterChanged populates it (see there).
        this.ring.set(ThrottleOwnerSelector.fromDiscoveryNodes(DiscoveryNodes.EMPTY_NODES));
        clusterService.addListener(this);
        // None of the handlers trips the in-flight breaker: messages are small and bounded, and tripping it would turn one
        // owner's heap pressure into fail-closed 429s for every bucket it owns and strand breaker-rejected releases. A held
        // acquire keeps its few bytes there until it is answered.
        transportService.registerRequestHandler(
            ACQUIRE_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            AcquirePermitRequest::new,
            this::handleAcquire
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
            CHECK_TASKS_ACTION_NAME,
            ThreadPool.Names.SAME,
            false,
            false,
            TaskCheckRequest::new,
            (request, channel, task) -> channel.sendResponse(checkTasks(request))
        );
    }

    /**
     * Starts the TTL sweep and the maintenance pass. Call exactly once, at node start, since a second call schedules both
     * again.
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
        maintenanceTask = threadPool.scheduleWithFixedDelay(() -> {
            try {
                maintain();
            } catch (Exception e) {
                logger.warn("Shared throttle maintenance pass failed", e);
            }
        }, timings.maintenanceInterval(), ThreadPool.Names.GENERIC);
    }

    /** Stops both scheduled tasks and answers every held ticket not_owner. Later holds are answered at once. */
    public void stop() {
        stopped = true;
        if (sweepTask != null) {
            sweepTask.cancel();
        }
        if (maintenanceTask != null) {
            maintenanceTask.cancel();
        }
        final List<TicketAnswer> answers = new ArrayList<>();
        tracker.drainAll(TicketOutcome.NOT_OWNER, answers);
        deliver(answers);
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        // Membership drives the ring. A workload group change needs no hook, since the maintenance pass settles every bucket
        // against the applied groups and tickets every waiting bucket within one interval.
        updateRingIfNodesChanged(event);
    }

    // Rebuilds the owner ring when the eligible-owner set changed. The applier thread only publishes the membership,
    // purges departed coordinators and swaps the ring. Answers, pops and ticket re-sends follow on GENERIC.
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
        // Published before the purge's computes, so a hold that a later compute appends sees the new membership.
        coordinatorsByEphemeralId = Map.copyOf(coordinators);
        ownerHandlesHolds.keySet().retainAll(coordinators.keySet());
        // Free a departed coordinator's permits now rather than after the TTL. Intentional: a coordinator removed while still
        // alive (e.g. failed follower checks during a long GC) keeps running its in-flight searches, so the bucket can briefly
        // admit up to that coordinator's share above shared_limit until they drain, and their later releases free nothing.
        // Until it learns of its removal it also admits waiting searches with grants that reached it before the purge, up to
        // k popped tickets per bucket and its probe grants, within that share.
        // Removal is by ephemeral id (a same-id restart purges the old incarnation) and independent of the ring comparison
        // below, since any removed node, whatever its roles, may have been a coordinator.
        boolean purged = false;
        if (event.nodesChanged() && event.nodesDelta().removed()) {
            purged = true;
            try {
                purgeRemovedCoordinators(event.nodesDelta().removedNodes());
            } catch (Exception e) {
                // The ring must still follow the membership, and the expiry checks free what the purge missed.
                logger.warn("Failed to purge the shared throttle state of departed nodes", e);
            }
        }
        // Compared by DiscoveryNode equality (ephemeral id) so a same-id restart replaces the stale node; rebuilt only when
        // the eligible set actually differs.
        final Set<DiscoveryNode> candidate = ThrottleOwnerSelector.eligibleNodeSet(event.state().nodes());
        final ThrottleOwnerSelector previousRing = ring.get();
        ThrottleOwnerSelector currentRing = previousRing;
        if (previousRing.eligibleNodeSet().equals(candidate) == false) {
            currentRing = ThrottleOwnerSelector.fromDiscoveryNodes(event.state().nodes());
            ring.set(currentRing);
        }
        ringInitialized = true;
        if (purged || currentRing != previousRing) {
            scheduleSettleAfterRingChange(previousRing, currentRing);
        }
    }

    // Drops the permits and tickets of departed coordinator incarnations and answers their held tickets cancelled on
    // GENERIC. It pops nothing, since it runs before any ring swap. The settle that follows every purge, after the swap when
    // there is one, pops the freed slots on GENERIC.
    private void purgeRemovedCoordinators(Iterable<DiscoveryNode> removedNodes) {
        final Set<String> removed = new HashSet<>();
        for (DiscoveryNode node : removedNodes) {
            removed.add(node.getEphemeralId());
        }
        final List<TicketAnswer> answers = new ArrayList<>();
        tracker.releaseAllFrom(removed, answers);
        deliverOnGeneric(answers);
    }

    // Runs on GENERIC after a membership change. The owner settles every bucket with tickets, which answers not_owner where
    // this node lost the bucket and pops slots that a purge freed. A ring change also re-homes this coordinator's tickets.
    // A key that raced the snapshot is settled by the next maintenance pass.
    private void scheduleSettleAfterRingChange(ThrottleOwnerSelector previousRing, ThrottleOwnerSelector currentRing) {
        // GENERIC queues even at shutdown, so the hand-off never fails.
        threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> {
            settleBuckets(tracker.bucketsToSettle());
            if (currentRing != previousRing) {
                try {
                    rehomeTickets(previousRing, currentRing);
                } catch (Exception e) {
                    logger.debug("Failed to re-home shared-throttle tickets after a ring change", e);
                }
            }
        });
    }

    /**
     * The maintenance pass, run every maintenance interval on GENERIC. The owner settles every bucket with tickets or
     * tombstones (see {@link SharedThrottleTracker#settle}). Then this coordinator retries its deferred releases, tickets
     * every bucket with waiting requests (see {@link #ensureTickets}) and prunes idle ticket windows. Each step and bucket
     * is isolated, so one failure stops nothing else, and a failure is logged as a warning, since only a bug throws there
     * and it would repeat every pass. Package-private for tests.
     */
    void maintain() {
        settleBuckets(tracker.bucketsToSettle());
        try {
            flushPendingReleases();
        } catch (Exception e) {
            logger.warn("Failed to retry deferred shared-throttle releases", e);
        }
        try {
            for (String bucketKey : queueService.bucketKeysWithWaiting()) {
                ensureTicketsQuietly(bucketKey, "by the maintenance pass");
            }
        } catch (Exception e) {
            logger.warn("Failed to list the buckets with waiting shared-throttle requests", e);
        }
        try {
            pruneIdleWindows();
        } catch (Exception e) {
            logger.warn("Failed to prune idle shared-throttle ticket windows", e);
        }
    }

    private void settleBuckets(Collection<String> bucketKeys) {
        for (String bucketKey : bucketKeys) {
            try {
                final List<TicketAnswer> answers = new ArrayList<>(0);
                tracker.settle(bucketKey, ownerView, answers);
                deliver(answers);
            } catch (Exception e) {
                // Only a bug throws here, and it would repeat every pass for this bucket.
                logger.warn("Failed to settle shared-throttle tickets for bucket [" + bucketKey + "]", e);
            }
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
     * owner must hold its coordinator's tickets, and an owner holds tickets only while its own ring says the same.
     */
    boolean ownersSupportQueueing() {
        return ring.get().ownersSupportQueueing();
    }

    /**
     * Asynchronously acquires one shared permit for {@code bucketKey} with a probe, notifying {@code listener} with:
     * <ul>
     *   <li>{@code onResponse} with a {@link Releasable}: granted; close it when the request completes;</li>
     *   <li>{@code onFailure} with a message-less marker, {@link #isDenial} (at its shared limit, or tickets wait there) or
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
            false
        );
        if (owner.equals(localNode)) {
            final List<TicketAnswer> answers = new ArrayList<>(0);
            final boolean granted = tracker.tryAcquire(request, ownerView, answers);
            deliver(answers);
            if (granted == false) {
                noteProbeDenied(bucketKey);
                listener.onFailure(deniedMarker());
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
        final RemoteAcquire acquire = new RemoteAcquire(owner, bucketKey, permitId, proceedsOnDenial, contextListener);
        try {
            acquire.timer = threadPool.schedule(acquire::onTimeout, timings.acquireTimeout(), ThreadPool.Names.GENERIC);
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
     * {@link WorkloadGroupNodeThrottleService#park}.
     * <p>
     * <b>Join-behind.</b> If the bucket already has waiting requests and this coordinator has a ticket outstanding for it,
     * the request does not ask the owner, which grants no probe while one of those tickets waits in its FIFO, and the
     * requests already waiting go first. With room under the live {@code sizePerBucket} it waits at once, then the bucket
     * is settled and ticketed. With no room it gets the queue-full breach, with the queue-full wording, and counts a queue
     * rejection. It gets that breach even once the owner has popped the window's tickets and has room, until a ticket
     * answer shows the room (see the accepted residual in the body). With the group's ceiling on retained requests
     * reached, or a live {@code sizePerBucket} of 0, it takes the probe path. Joining is skipped from a ticket granted
     * without waiting, which shows the owner has room, until a later ticket outcome or a denied probe shows it full again.
     * New requests may then run ahead of this coordinator's backlog, as a probe can.
     * <p>
     * <b>Probe.</b> Otherwise the request is retained as pending before the owner is asked, so a ticket's grant that
     * arrives before this probe's reply finds it, and it takes {@code queue.size_per_bucket} room only once a refusal makes
     * it wait. Each outcome acts on that exact entry, so it is a no-op once a ticket's grant, a node permit, a release or a
     * cancellation took it.
     * <ul>
     *   <li>A direct grant admits it.</li>
     *   <li>A denial, or an acquire the shared tier could not answer (owner not connected, acquire timeout, not_owner or a
     *       transport failure), makes it wait if its bucket has room under the live {@code sizePerBucket}, then settles the
     *       bucket once (see {@link WorkloadGroupNodeThrottleService#settle}) and tickets it (see {@link #ensureTickets}).</li>
     *   <li>A refusal that cannot wait gets {@code onBreach}. If the bucket had no room, the breach says the queue is full
     *       and a queue rejection is counted. A live {@code sizePerBucket} of 0 means the group stopped queueing, so the
     *       request gets the breach a request that read that config gets.</li>
     *   <li>A search-pool rejection of a direct grant's hand-off is passed to {@code listener}, a real 429.</li>
     * </ul>
     * If the group's ceiling on retained requests is reached, the request is not retained, but the owner is still asked, so
     * a full queue never rejects a request the non-queueing path would admit. A refusal then gets the queue-full breach. A
     * request is never admitted untracked because the shared tier could not answer. The caller excludes MONITOR and scroll
     * pages, so a scroll page gets the 429 while its bucket is full or has a ticketed backlog.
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
        final TicketWindow window = windows.get(bucketKey);
        switch (joinBehindWaiting(window, groupId, bucketKey, task, sizePerBucket, listener)) {
            case JOINED -> {
                settleBucket.accept(groupId, bucketKey);
                ensureTicketsQuietly(bucketKey, "after a request joined its waiting requests");
                return;
            }
            case BUCKET_FULL -> {
                // Accepted. After the owner pops this window's tickets, an arrival that finds the waiting room full gets the
                // queue-full breach without asking the owner until a ticket is granted at once, about two round trips. Under
                // sustained overload this repeats and costs throughput in proportion to round-trip time over search time.
                queueService.recordQueueRejection(groupId);
                onBreach.deliver(false, true);
                return;
            }
            case GROUP_FULL, NO_WAITERS -> {
                // Ask the owner below. A full group retains nothing on the probe path either.
            }
        }
        final QueuedRequest pending = queueService.tryRegisterPendingAcquire(groupId, bucketKey, task, listener);
        if (pending == null) {
            acquireWithFullGroupQueue(groupId, bucketKey, sharedLimit, task, listener, onBreach);
            return;
        }
        // MONITOR never takes this path, so every refusal, and the settle after it, runs inline on the network or timer
        // thread for a remote owner. Every admission that follows is dispatched on an executor by the queue service.
        acquireAsync(bucketKey, sharedLimit, task.getId(), false, ActionListener.wrap(permit -> {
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

    // Joins the request behind the bucket's waiting requests if this coordinator has a ticket outstanding for them and the
    // owner did not just grant one at once (see acquireOrPark). Otherwise NO_WAITERS, and the request probes.
    private JoinResult joinBehindWaiting(
        @Nullable TicketWindow window,
        String groupId,
        String bucketKey,
        WorkloadGroupTask task,
        IntSupplier sizePerBucket,
        ActionListener<Releasable> listener
    ) {
        if (window == null || window.outstandingCount == 0 || window.ownerHadRoom) {
            return JoinResult.NO_WAITERS;
        }
        return queueService.tryEnqueueBehindWaiting(groupId, bucketKey, task, sizePerBucket.getAsInt(), listener);
    }

    // Moves the pending request to WAITING, then settles and tickets its bucket, or delivers the queue-full breach if the
    // bucket's waiting room filled while the acquire was in flight (see acquireOrPark). The bucket's other waiters stay as
    // they are. A request that already left changes nothing.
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
            // Read after the transition, so this call or the refill of a concurrent ticket answer sees this request.
            ensureTicketsQuietly(bucketKey, "after a request started waiting");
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
     * One remote probe. Its outcome is decided exactly once, by the first of the owner's reply, a transport failure or
     * the acquire timer; anything after that only cleans up (a late grant is released). Deciding drops the reference to
     * the caller's listener, so a handler still registered after the timer fired does not pin the answered request.
     */
    final class RemoteAcquire implements TransportResponseHandler<AcquirePermitResponse> {
        private final DiscoveryNode owner;
        private final String bucketKey;
        private final String permitId;
        private final boolean proceedsOnDenial;
        // The caller's listener until the outcome is decided, then null; claiming it is the decision.
        private final AtomicReference<ActionListener<Releasable>> listener;
        // Assigned before the request is sent, so every outcome sees it.
        private volatile Scheduler.ScheduledCancellable timer;
        // Set first thing in handleResponse. The transport reports a throw from handleResponse to handleException, and
        // that must not release a permit the response already handled.
        private volatile boolean responseHandled;

        RemoteAcquire(
            DiscoveryNode owner,
            String bucketKey,
            String permitId,
            boolean proceedsOnDenial,
            ActionListener<Releasable> listener
        ) {
            this.owner = owner;
            this.bucketKey = bucketKey;
            this.permitId = permitId;
            this.proceedsOnDenial = proceedsOnDenial;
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
                // is released by handleResponse once it arrives. A queueing caller parks the request and tickets it.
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
            responseHandled = true;
            noteOwnerAnswer(owner, response);
            if (response.granted == false && response.notOwner == false) {
                noteProbeDenied(bucketKey);
            }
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
            deliverRefusal(claimed, deniedMarker());
        }

        @Override
        public void handleException(TransportException exp) {
            if (responseHandled == false) {
                if (ownerAnswered(exp)) {
                    // A reply came back (an error, or one this node could not read), so the owner already processed the
                    // acquire. A release now follows any grant and only tombstones the id otherwise.
                    sendRelease(owner, bucketKey, permitId);
                } else {
                    // No reply, so the acquire may still be in flight. Only an owner that keeps tombstones gets a release
                    // now, deferred until it is connected. Otherwise the purge or an expiry check reclaims any grant (see
                    // PERMIT_TTL_NANOS).
                    deferRelease(owner, bucketKey, permitId, nanoTimeSupplier.getAsLong());
                }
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

    // Whether a transport failure carries the owner's reply, an error or a response this node could not decode, so the
    // owner already processed the request. The native transport wraps both in a RemoteTransportException.
    private static boolean ownerAnswered(TransportException exp) {
        return exp instanceof RemoteTransportException;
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

    // Owner side.

    // The ACQUIRE handler, on the transport thread. A probe is answered at once. A hold is answered when the tracker
    // decides it, at once or later, on its channel. A hold's task is always cancellable (see AcquirePermitRequest#createTask).
    void handleAcquire(AcquirePermitRequest request, TransportChannel channel, Task task) throws IOException {
        if (request.hold) {
            assert task instanceof CancellableTask : "a held acquire runs as a cancellable task";
            handleHold(
                request,
                new ChannelHolder(channel, (CancellableTask) task, TimeUnit.MILLISECONDS.toNanos(request.holdTimeoutMillis))
            );
            return;
        }
        channel.sendResponse(handleAcquire(request));
    }

    // Owner-side probe admission, the probe rule (see SharedThrottleTracker#tryAcquire). Package-private for tests.
    //
    // Former-owner fence: a coordinator still on an old ring may keep routing here after the bucket moved, and granting
    // would count against a stale counter while the new owner counts from zero, so a non-owner refuses with not_owner.
    // The check is repeated after the acquire to narrow the race with a concurrent ring swap.
    // Accepted: a coordinator removed from the cluster but still able to reach this owner (asymmetric partition) can be
    // granted permits after its purge; those fall back to the TTL. Rare.
    // A joining node gets acquires for its buckets from coordinators that applied its join before it applied its own first
    // cluster state, and until then its ring is empty. The fence is skipped in that window: refusing would only fail those
    // requests closed, since the joiner's tracker is empty anyway, and any over-admission is the bounded rebalance effect.
    // Intentional. The owner trusts the coordinator's limit rather than re-resolving it, so while a shared_limit change
    // propagates, coordinators that have not applied it yet enforce the old value. Short and self-correcting.
    AcquirePermitResponse handleAcquire(AcquirePermitRequest request) {
        if (ringInitialized && isStillOwner(request.bucketKey) == false) {
            return AcquirePermitResponse.NOT_OWNER;
        }
        final List<TicketAnswer> answers = new ArrayList<>(0);
        final boolean granted = tracker.tryAcquire(request, ownerView, answers);
        deliver(answers);
        if (granted == false) {
            return AcquirePermitResponse.DENIED;
        }
        return ringInitialized && fenceIfOwnershipLost(request.bucketKey, request.permitId)
            ? AcquirePermitResponse.NOT_OWNER
            : AcquirePermitResponse.GRANTED;
    }

    /**
     * Owner-side handling of a held acquire. The tracker decides it (see {@link SharedThrottleTracker#hold}), which answers
     * one for a bucket this node does not own not_owner once the ring is initialized, as for a probe. Every decision but
     * held answers the holder at once, and a grant is fenced against an ownership change first. A held ticket is answered
     * later by the compute that takes it. Package-private for tests.
     */
    void handleHold(AcquirePermitRequest request, Holder holder) {
        final List<TicketAnswer> answers = new ArrayList<>(0);
        switch (tracker.hold(request, holder, ownerView, answers)) {
            case GRANTED -> {
                final boolean lost = ringInitialized && fenceIfOwnershipLost(request.bucketKey, request.permitId);
                holder.answer(lost ? TicketOutcome.NOT_OWNER : TicketOutcome.GRANTED, false);
            }
            case HELD -> {
                // Answered by the compute that takes the ticket. One whose task is cancelled waits for a pop or a settle.
            }
            case DENIED -> holder.answer(TicketOutcome.DENIED, false);
            case NOT_OWNER -> holder.answer(TicketOutcome.NOT_OWNER, false);
            case CANCELLED -> {
                // Only a tombstoned id is refused at once as cancelled, so a release overtook this acquire.
                logger.debug(
                    "Refused a held shared-throttle acquire for bucket [{}] and permit [{}], whose coordinator already released it",
                    request.bucketKey,
                    request.permitId
                );
                holder.answer(TicketOutcome.CANCELLED, false);
            }
        }
        deliver(answers);
    }

    /**
     * What the owner answers a ticket through, a transport channel or, for this node's own tickets, a callback. Each
     * holder is answered exactly once. Its {@link TicketHolder#isCancelled} runs inside bucket computes, and
     * {@link TicketHolder#replyTimeoutNanos} is read once before a hold's compute. Accepted. A held acquire whose task is
     * cancelled stays attached until a pop or the next maintenance pass answers it cancelled, so {@code _tasks} lists it
     * and its in-flight breaker bytes stay for up to one interval.
     */
    interface Holder extends TicketHolder {
        /** Answers the held request. {@code queued} says whether a grant waited in the FIFO. Must not throw. */
        void answer(TicketOutcome outcome, boolean queued);
    }

    /** A held acquire from another node, answered on its channel. A closed channel cancels its task. */
    private final class ChannelHolder implements Holder {
        private final TransportChannel channel;
        private final CancellableTask task;
        private final long replyTimeoutNanos;
        private final AtomicBoolean answered = new AtomicBoolean();

        ChannelHolder(TransportChannel channel, CancellableTask task, long replyTimeoutNanos) {
            this.channel = channel;
            this.task = task;
            this.replyTimeoutNanos = replyTimeoutNanos;
        }

        @Override
        public boolean isCancelled() {
            return task.isCancelled();
        }

        @Override
        public long replyTimeoutNanos() {
            return replyTimeoutNanos;
        }

        @Override
        public void answer(TicketOutcome outcome, boolean queued) {
            if (answered.compareAndSet(false, true) == false) {
                assert false : "a held acquire is answered exactly once";
                return;
            }
            // In the empty context, so nothing of the request that freed the slot rides along.
            try (ThreadContext.StoredContext ignored = emptyContext.get()) {
                channel.sendResponse(AcquirePermitResponse.of(outcome, queued));
            } catch (Exception e) {
                // The response also unregisters the held task, which happens even when the channel is closed.
                logger.debug("Failed to answer a held shared-throttle acquire " + outcome, e);
            }
        }
    }

    // Delivers the answers a tracker compute collected, each on its own (see SharedThrottleTracker). A grant for a bucket
    // this node lost meanwhile releases its permit, which pops nothing here, and answers not_owner instead. A channel is
    // answered on this thread, and this node's own tickets on GENERIC.
    private void deliver(List<TicketAnswer> answers) {
        for (TicketAnswer answer : answers) {
            try {
                final Holder holder = (Holder) answer.holder();
                // Every grant in answers was popped from the FIFO.
                final boolean granted = answer.outcome() == TicketOutcome.GRANTED;
                if (granted && ringInitialized && fenceIfOwnershipLost(answer.bucketKey(), answer.permitId())) {
                    holder.answer(TicketOutcome.NOT_OWNER, false);
                } else {
                    holder.answer(answer.outcome(), granted);
                }
            } catch (Exception e) {
                logger.debug("Failed to deliver a shared-throttle ticket answer for bucket [" + answer.bucketKey() + "]", e);
            }
        }
    }

    // For answers collected on the cluster applier thread, which must not send. GENERIC queues even at shutdown.
    private void deliverOnGeneric(List<TicketAnswer> answers) {
        if (answers.isEmpty() == false) {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> deliver(answers));
        }
    }

    // Re-checks ownership after a successful tracker acquire; if the bucket moved in between, returns the permit and true.
    private boolean fenceIfOwnershipLost(String bucketKey, String permitId) {
        if (isStillOwner(bucketKey)) {
            return false;
        }
        final List<TicketAnswer> answers = new ArrayList<>(0);
        tracker.release(bucketKey, permitId, ownerView, answers);
        deliver(answers);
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

    // Whether a ticket may wait in the bucket here. The node has applied its first cluster state, is not stopping, every
    // node of its ring supports queueing, it owns the bucket, its applied group has a shared_limit of at least 1, and
    // requests can still wait in the bucket under that group (see WorkloadGroupNodeThrottleService#canWaitIn).
    private boolean holdable(String bucketKey) {
        if (ringInitialized == false || stopped) {
            return false;
        }
        final ThrottleOwnerSelector currentRing = ring.get();
        if (currentRing.ownersSupportQueueing() == false || isLocalOwner(currentRing, bucketKey) == false) {
            return false;
        }
        final WorkloadGroup group = appliedGroup(bucketKey);
        return group != null
            && isSharedTierActive(sharedLimitOrUnset(group.getMutableWorkloadGroupFragment().getThrottling()))
            && WorkloadGroupNodeThrottleService.canWaitIn(group, bucketKey, WorkloadGroupThrottleSettings::isSharedTierActive);
    }

    // The owner's view of its buckets, which tracker computes read. Every read is lock-free, and none throws.
    private final class AppliedOwnerView implements OwnerView {
        @Override
        public boolean ringInitialized() {
            return ringInitialized;
        }

        @Override
        public boolean owns(String bucketKey) {
            try {
                return isStillOwner(bucketKey);
            } catch (Exception e) {
                return false;
            }
        }

        @Override
        public int liveLimit(String bucketKey) {
            try {
                return currentSharedLimit(bucketKey);
            } catch (Exception e) {
                return WorkloadGroupThrottleSettings.UNSET_LIMIT;
            }
        }

        @Override
        public boolean holdable(String bucketKey) {
            try {
                return WorkloadGroupSharedThrottleService.this.holdable(bucketKey);
            } catch (Exception e) {
                return false;
            }
        }

        @Override
        public boolean isMember(String coordinatorId) {
            return coordinatorsByEphemeralId.containsKey(coordinatorId);
        }
    }

    /**
     * Checks permits whose TTL expired (found by the periodic sweep, by an acquire on a full bucket or by the settle of a
     * bucket with waiting tickets). Each check ends in exactly one outcome:
     * <ul>
     *   <li>A search still active on its coordinator renews the permit for the full TTL. A probe's search is active while
     *       its task is registered and not waiting in its queue, and a ticket's while the search it admitted runs (see
     *       {@link #checkTasks}).</li>
     *   <li>A finished search (a lost release), or a grant that never reached it, removes the permit and frees its slot.</li>
     *   <li>A coordinator no longer in cluster membership has the permit removed, as in the departed-coordinator purge.</li>
     *   <li>A check that could not complete (coordinator still a member but not connected, RPC failure or timeout, executor
     *       rejection, shutdown, or a full check queue) extends the permit by {@link #FAILED_CHECK_TTL}.</li>
     * </ul>
     * The last outcome repeats for as long as its cause persists, but paced: an extended permit is checked again only when
     * a later scan finds it expired, so at most once per {@link #FAILED_CHECK_TTL}, batched per coordinator. Retries end
     * when a check succeeds or the coordinator leaves the cluster; until then the permit stays counted (extra 429s rather
     * than over-admission).
     * A check that removes a permit pops the bucket's FIFO head into the freed slot.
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
        // Only a batch with a ticket's permit carries permit ids, aligned with the task ids, and "" asks by task id.
        String[] permitIds = null;
        for (int i = 0; i < taskIds.length; i++) {
            final ExpiredPermit permit = expired.get(i);
            if (permit.byPermitId()) {
                if (permitIds == null) {
                    permitIds = new String[taskIds.length];
                    Arrays.fill(permitIds, "");
                }
                permitIds[i] = permit.permitId;
                taskIds[i] = SharedThrottleTracker.TICKET_TASK_ID;
            } else {
                taskIds[i] = permit.coordinatorTaskId();
            }
        }
        final TaskCheckRequest request = new TaskCheckRequest(coordinator.getEphemeralId(), taskIds, permitIds);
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

    /**
     * Coordinator side of a task check. An entry with a permit id asks about a ticket's permit, which is active while the
     * search the ticket admitted is still registered, or while its admission is still being applied. An unknown id is
     * inactive, since its grant never admitted anything here, and a finished search's entry is dropped. Any other entry
     * asks about a probe's search by task id. Cancellation is not completion, so a cancelled task stays active while
     * registered. A waiting task holds no shared permit, so a permit recorded for it is a grant whose reply was lost before
     * the request parked. Renewing it could make the request wait for a slot only it holds, so it is reported inactive.
     */
    TaskCheckResponse checkTasks(TaskCheckRequest request) {
        if (clusterService.localNode().getEphemeralId().equals(request.coordinatorId) == false) {
            throw new IllegalStateException("Shared throttle task check addressed to a different coordinator incarnation");
        }
        final boolean[] active = new boolean[request.taskIds.length];
        for (int i = 0; i < request.taskIds.length; i++) {
            final String permitId = request.permitIds == null ? "" : request.permitIds[i];
            if (permitId.isEmpty()) {
                final long taskId = request.taskIds[i];
                active[i] = taskManager.getTask(taskId) != null && queueService.isWaiting(taskId) == false;
            } else {
                active[i] = isTicketAdmissionActive(permitId);
            }
        }
        return new TaskCheckResponse(active);
    }

    private boolean isTicketAdmissionActive(String permitId) {
        final TicketAdmission admission = ticketAdmissions.get(permitId);
        if (admission == null) {
            return false;
        }
        final long taskId = admission.taskId;
        if (taskId == TicketAdmission.ASSIGNING || taskManager.getTask(taskId) != null) {
            return true;
        }
        // The admitted search ended without closing its permit, so the entry would otherwise never be removed.
        ticketAdmissions.remove(permitId, admission);
        return false;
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

    // A permit freed by a task check has no release RPC behind it, so its compute pops a ticket into the slot.
    private void completeCheck(ExpiredPermit expired, boolean active) {
        final List<TicketAnswer> answers = new ArrayList<>(0);
        tracker.completeCheck(expired, active, ownerView, answers);
        deliver(answers);
    }

    // The "check could not complete" outcome described on checkExpiredPermits.
    private void retryChecks(List<ExpiredPermit> expired) {
        for (ExpiredPermit permit : expired) {
            tracker.renewForRetry(permit, FAILED_CHECK_TTL.nanos());
        }
    }

    // releaseOnce: a double close (e.g. from both a completion and a failure path) releases only once.
    private Releasable releaseLocal(String bucketKey, String permitId) {
        return Releasables.releaseOnce(() -> releaseLocalNow(bucketKey, permitId));
    }

    // The freed slot goes to the bucket's FIFO head, as in handleRelease.
    private void releaseLocalNow(String bucketKey, String permitId) {
        final List<TicketAnswer> answers = new ArrayList<>(0);
        tracker.release(bucketKey, permitId, ownerView, answers);
        deliver(answers);
    }

    // Closing does not wait for the owner to apply the release. SearchExecutionGate#execute closes the permit before
    // notifying, so a follow-up acquire (an _msearch's next sub-search) can reach the owner first and see the bucket full,
    // a rare false 429 under saturation. Accepted.
    private Releasable releaseRemote(DiscoveryNode owner, String bucketKey, String permitId) {
        return Releasables.releaseOnce(() -> sendRelease(owner, bucketKey, permitId));
    }

    // Releases a permit id to the node its acquire went to, whatever this node's ring says now.
    private void releaseTo(DiscoveryNode owner, String bucketKey, String permitId) {
        if (owner.equals(clusterService.localNode())) {
            releaseLocalNow(bucketKey, permitId);
        } else {
            sendRelease(owner, bucketKey, permitId);
        }
    }

    private void sendRelease(DiscoveryNode owner, String bucketKey, String permitId) {
        sendRelease(owner, bucketKey, permitId, NOT_DEFERRED);
    }

    // Fire-and-forget RELEASE to the node that holds the permit id. A release that failed without the owner's answer is
    // deferred until that owner incarnation is connected again (see deferRelease), and one the owner answered with an
    // error is never retried. Expiry checks reclaim whatever is still lost.
    private void sendRelease(DiscoveryNode owner, String bucketKey, String permitId, long deferredSinceNanos) {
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
                    if (ownerAnswered(exp)) {
                        logger.debug(
                            "Shared throttle release to owner [{}] for bucket [{}] failed there; expiry check will reclaim",
                            owner.getId(),
                            bucketKey
                        );
                        return;
                    }
                    deferRelease(
                        owner,
                        bucketKey,
                        permitId,
                        deferredSinceNanos == NOT_DEFERRED ? nanoTimeSupplier.getAsLong() : deferredSinceNanos
                    );
                }

                @Override
                public String executor() {
                    return ThreadPool.Names.SAME;
                }
            }
        );
    }

    /**
     * Defers a RELEASE that failed without an answer, or that may not be sent before an answer, until its owner
     * incarnation is connected again. Only an owner known to keep tombstones gets one, since a deferred release can reach
     * the owner before an acquire with the same id that is still in flight on another channel, and a tombstone then
     * refuses that acquire. For any other owner nothing is sent, and the purge or the expiry check reclaims the permit.
     * The maintenance pass sends each deferred release while its owner incarnation is connected (see
     * {@link #flushPendingReleases}). A send that fails again without an answer is deferred again with its original age,
     * so it is retried until it is answered or older than the tombstone TTL. A release deferred longer than the tombstone
     * TTL, beyond {@link #MAX_PENDING_RELEASES}, or whose owner incarnation leaves the cluster, is dropped.
     */
    private void deferRelease(DiscoveryNode owner, String bucketKey, String permitId, long deferredSinceNanos) {
        if (keepsTombstones(owner) == false) {
            logger.debug("Not retrying the shared throttle release to owner [{}] for bucket [{}]", owner.getId(), bucketKey);
            return;
        }
        if (pendingReleaseCount.incrementAndGet() > MAX_PENDING_RELEASES) {
            pendingReleaseCount.decrementAndGet();
            logger.debug("Dropping a deferred shared throttle release for bucket [{}]: too many pending", bucketKey);
            return;
        }
        pendingReleases.compute(owner.getEphemeralId(), (ownerId, releases) -> {
            final List<PendingRelease> pending = releases == null ? new ArrayList<>() : releases;
            pending.add(new PendingRelease(bucketKey, permitId, deferredSinceNanos));
            return pending;
        });
    }

    // Sends the deferred releases of every connected owner incarnation, drops those of departed incarnations, and drops
    // releases deferred longer than the tombstone TTL. Run by the maintenance pass.
    private void flushPendingReleases() {
        if (pendingReleases.isEmpty()) {
            return;
        }
        final long now = nanoTimeSupplier.getAsLong();
        final long maxAgeNanos = timings.tombstoneTtl().nanos();
        for (String ownerId : List.copyOf(pendingReleases.keySet())) {
            final DiscoveryNode owner = coordinatorsByEphemeralId.get(ownerId);
            if (owner == null) {
                // A departed owner incarnation's releases go. One that fault detection removed and that rejoins without
                // restarting keeps its ephemeral id, so a pass before the rejoin drops them, and their permits stay counted
                // until their expiry checks, while a pass after it sends them.
                dropPendingReleases(ownerId);
                continue;
            }
            if (transportService.nodeConnected(owner) == false) {
                pendingReleases.computeIfPresent(ownerId, (id, releases) -> {
                    final int before = releases.size();
                    releases.removeIf(release -> now - release.deferredSinceNanos() >= maxAgeNanos);
                    pendingReleaseCount.addAndGet(releases.size() - before);
                    return releases.isEmpty() ? null : releases;
                });
                continue;
            }
            final List<PendingRelease> releases = pendingReleases.remove(ownerId);
            if (releases == null) {
                continue;
            }
            pendingReleaseCount.addAndGet(-releases.size());
            for (PendingRelease release : releases) {
                if (now - release.deferredSinceNanos() < maxAgeNanos) {
                    sendRelease(owner, release.bucketKey(), release.permitId(), release.deferredSinceNanos());
                }
            }
        }
    }

    private void dropPendingReleases(String ownerId) {
        final List<PendingRelease> dropped = pendingReleases.remove(ownerId);
        if (dropped != null) {
            pendingReleaseCount.addAndGet(-dropped.size());
        }
    }

    /** A RELEASE waiting for its owner incarnation to be connected again, see {@link #deferRelease}. */
    private record PendingRelease(String bucketKey, String permitId, long deferredSinceNanos) {
    }

    // Whether the owner keeps tombstones, so a release may reach it before the acquire with the same id. This node does,
    // and another owner only once one of its answers showed it handles held acquires.
    private boolean keepsTombstones(DiscoveryNode owner) {
        return owner.equals(clusterService.localNode()) || Boolean.TRUE.equals(ownerHandlesHolds.get(owner.getEphemeralId()));
    }

    // Whether an answer showed that the owner incarnation ignores held acquires, so it gets no tickets.
    private boolean ignoresHolds(DiscoveryNode owner) {
        return Boolean.FALSE.equals(ownerHandlesHolds.get(owner.getEphemeralId()));
    }

    private void noteOwnerAnswer(DiscoveryNode owner, AcquirePermitResponse response) {
        final Boolean handlesHolds = response.ownerHandlesHolds;
        if (handlesHolds.equals(ownerHandlesHolds.get(owner.getEphemeralId())) == false) {
            ownerHandlesHolds.put(owner.getEphemeralId(), handlesHolds);
        }
    }

    // A probe was denied, so the owner is full again and this coordinator's arrivals may join behind its tickets.
    private void noteProbeDenied(String bucketKey) {
        final TicketWindow window = windows.get(bucketKey);
        if (window != null) {
            window.ownerHadRoom = false;
        }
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

    // Coordinator side: tickets.

    /** The tickets this coordinator keeps outstanding for a bucket with {@code sharedLimit}, a quarter of it from 1 to 4. */
    static int ticketWindow(int sharedLimit) {
        return Math.max(1, Math.min(MAX_TICKETS_PER_BUCKET, sharedLimit / 4));
    }

    /**
     * Tops up this coordinator's tickets for {@code bucketKey} to min(k, waiting requests) (see {@link #ticketWindow}), from
     * this node's live {@code shared_limit}. It sends nothing while this node is stopping, the bucket has no shared tier
     * here, its ring has no owner for it or a node that predates queueing, the owner ignores held acquires, or a remote
     * owner is not connected. A window in backoff sends nothing until its backoff ends. Outstanding tickets, held or in
     * flight, count toward the target, and excess ones are never cancelled. They end by a grant, which admits the oldest
     * retained request or is released, or by an expiry that is not re-sent. Run after a grant or an expiry, after a request
     * starts waiting, by the maintenance pass, and after ring changes.
     * Package-private for tests.
     */
    void ensureTickets(String bucketKey) {
        final List<Ticket> toSend = new ArrayList<>();
        int sharedLimit;
        while (true) {
            sharedLimit = currentSharedLimit(bucketKey);
            final ThrottleOwnerSelector currentRing = ring.get();
            final DiscoveryNode owner = ticketOwner(bucketKey, sharedLimit, currentRing);
            if (owner == null) {
                return;
            }
            if (queueService.waitingCount(bucketKey) == 0) {
                return;
            }
            final TicketWindow window = windows.computeIfAbsent(bucketKey, TicketWindow::new);
            synchronized (window) {
                // A window pruned after the lookup is fetched again. A ring swapped since the owner was read is read again,
                // so no ticket goes to the owner that the swap's re-home moved this window away from.
                if (window.retired || ring.get() != currentRing) {
                    continue;
                }
                if (window.inBackoff(nanoTimeSupplier.getAsLong())) {
                    return;
                }
                // The waiting count is read after this caller's own WAITING transition, and a ticket answer drops its ticket
                // before it refills, so one of two racing calls always sees both.
                final int target = Math.min(ticketWindow(sharedLimit), queueService.waitingCount(bucketKey));
                while (window.outstanding.size() < target) {
                    final Ticket ticket = new Ticket(bucketKey, permitId(), owner, window);
                    window.outstanding.add(ticket);
                    toSend.add(ticket);
                }
                window.outstandingCount = window.outstanding.size();
            }
            break;
        }
        for (Ticket ticket : toSend) {
            sendTicket(ticket, sharedLimit);
        }
    }

    // As ensureTickets, catching and logging a failure, so one bucket cannot stop a pass over many. Only a bug throws here,
    // since send failures go to the ticket's handler, and it would repeat every pass for the bucket.
    private void ensureTicketsQuietly(String bucketKey, String when) {
        try {
            ensureTickets(bucketKey);
        } catch (Exception e) {
            logger.warn("Failed to send shared-throttle tickets for bucket [" + bucketKey + "] " + when, e);
        }
    }

    // The owner this coordinator tickets bucketKey at under currentRing, or null if it sends no ticket now (see
    // ensureTickets).
    @Nullable
    private DiscoveryNode ticketOwner(String bucketKey, int sharedLimit, ThrottleOwnerSelector currentRing) {
        if (stopped || isSharedTierActive(sharedLimit) == false) {
            return null;
        }
        if (currentRing.ownersSupportQueueing() == false) {
            return null;
        }
        final DiscoveryNode owner = currentRing.ownerFor(bucketKey).orElse(null);
        if (owner == null || owner.equals(clusterService.localNode())) {
            return owner;
        }
        if (ignoresHolds(owner)) {
            // Accepted. The bucket's waiting requests then wait for node permits or cancellation, which fails closed. Only a
            // build of a queueing version that predates tickets ignores hold.
            return null;
        }
        if (transportService.nodeConnected(owner) == false) {
            return null;
        }
        return owner;
    }

    private void sendTicket(Ticket ticket, int sharedLimit) {
        final DiscoveryNode localNode = clusterService.localNode();
        final AcquirePermitRequest request = new AcquirePermitRequest(
            ticket.bucketKey,
            sharedLimit,
            ticket.permitId,
            PERMIT_TTL_NANOS,
            localNode.getEphemeralId(),
            SharedThrottleTracker.TICKET_TASK_ID,
            true,
            timings.holdReplyTimeout().millis()
        );
        if (ticket.owner.equals(localNode)) {
            try {
                handleHold(request, new LocalTicket(ticket));
            } catch (Exception e) {
                logger.debug("Failed to hold a local shared-throttle ticket for bucket [" + ticket.bucketKey + "]", e);
                // Whatever the tracker kept for the id goes, and the window backs off.
                releaseLocalNow(ticket.bucketKey, ticket.permitId);
                dropTicket(ticket);
            }
            return;
        }
        final TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(timings.holdReplyTimeout()).build();
        // A ticket serves no single search, so it carries no request's headers, and the owner's held task none either. The
        // answer's handler runs in this context, so the refill it sends carries none too.
        try (ThreadContext.StoredContext ignored = emptyContext.get()) {
            transportService.sendRequest(ticket.owner, ACQUIRE_ACTION_NAME, request, options, new RemoteTicket(ticket));
        }
    }

    /**
     * Applies an owner's answer to one of this coordinator's tickets (see {@link SharedThrottleTracker.TicketOutcome}).
     * <ul>
     *   <li>A grant admits the bucket's oldest retained request, with a permit released to this owner, or is released at
     *       once if none is retained. It ends the window's backoff and refills it, unless the admission threw, which counts
     *       as a failure, so the window backs off.</li>
     *   <li>An expiry re-sends the same permit id to the same owner, which keeps the ticket's place for the grace, while
     *       the ring still names that owner and fewer of the window's tickets are older than it wants. So a window with too
     *       many tickets keeps its oldest. Otherwise the ticket is dropped and the window refilled.</li>
     *   <li>A refusal (denied, not_owner, cancelled) drops the ticket and backs the window off, and the maintenance pass
     *       refills it once the backoff ends. A grant or a ring change that moves the bucket ends the backoff early.</li>
     * </ul>
     * A ticket that a ring change stopped counting only has its grant used, unless the ring change released it already.
     */
    private void onTicketAnswer(Ticket ticket, TicketOutcome outcome, boolean queued) {
        switch (outcome) {
            case GRANTED -> onTicketGranted(ticket, queued);
            case EXPIRED -> onTicketExpired(ticket);
            case DENIED, NOT_OWNER, CANCELLED -> dropTicket(ticket);
        }
    }

    private void onTicketGranted(Ticket ticket, boolean queued) {
        final TicketWindow window = ticket.window;
        final boolean counted;
        final boolean released;
        synchronized (window) {
            counted = window.remove(ticket);
            released = ticket.releasedOnAbandon;
            if (counted) {
                window.ownerHadRoom = queued == false;
            }
        }
        if (released) {
            // A ring change already released the id at this owner, which freed the permit, so it admits nothing.
            logger.debug("Dropping the grant of a re-homed shared-throttle ticket for bucket [{}]", ticket.bucketKey);
            return;
        }
        final boolean failed = admitWithTicket(ticket) == false;
        if (counted) {
            synchronized (window) {
                if (failed) {
                    recordFailureLocked(window);
                } else {
                    window.clearBackoff();
                }
            }
        }
        ensureTicketsQuietly(ticket.bucketKey, "after a grant");
    }

    private void onTicketExpired(Ticket ticket) {
        final TicketWindow window = ticket.window;
        final int sharedLimit = currentSharedLimit(ticket.bucketKey);
        // The same owner guards as a new ticket's. A ring swap after this read can still send the re-attach to the former
        // owner, and the re-home's release cancels or tombstones it there.
        final boolean ownerStillTicketed = ticket.owner.equals(ticketOwner(ticket.bucketKey, sharedLimit, ring.get()));
        final boolean reattach;
        synchronized (window) {
            if (window.outstanding.contains(ticket) == false) {
                return; // a ring change stopped counting it
            }
            window.ownerHadRoom = false;
            // Sent again only while fewer than the target tickets are older, so a window with too many keeps its oldest.
            // Accepted. A re-attach ignores the window's backoff, since this owner just answered and keeps the ticket's place.
            final int target = Math.min(ticketWindow(sharedLimit), queueService.waitingCount(ticket.bucketKey));
            reattach = ownerStillTicketed && window.olderThan(ticket) < target;
            if (reattach == false) {
                window.remove(ticket);
            }
        }
        if (reattach) {
            sendTicket(ticket, sharedLimit);
        } else {
            ensureTicketsQuietly(ticket.bucketKey, "after an expiry");
        }
    }

    // A ticket's transport failure. A reply the owner sent (an error, or one this node could not read) means it processed the
    // acquire, so the release is sent now. Any other failure, a timeout included, defers the release, which only an owner
    // that keeps tombstones gets (see deferRelease), since the acquire may still be in flight. The window then backs off.
    private void onTicketFailure(Ticket ticket, TransportException exp) {
        logger.debug(
            () -> "Shared throttle ticket to owner [" + ticket.owner.getId() + "] for bucket [" + ticket.bucketKey + "] failed",
            exp
        );
        final boolean answered = ownerAnswered(exp);
        if (answered) {
            sendRelease(ticket.owner, ticket.bucketKey, ticket.permitId);
        } else {
            deferRelease(ticket.owner, ticket.bucketKey, ticket.permitId, nanoTimeSupplier.getAsLong());
        }
        dropTicket(ticket);
    }

    // Drops a refused or failed ticket and backs its window off, unless a ring change stopped counting it. The maintenance
    // pass sends the next ticket once the backoff ends.
    private void dropTicket(Ticket ticket) {
        final TicketWindow window = ticket.window;
        synchronized (window) {
            if (window.remove(ticket)) {
                window.ownerHadRoom = false;
                recordFailureLocked(window);
            }
        }
    }

    // Records a refusal or failure under the window's monitor. One while the backoff is in force changes nothing, so an
    // event that refuses several of the window's tickets counts once. A grant whose admission did not throw, or the re-home
    // of a moved bucket, ends the backoff.
    private void recordFailureLocked(TicketWindow window) {
        assert Thread.holdsLock(window);
        final long now = nanoTimeSupplier.getAsLong();
        if (window.inBackoff(now)) {
            return;
        }
        window.failures++;
        window.retryAfterNanos = now + backoffNanos(window.failures);
    }

    private long backoffNanos(int failures) {
        final long base = timings.retryBackoffBase().nanos();
        final long cap = timings.retryBackoffCap().nanos();
        final long unscaled = failures > 30 ? cap : Math.min(cap, base << (failures - 1));
        return (long) (unscaled * (0.5 + 0.5 * jitter.nextDouble()));
    }

    // Admits the bucket's oldest retained request with a ticket's grant, with a permit that removes the admission record and
    // releases to the granting owner when it closes. Nothing admitted, or an admission that threw, closes it at once.
    // Returns false only if the admission threw.
    private boolean admitWithTicket(Ticket ticket) {
        final TicketAdmission admission = new TicketAdmission();
        ticketAdmissions.put(ticket.permitId, admission);
        final Releasable permit = Releasables.releaseOnce(() -> {
            ticketAdmissions.remove(ticket.permitId, admission);
            releaseTo(ticket.owner, ticket.bucketKey, ticket.permitId);
        });
        final OptionalLong admitted;
        try {
            admitted = queueService.admitWithPermit(ticket.bucketKey, permit);
        } catch (Exception e) {
            // Nothing after the queue's poll throws, since its hand-off to GENERIC queues even at shutdown. So a failure
            // here took no request.
            logger.debug("Ticket grant admit failed for bucket [" + ticket.bucketKey + "]", e);
            permit.close();
            return false;
        }
        if (admitted.isPresent() == false) {
            permit.close();
            return true;
        }
        // A search that already finished closed its permit and removed the admission, and this assignment changes nothing.
        admission.taskId = admitted.getAsLong();
        return true;
    }

    // The coordinator's half of its own ring change. For each bucket whose owner changed, it stops counting the tickets
    // outstanding at any node but the new owner and releases them there, which cancels a held ticket, frees a popped one or
    // tombstones one still in flight. Their handlers stay, and a grant of one that could not be released yet still admits.
    // Then it sends fresh tickets to the new owners after a random delay of up to the resend jitter. A bucket that a newer
    // ring moved again is left to that ring's pass.
    private void rehomeTickets(ThrottleOwnerSelector previousRing, ThrottleOwnerSelector currentRing) {
        final Set<String> bucketKeys = new HashSet<>(windows.keySet());
        bucketKeys.addAll(queueService.bucketKeysWithWaiting());
        final List<String> moved = new ArrayList<>();
        for (String bucketKey : bucketKeys) {
            try {
                final DiscoveryNode currentOwner = currentRing.ownerFor(bucketKey).orElse(null);
                if (Objects.equals(previousRing.ownerFor(bucketKey).orElse(null), currentOwner)) {
                    continue;
                }
                if (Objects.equals(ring.get().ownerFor(bucketKey).orElse(null), currentOwner) == false) {
                    continue;
                }
                final TicketWindow window = windows.get(bucketKey);
                if (window != null) {
                    abandonTicketsNotAt(window, currentOwner);
                }
                moved.add(bucketKey);
            } catch (Exception e) {
                logger.debug("Failed to re-home shared-throttle tickets for bucket [" + bucketKey + "]", e);
            }
        }
        if (moved.isEmpty()) {
            return;
        }
        final Runnable resend = () -> {
            for (String bucketKey : moved) {
                ensureTicketsQuietly(bucketKey, "after a ring change");
            }
        };
        final long delayNanos = (long) (jitter.nextDouble() * timings.resendJitter().nanos());
        if (delayNanos == 0) {
            resend.run();
            return;
        }
        try {
            threadPool.schedule(resend, TimeValue.timeValueNanos(delayNanos), ThreadPool.Names.GENERIC);
        } catch (Exception e) {
            // The scheduler is shutting down, so this node is stopping and sends no more tickets.
            logger.debug("Could not schedule shared-throttle tickets after a ring change", e);
        }
    }

    private void abandonTicketsNotAt(TicketWindow window, @Nullable DiscoveryNode owner) {
        final List<Ticket> abandoned = new ArrayList<>();
        synchronized (window) {
            for (Iterator<Ticket> it = window.outstanding.iterator(); it.hasNext();) {
                final Ticket ticket = it.next();
                if (ticket.owner.equals(owner) == false) {
                    it.remove();
                    // Decided here, so a grant handled before the release below is sent still sees it.
                    ticket.releasedOnAbandon = keepsTombstones(ticket.owner);
                    abandoned.add(ticket);
                }
            }
            window.outstandingCount = window.outstanding.size();
            // The only backoff reset a ring change makes, so the new owner's tickets go at once. Accepted. A new owner that
            // has not applied the change yet answers not_owner, and the window backs off once, so its waiting requests wait
            // about 0.5-2 s more, longer if that owner lags by more than a second, while new requests probe and may be
            // admitted first.
            window.clearBackoff();
            // Room that the former owner showed says nothing about the new one, so arrivals join behind the new owner's
            // tickets until one of them is granted at once.
            window.ownerHadRoom = false;
        }
        for (Ticket ticket : abandoned) {
            if (ticket.releasedOnAbandon) {
                releaseTo(ticket.owner, ticket.bucketKey, ticket.permitId);
            }
        }
    }

    // Removes the windows with no outstanding ticket and no backoff in force. A window found retired is fetched again.
    private void pruneIdleWindows() {
        final long now = nanoTimeSupplier.getAsLong();
        for (TicketWindow window : windows.values()) {
            synchronized (window) {
                if (window.outstanding.isEmpty() && window.inBackoff(now) == false) {
                    window.retired = true;
                    windows.remove(window.bucketKey, window);
                }
            }
        }
    }

    /**
     * One bucket's outstanding tickets from this coordinator, with its backoff. Every field is guarded by its monitor,
     * except the volatile ones, which join-behind reads without it.
     */
    private static final class TicketWindow {
        final String bucketKey;
        // In the order the tickets were created, which is usually their order in the owner's FIFO, though holds sent close
        // together can arrive in either order. A re-attach keeps its entry, as the owner keeps the ticket's place for the
        // grace. Accepted. A re-attach that reaches the owner after the grace joins its tail but keeps its entry here, so a
        // later trim can keep it and drop a ticket that waits ahead of it.
        private final Set<Ticket> outstanding = new LinkedHashSet<>();
        private int failures;
        private long retryAfterNanos;
        private boolean retired;
        volatile int outstandingCount;
        // Set by a ticket granted without waiting, which shows the owner has room, so arrivals probe instead of joining
        // behind. A popped grant, any other ticket outcome or failure, a denied probe or a re-home clears it.
        volatile boolean ownerHadRoom;

        TicketWindow(String bucketKey) {
            this.bucketKey = bucketKey;
        }

        // Whether this window still waits after a failure.
        private boolean inBackoff(long nowNanos) {
            return failures > 0 && nowNanos - retryAfterNanos < 0;
        }

        private void clearBackoff() {
            failures = 0;
            retryAfterNanos = 0;
        }

        // Stops counting a ticket. Returns whether it was counted.
        private boolean remove(Ticket ticket) {
            final boolean removed = outstanding.remove(ticket);
            outstandingCount = outstanding.size();
            return removed;
        }

        // How many outstanding tickets were created before this one.
        private int olderThan(Ticket ticket) {
            int older = 0;
            for (Ticket other : outstanding) {
                if (other == ticket) {
                    break;
                }
                older++;
            }
            return older;
        }
    }

    /** One ticket of this coordinator, with its bucket, permit id, the owner it was sent to and its window. */
    private static final class Ticket {
        final String bucketKey;
        final String permitId;
        final DiscoveryNode owner;
        final TicketWindow window;
        // Guarded by the window's monitor. Set when a ring change released this ticket at its owner.
        private boolean releasedOnAbandon;

        Ticket(String bucketKey, String permitId, DiscoveryNode owner, TicketWindow window) {
            this.bucketKey = bucketKey;
            this.permitId = permitId;
            this.owner = owner;
            this.window = window;
        }
    }

    /**
     * The response handler of a ticket sent to another node. It settles once, by the first of the owner's answer and a
     * transport failure, and a response it handled is never also treated as a failure. Its handling never throws into
     * the transport.
     */
    private final class RemoteTicket implements TransportResponseHandler<AcquirePermitResponse> {
        private final Ticket ticket;
        private final AtomicBoolean settled = new AtomicBoolean();

        RemoteTicket(Ticket ticket) {
            this.ticket = ticket;
        }

        @Override
        public AcquirePermitResponse read(StreamInput in) throws IOException {
            return new AcquirePermitResponse(in);
        }

        @Override
        public void handleResponse(AcquirePermitResponse response) {
            if (settled.compareAndSet(false, true) == false) {
                return;
            }
            try {
                onRemoteTicketAnswer(ticket, response);
            } catch (Exception e) {
                logger.warn("Failed to apply a shared-throttle ticket answer for bucket [" + ticket.bucketKey + "]", e);
            }
        }

        @Override
        public void handleException(TransportException exp) {
            if (settled.compareAndSet(false, true) == false) {
                return;
            }
            try {
                onTicketFailure(ticket, exp);
            } catch (Exception e) {
                logger.warn("Failed to apply a shared-throttle ticket failure for bucket [" + ticket.bucketKey + "]", e);
            }
        }

        @Override
        public String executor() {
            return ThreadPool.Names.SAME;
        }
    }

    private void onRemoteTicketAnswer(Ticket ticket, AcquirePermitResponse response) {
        noteOwnerAnswer(ticket.owner, response);
        if (response.ownerHandlesHolds == false) {
            // The owner ignored hold and answered like a probe, so this incarnation gets no more tickets. Its grant admits
            // nothing, since its permit is checked by task id there, which finds no task.
            logger.debug("Owner [{}] ignored a held acquire for bucket [{}]", ticket.owner.getId(), ticket.bucketKey);
            if (response.granted) {
                sendRelease(ticket.owner, ticket.bucketKey, ticket.permitId);
            }
            synchronized (ticket.window) {
                ticket.window.remove(ticket);
            }
            return;
        }
        onTicketAnswer(ticket, response.outcome(), response.queued);
    }

    /** One of this coordinator's tickets held by its own tracker. Its answers run on GENERIC, and it never expires. */
    private final class LocalTicket implements Holder {
        private final Ticket ticket;

        LocalTicket(Ticket ticket) {
            this.ticket = ticket;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public long replyTimeoutNanos() {
            return SharedThrottleTracker.NO_REPLY_TIMEOUT;
        }

        @Override
        public void answer(TicketOutcome outcome, boolean queued) {
            // On GENERIC, so a release that pops this ticket never runs its admission, or the release that admission may
            // lead to, on its own stack. In the empty context, so nothing of the request that freed the slot rides along.
            // GENERIC queues even at shutdown.
            final Runnable onAnswer = () -> {
                try {
                    onTicketAnswer(ticket, outcome, queued);
                } catch (Exception e) {
                    logger.warn("Failed to apply a local shared-throttle ticket answer for bucket [" + ticket.bucketKey + "]", e);
                }
            };
            try (ThreadContext.StoredContext ignored = emptyContext.get()) {
                threadPool.executor(ThreadPool.Names.GENERIC).execute(onAnswer);
            }
        }
    }

    // A ticket-admitted search, by its ticket's permit id. ASSIGNING until the admission reports its task id.
    private static final class TicketAdmission {
        static final long ASSIGNING = Long.MIN_VALUE;
        volatile long taskId = ASSIGNING;
    }

    // The bucket's shared_limit in the applied cluster state, or UNSET_LIMIT before the first cluster state, or if its group
    // is gone or has no valid one. An owner pops tickets against it, while a probe is granted under its request's limit.
    private int currentSharedLimit(String bucketKey) {
        if (ringInitialized == false) {
            return WorkloadGroupThrottleSettings.UNSET_LIMIT;
        }
        final WorkloadGroup workloadGroup = appliedGroup(bucketKey);
        return workloadGroup == null
            ? WorkloadGroupThrottleSettings.UNSET_LIMIT
            : sharedLimitOrUnset(workloadGroup.getMutableWorkloadGroupFragment().getThrottling());
    }

    @Nullable
    private WorkloadGroup appliedGroup(String bucketKey) {
        return clusterService.state().metadata().workloadGroups().get(WorkloadGroupService.groupIdOf(bucketKey));
    }

    // OWNER-SIDE release of a permit id. It frees a recorded permit and pops the bucket's FIFO head into the slot. Otherwise
    // it cancels a ticket with the id, if any, and tombstones the id, so a stale acquire with it is refused. Package-private
    // for tests.
    void handleRelease(ReleasePermitRequest request) {
        final List<TicketAnswer> answers = new ArrayList<>(0);
        tracker.release(request.bucketKey, request.permitId, ownerView, answers);
        deliver(answers);
    }

    // Message-less markers, since WorkloadGroupService composes the user-facing 429. A denial means the bucket is at
    // its shared limit, or tickets wait there. Package-private for tests.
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

    /**
     * Number of tickets this node holds attached for {@code bucketKey}, whoever sent them. Public only for cross-package
     * tests ({@code WlmClusterThrottlingIT}).
     */
    public int ownedHeldTickets(String bucketKey) {
        return tracker.attachedTickets(bucketKey);
    }

    // Visible for tests.
    int heldTickets(String bucketKey) {
        return tracker.attachedTickets(bucketKey);
    }

    // Visible for tests. The tickets this coordinator counts as outstanding for the bucket.
    int outstandingTickets(String bucketKey) {
        final TicketWindow window = windows.get(bucketKey);
        return window == null ? 0 : window.outstandingCount;
    }

    // Visible for tests. The ticket windows this coordinator keeps, which the maintenance pass prunes once idle.
    int ticketWindowCount() {
        return windows.size();
    }

    // Visible for tests.
    int pendingReleaseCount() {
        return pendingReleaseCount.get();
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
     * Reading rules. A field that every build sending its message has always sent is read strictly ({@code require*}), so
     * a malformed message fails while decoding rather than being guessed. That covers the 3.10 fields of ACQUIRE, RELEASE
     * and CHECK_TASKS. A field added to a message an older build already sends must be read with a default that keeps the
     * older behavior, such as ACQUIRE's {@code hold} and {@code hold_timeout_ms}, its answer's {@code expired},
     * {@code cancelled} and {@code queued}, and CHECK_TASKS' {@code permit_ids}. Every acquire answer must also keep
     * writing {@code expired}, since a coordinator reads its absence as an owner that ignores hold. It may be read strictly behind a
     * stream-version gate only if every build of the gated version sends it, since the stream version is the negotiated
     * minimum and cannot tell builds of one version apart. Use only types {@code readGenericValue} knows (String, Integer,
     * Long, Boolean, List, Map).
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

    // Fields added after 3.10. Absent means the default (a 3.10 peer never sends them), but a present value must have the
    // field's type.
    private static boolean optionalBoolean(Map<String, Object> body, String key, boolean absent) {
        return body.containsKey(key) ? requireBoolean(body, key) : absent;
    }

    private static long optionalLong(Map<String, Object> body, String key, long absent) {
        return body.containsKey(key) ? requireNumber(body, key).longValue() : absent;
    }

    // A bounded list. A task check carries at most MAX_TASKS_PER_CHECK entries.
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
     * {@code owner -> coord}: which of these permits' searches are still active. At most {@link #MAX_TASKS_PER_CHECK}
     * entries, so the coordinator performs map lookups without constructing task information. An entry names a probe's
     * search by task id, or a ticket's permit by permit id, with task id {@link SharedThrottleTracker#TICKET_TASK_ID} (see
     * {@link #checkTasks}).
     */
    static final class TaskCheckRequest extends TransportRequest {
        static final String KEY_COORDINATOR = "coordinator_node_id";
        static final String KEY_TASK_IDS = "task_ids";
        // Aligned with task_ids, "" for an entry checked by task id. Written only when some entry is checked by permit id,
        // and a request without it checks every entry by task id.
        static final String KEY_PERMIT_IDS = "permit_ids";

        final String coordinatorId;
        final long[] taskIds;
        @Nullable
        final String[] permitIds;

        TaskCheckRequest(String coordinatorId, long[] taskIds) {
            this(coordinatorId, taskIds, null);
        }

        TaskCheckRequest(String coordinatorId, long[] taskIds, @Nullable String[] permitIds) {
            assert permitIds == null || permitIds.length == taskIds.length : "permit ids must align with task ids";
            this.coordinatorId = coordinatorId;
            this.taskIds = taskIds;
            this.permitIds = permitIds;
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
            if (body.containsKey(KEY_PERMIT_IDS)) {
                final List<?> permits = requireList(body, KEY_PERMIT_IDS, MAX_TASKS_PER_CHECK);
                if (permits.size() != taskIds.length) {
                    throw new IllegalStateException(
                        "wlm shared-throttle: key ["
                            + KEY_PERMIT_IDS
                            + "] has "
                            + permits.size()
                            + " entries for "
                            + taskIds.length
                            + " tasks"
                    );
                }
                this.permitIds = new String[permits.size()];
                for (int i = 0; i < permitIds.length; i++) {
                    permitIds[i] = requireElement(permits.get(i), String.class, KEY_PERMIT_IDS);
                }
            } else {
                this.permitIds = null;
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            final List<Long> ids = Arrays.stream(taskIds).boxed().toList();
            if (permitIds == null) {
                writeBody(out, Map.of(KEY_COORDINATOR, coordinatorId, KEY_TASK_IDS, ids));
            } else {
                writeBody(out, Map.of(KEY_COORDINATOR, coordinatorId, KEY_TASK_IDS, ids, KEY_PERMIT_IDS, List.of(permitIds)));
            }
        }
    }

    /** {@code coord -> owner}: whether each entry's search is still active (see {@link TaskCheckRequest}), in request order. */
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

    /**
     * {@code coord -> owner}: admit one request under {@code sharedLimit}. A probe is answered at once. With {@code hold}
     * it is a ticket, which the owner may hold until it can grant it.
     */
    static final class AcquirePermitRequest extends TransportRequest {
        static final String KEY_BUCKET = "bucket_key";
        static final String KEY_SHARED_LIMIT = "shared_limit";
        static final String KEY_PERMIT_ID = "permit_id";
        // The coordinator's ephemeral id, for the purge on its removal, membership and the expiry check.
        static final String KEY_COORDINATOR = "coordinator_node_id";
        // The coordinator's search task, checked with CHECK_TASKS once the permit outlives its TTL. A ticket names no task
        // and sends SharedThrottleTracker.TICKET_TASK_ID.
        static final String KEY_COORDINATOR_TASK_ID = "coordinator_task_id";
        // Whether the owner may hold the acquire as a ticket. Added after 3.10, so a missing key reads as false.
        static final String KEY_HOLD = "hold";
        // The requester's timeout for a ticket, in milliseconds. Written only with hold, and a missing key reads as
        // DEFAULT_HOLD_TIMEOUT_MILLIS.
        static final String KEY_HOLD_TIMEOUT = "hold_timeout_ms";

        final String bucketKey;
        final int sharedLimit;
        final String permitId;
        // Not on the wire: the owner applies its own PERMIT_TTL_NANOS to every acquire it decodes. Only in-memory requests
        // (tests, the local short-circuit) carry another value.
        final long ttlNanos;
        final String coordinatorId;
        final long coordinatorTaskId;
        final boolean hold;
        // Between 0 and MAX_HOLD_TIMEOUT_MILLIS.
        final long holdTimeoutMillis;

        AcquirePermitRequest(
            String bucketKey,
            int sharedLimit,
            String permitId,
            long ttlNanos,
            String coordinatorId,
            long coordinatorTaskId,
            boolean hold
        ) {
            this(bucketKey, sharedLimit, permitId, ttlNanos, coordinatorId, coordinatorTaskId, hold, DEFAULT_HOLD_TIMEOUT_MILLIS);
        }

        AcquirePermitRequest(
            String bucketKey,
            int sharedLimit,
            String permitId,
            long ttlNanos,
            String coordinatorId,
            long coordinatorTaskId,
            boolean hold,
            long holdTimeoutMillis
        ) {
            this.bucketKey = bucketKey;
            this.sharedLimit = sharedLimit;
            this.permitId = permitId;
            this.ttlNanos = ttlNanos;
            this.coordinatorId = coordinatorId;
            this.coordinatorTaskId = coordinatorTaskId;
            this.hold = hold;
            this.holdTimeoutMillis = clampHoldTimeout(holdTimeoutMillis);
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
            this.hold = optionalBoolean(body, KEY_HOLD, false);
            this.holdTimeoutMillis = clampHoldTimeout(optionalLong(body, KEY_HOLD_TIMEOUT, DEFAULT_HOLD_TIMEOUT_MILLIS));
        }

        // A value outside the range is clamped rather than refused. At most half the tombstone TTL keeps every requester
        // timeout within the TTL, so a tombstone outlives an acquire that its own release overtook.
        private static long clampHoldTimeout(long holdTimeoutMillis) {
            return Math.max(0, Math.min(MAX_HOLD_TIMEOUT_MILLIS, holdTimeoutMillis));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            final Map<String, Object> body = new HashMap<>();
            body.put(KEY_BUCKET, bucketKey);
            body.put(KEY_SHARED_LIMIT, sharedLimit);
            body.put(KEY_PERMIT_ID, permitId);
            body.put(KEY_COORDINATOR, coordinatorId);
            body.put(KEY_COORDINATOR_TASK_ID, coordinatorTaskId);
            body.put(KEY_HOLD, hold);
            if (hold) {
                body.put(KEY_HOLD_TIMEOUT, holdTimeoutMillis);
            }
            writeBody(out, body);
        }

        // A held acquire is a cancellable task, so a closed channel or _tasks/_cancel ends the hold at the next pop or
        // maintenance pass. It has no children. Its description names the coordinator by the ephemeral id the owner matches
        // it on, which _cluster/state/nodes maps to its node.
        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            if (hold == false) {
                return super.createTask(id, type, action, parentTaskId, headers);
            }
            final String description = "held shared throttle acquire for workload group ["
                + WorkloadGroupService.groupIdOf(bucketKey)
                + "] from coordinator with ephemeral id ["
                + coordinatorId
                + "]";
            return new CancellableTask(id, type, action, description, parentTaskId, headers) {
                @Override
                public boolean shouldCancelChildrenOnCancellation() {
                    return false;
                }
            };
        }
    }

    /**
     * {@code owner -> coord}: one outcome, at most one of {@code granted}, {@code not_owner} (the answering node does not
     * own the bucket), {@code expired} (a ticket's hold deadline passed, and it keeps its place for the re-attach grace)
     * and {@code cancelled} (a ticket ended without a permit). None of them means denied. {@code queued} says whether a
     * granted ticket waited in the FIFO. This build writes every key on every answer. A 3.10 coordinator reads only the
     * first two, and a 3.10 owner writes only those.
     */
    static final class AcquirePermitResponse extends TransportResponse {
        static final String KEY_GRANTED = "granted";
        static final String KEY_NOT_OWNER = "not_owner";
        // Written on every acquire answer, probes included. A coordinator reads its absence as an owner that ignores hold, and
        // then stops ticketing it and deferring releases to it (see ownerHandlesHolds), so a later build must keep writing it.
        static final String KEY_EXPIRED = "expired";
        static final String KEY_CANCELLED = "cancelled";
        static final String KEY_QUEUED = "queued";

        static final AcquirePermitResponse GRANTED = new AcquirePermitResponse(true, false, false, false, false);
        // A ticket that waited in the FIFO and was popped.
        static final AcquirePermitResponse GRANTED_FROM_QUEUE = new AcquirePermitResponse(true, false, false, false, true);
        static final AcquirePermitResponse DENIED = new AcquirePermitResponse(false, false, false, false, false);
        static final AcquirePermitResponse NOT_OWNER = new AcquirePermitResponse(false, true, false, false, false);
        static final AcquirePermitResponse EXPIRED = new AcquirePermitResponse(false, false, true, false, false);
        static final AcquirePermitResponse CANCELLED = new AcquirePermitResponse(false, false, false, true, false);

        final boolean granted;
        final boolean notOwner;
        final boolean expired;
        final boolean cancelled;
        // On a grant, whether the ticket waited in the owner's FIFO. A grant that did not wait tells the coordinator that the
        // owner has room, so new requests can ask it instead of waiting behind the tickets. Absent reads as true.
        final boolean queued;
        // Not on the wire. Whether the answering owner handles held acquires, which it shows by writing the expired key.
        final boolean ownerHandlesHolds;

        AcquirePermitResponse(boolean granted, boolean notOwner, boolean expired, boolean cancelled, boolean queued) {
            assert outcomes(granted, notOwner, expired, cancelled) <= 1 : "an acquire answer carries at most one outcome";
            this.granted = granted;
            this.notOwner = notOwner;
            this.expired = expired;
            this.cancelled = cancelled;
            this.queued = queued;
            this.ownerHandlesHolds = true;
        }

        AcquirePermitResponse(StreamInput in) throws IOException {
            final Map<String, Object> body = readBody(in);
            this.granted = requireBoolean(body, KEY_GRANTED);
            this.notOwner = requireBoolean(body, KEY_NOT_OWNER);
            this.ownerHandlesHolds = body.containsKey(KEY_EXPIRED);
            this.expired = optionalBoolean(body, KEY_EXPIRED, false);
            this.cancelled = optionalBoolean(body, KEY_CANCELLED, false);
            this.queued = optionalBoolean(body, KEY_QUEUED, true);
            if (outcomes(granted, notOwner, expired, cancelled) > 1) {
                throw new IllegalStateException("wlm shared-throttle: an acquire answer carries more than one outcome " + body);
            }
        }

        private static int outcomes(boolean granted, boolean notOwner, boolean expired, boolean cancelled) {
            return (granted ? 1 : 0) + (notOwner ? 1 : 0) + (expired ? 1 : 0) + (cancelled ? 1 : 0);
        }

        /** The answer for a ticket outcome. {@code queued} applies to a grant. */
        static AcquirePermitResponse of(TicketOutcome outcome, boolean queued) {
            return switch (outcome) {
                case GRANTED -> queued ? GRANTED_FROM_QUEUE : GRANTED;
                case DENIED -> DENIED;
                case NOT_OWNER -> NOT_OWNER;
                case EXPIRED -> EXPIRED;
                case CANCELLED -> CANCELLED;
            };
        }

        TicketOutcome outcome() {
            if (granted) {
                return TicketOutcome.GRANTED;
            }
            if (notOwner) {
                return TicketOutcome.NOT_OWNER;
            }
            if (expired) {
                return TicketOutcome.EXPIRED;
            }
            return cancelled ? TicketOutcome.CANCELLED : TicketOutcome.DENIED;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            writeBody(
                out,
                Map.of(KEY_GRANTED, granted, KEY_NOT_OWNER, notOwner, KEY_EXPIRED, expired, KEY_CANCELLED, cancelled, KEY_QUEUED, queued)
            );
        }
    }

    /**
     * {@code coord -> owner}: fire-and-forget, drop a permit id. It frees a recorded permit, and otherwise cancels a ticket
     * with the id, if any, and tombstones the id.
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
}
