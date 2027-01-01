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
import org.opensearch.common.Nullable;
import org.opensearch.common.lease.Releasable;
import org.opensearch.wlm.WorkloadGroupSharedThrottleService.AcquirePermitRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Owner-side state of {@code shared_limit} buckets, the cluster-wide sibling of {@link WorkloadGroupThrottleTracker}.
 * Acquire and release arrive as separate RPCs from a coordinator, so each grant is a permit with an id and a TTL rather
 * than a self-releasing {@link Releasable}.
 * <p>
 * <b>Permits.</b> A bucket's in-flight count is the size of its permit map, so a stale or repeated release can never
 * decrement another request's permit. Check-then-add runs inside one {@link ConcurrentHashMap#compute} per bucket, so
 * racing coordinators can never push a bucket over its limit. Each permit records its coordinator's ephemeral id, which
 * {@link #releaseAllFrom} uses to drop a departed coordinator's permits. An expired permit stays counted while its
 * coordinator is checked. A probe's permit, acquired for one search, is checked by that search's task id. A ticket's
 * permit is checked by its permit id, since its coordinator decides which request it admits.
 * <p>
 * <b>Tickets.</b> A held ACQUIRE (a ticket) waits in a per-bucket FIFO beside the permit map and changes in the same
 * compute. An attached ticket has a {@link TicketHolder} to answer. A ticket whose hold deadline passed is detached and
 * keeps its place for a short grace, during which the same coordinator incarnation can re-attach it with the same permit
 * id. Every compute that takes an {@link OwnerView}, except a settle that drains the bucket, runs the pop loop, which
 * grants attached tickets in FIFO order while the node owns the bucket and fewer permits are recorded than the owner's
 * live limit. A hold the bucket can queue is granted at once only while no ticket is attached and the bucket has room
 * under both its request's and the live limit. A probe, or a hold the bucket cannot queue, is granted only while no
 * ticket is attached and the bucket has room under its request's limit. So no grant passes a waiting ticket. Accepted. A
 * detached ticket neither blocks a grant nor is popped, so a slot that frees during its re-attach round trip can go to a
 * later ticket or a probe first. After a pause of this node longer than a ticket's remaining deadline, the first settle
 * can detach tickets before the releases that arrived during the pause apply, so that burst of slots goes to later
 * tickets, local tickets or probes first.
 * <p>
 * <b>Tombstones.</b> A RELEASE that removes no permit tombstones its id in the bucket, so an ACQUIRE with that id that
 * arrives later, overtaken by its own RELEASE, is refused instead of recording a permit nobody releases.
 * <p>
 * <b>Answers.</b> A compute never answers a holder itself. It takes the holder (clears it or removes its ticket) and adds
 * a {@link TicketAnswer} to the caller's list, which the caller delivers after the compute returns. Taking a holder
 * happens inside one compute, so each holder is answered exactly once.
 * <p>
 * Invariants, for each bucket.
 * <ul>
 *   <li><b>O1.</b> The in-flight count counts recorded permits only. Tickets and tombstones never count.</li>
 *   <li><b>O2.</b> After a compute that runs the pop loop, on an owned bucket with a live limit of at least 1, no
 *       ticket is attached unless at least that many permits are recorded. A raised limit, a regained bucket or a purge
 *       can break this until the next such compute, which the owner's settle provides.</li>
 *   <li><b>O3.</b> A pop never records past the live limit, an immediate grant of a hold the bucket can queue never
 *       past the smaller of its request's limit and the live limit, and any other grant never past its request's
 *       limit.</li>
 *   <li><b>O4.</b> Pops take attached tickets in FIFO order, and a detached ticket keeps its place until its grace ends.</li>
 *   <li><b>O5.</b> Every holder is answered exactly once.</li>
 *   <li><b>O6.</b> A permit id is at most one of permit, ticket or tombstone, and a tombstoned id becomes neither while
 *       its tombstone lasts.</li>
 *   <li><b>O7.</b> A ticket is appended only while the bucket is owned and holdable and its coordinator is a member. The
 *       settle drains a ticket that later violates this.</li>
 *   <li><b>O8.</b> Attached tickets per coordinator incarnation never exceed {@link Limits#maxHeldPerCoordinator}.</li>
 * </ul>
 * A bucket entry exists only while it holds a permit, a ticket or a tombstone, so memory scales with active buckets.
 * {@link #bucketsToSettle} lists the keys whose entry holds a ticket or a tombstone.
 * <p>
 * Expired permits are found by an O(size) scan, which a saturated bucket skips while its cached earliest expiry
 * ({@code minExpiry}) is still in the future. Pending checks and short extensions after failed checks also skip scans,
 * keeping denied acquires O(1) under sustained load.
 * <p>
 * Thread safety. Bucket state is written only inside a compute on its key, and read only there except its permits,
 * which {@link #inFlight} and {@link #pendingChecks} read without the lock. A compute is a leaf. The
 * {@link OwnerView} and {@link TicketHolder} methods it calls must be lock-free and must not throw, and it only touches
 * {@link #bucketsToSettle} besides its own entry, so the lock order is a tracker bin, then a bin of that set.
 */
final class SharedThrottleTracker {

    private static final Logger logger = LogManager.getLogger(SharedThrottleTracker.class);

    /**
     * Task id recorded for a ticket's permit. It names no task, since the ticket's coordinator admits its oldest waiting
     * request with it, so the permit is checked by permit id. TaskManager ids are positive.
     */
    static final long TICKET_TASK_ID = -1L;

    /** {@link TicketHolder#replyTimeoutNanos} of a local ticket, which no transport timeout races, so it never expires. */
    static final long NO_REPLY_TIMEOUT = Long.MAX_VALUE;

    // Deadline of an attached ticket that never expires.
    private static final long NO_DEADLINE = Long.MAX_VALUE;

    /** How the owner answers a held acquire, at once or after holding it. */
    enum TicketOutcome {
        GRANTED,
        DENIED,
        NOT_OWNER,
        EXPIRED,
        CANCELLED
    }

    /** The immediate result of {@link SharedThrottleTracker#hold}. Every value but {@link #HELD} is the holder's answer, sent at once. */
    enum HoldDecision {
        GRANTED,
        HELD,
        DENIED,
        NOT_OWNER,
        CANCELLED
    }

    /** What a {@link SharedThrottleTracker#release(String, String, OwnerView, List)} removed. Any result but PERMIT tombstoned the id. */
    enum ReleaseResult {
        PERMIT,
        TICKET,
        TOMBSTONED
    }

    /**
     * What answers an attached ticket, a transport channel or a local callback. {@link #isCancelled} runs inside bucket
     * computes, so it must be lock-free and must not throw. {@link #replyTimeoutNanos} is read once before a hold's
     * compute, so a throw there fails the hold before any state changes.
     */
    interface TicketHolder {
        /** Whether the held request's task was cancelled, so its ticket is removed instead of popped. */
        boolean isCancelled();

        /**
         * The requester's timeout for this held request, which the owner ends the hold before. At most half the tombstone
         * TTL for a remote one, so a tombstone outlives it. {@link SharedThrottleTracker#NO_REPLY_TIMEOUT} for a local
         * ticket, which never expires.
         */
        long replyTimeoutNanos();
    }

    /** One answer a compute collected for its caller to deliver after the compute returns. */
    record TicketAnswer(String bucketKey, String permitId, TicketHolder holder, TicketOutcome outcome) {
    }

    /** The owner's view of a bucket, read inside computes. Every method must be lock-free and must not throw. */
    interface OwnerView {
        /** Whether the owner applied its first cluster state, so a hold for a bucket it does not own is NOT_OWNER. */
        boolean ringInitialized();

        boolean owns(String bucketKey);

        /** The owner's applied {@code shared_limit} for the bucket, below 1 when unset. */
        int liveLimit(String bucketKey);

        /** Whether a ticket may wait in the bucket. It implies {@link #owns} and a live limit of at least 1. */
        boolean holdable(String bucketKey);

        /** Whether the coordinator incarnation is in the owner's applied membership. */
        boolean isMember(String coordinatorId);
    }

    /**
     * The owner's bounds and timings for tickets and tombstones.
     *
     * @param holdDeadlineNanos       the longest a ticket stays attached before it is answered EXPIRED
     * @param holdDeadlineMarginNanos how long before its requester's timeout a ticket's deadline ends at the latest
     * @param reattachGraceNanos      how long a detached ticket keeps its place for a re-attach
     * @param tombstoneTtlNanos       how long a tombstone lasts
     * @param ticketFirstCheckNanos   how soon after it is recorded a permit checked by permit id is first checked
     * @param maxHeldPerCoordinator   attached tickets per bucket and coordinator incarnation
     * @param maxTombstones           tombstones per bucket, beyond which the oldest is evicted
     */
    record Limits(long holdDeadlineNanos, long holdDeadlineMarginNanos, long reattachGraceNanos, long tombstoneTtlNanos,
        long ticketFirstCheckNanos, int maxHeldPerCoordinator, int maxTombstones) {
    }

    /**
     * Per-bucket state, only accessed under the outer map's per-key lock, except {@code permits}, which
     * {@link #inFlight} and {@link #pendingChecks} read without it. {@code minExpiry} is a lower bound on the earliest
     * permit expiry. It is tightened on insert and renewal, recomputed on scan, and left stale on removal, which can only
     * cost one extra scan, never skip a scan that would free a slot.
     */
    private static final class Bucket {
        final Map<String, Permit> permits = new ConcurrentHashMap<>();
        long minExpiry = Long.MAX_VALUE;
        // The FIFO in insertion order, attached and detached tickets alike.
        final LinkedHashMap<String, Ticket> tickets = new LinkedHashMap<>();
        int attached;
        final Map<String, Integer> attachedByCoordinator = new HashMap<>();
        // Tombstoned permit ids and their expiry. Insertion order is expiry order, since every tombstone lasts one TTL.
        final LinkedHashMap<String, Long> tombstones = new LinkedHashMap<>();
        // Whether bucketsToSettle lists this bucket's key.
        boolean listed;

        boolean isEmpty() {
            return permits.isEmpty() && tickets.isEmpty() && tombstones.isEmpty();
        }
    }

    /**
     * A recorded permit. {@code expiresAt == Long.MAX_VALUE} means a check is pending. {@code byPermitId} marks a
     * ticket's permit, checked by permit id rather than by task id. Every rebuild copies it. Visible for tests.
     */
    record Permit(long expiresAt, long ttlNanos, String coordinatorId, long coordinatorTaskId, boolean byPermitId) {
    }

    // A held ticket. The holder is null while the ticket is detached.
    private static final class Ticket {
        final String permitId;
        final String coordinatorId;
        // TTL of the permit a pop records, from the hold that appended the ticket.
        final long ttlNanos;
        TicketHolder holder;
        long deadlineNanos;
        long graceUntilNanos;

        Ticket(String permitId, String coordinatorId, long ttlNanos) {
            this.permitId = permitId;
            this.coordinatorId = coordinatorId;
            this.ttlNanos = ttlNanos;
        }
    }

    /** An expired permit snapshot. Its identity fences late replies against release, purge, and subsequent checks. */
    static final class ExpiredPermit {
        final String bucketKey;
        final String permitId;
        private final Permit expected;

        private ExpiredPermit(String bucketKey, String permitId, Permit expected) {
            this.bucketKey = bucketKey;
            this.permitId = permitId;
            this.expected = expected;
        }

        String coordinatorId() {
            return expected.coordinatorId();
        }

        long coordinatorTaskId() {
            return expected.coordinatorTaskId();
        }

        /** Whether the coordinator is asked about this permit's id rather than about its task id. */
        boolean byPermitId() {
            return expected.byPermitId();
        }
    }

    // What a compute hands back to its caller, which acts on it after the compute returns.
    private static final class ComputeResult {
        boolean granted;
        HoldDecision decision;
        ReleaseResult released;
        List<ExpiredPermit> expired;

        void collect(List<ExpiredPermit> found) {
            if (found.isEmpty()) {
                return;
            }
            if (expired == null) {
                expired = found;
            } else {
                expired.addAll(found);
            }
        }
    }

    private final Map<String, Bucket> permitsByBucket = new ConcurrentHashMap<>();
    private final Set<String> bucketsToSettle = ConcurrentHashMap.newKeySet();
    private final LongSupplier nanoTimeSupplier;
    private final Consumer<List<ExpiredPermit>> expiredPermitConsumer;
    private final Limits limits;
    // A non-negative random amount each remote hold deadline is shortened by, so expiry waves do not repeat in lockstep.
    // It is read once per remote hold, before the hold's compute.
    private final LongSupplier holdJitterNanos;

    // Expiry scans actually run. Read by tests.
    private final LongAdder pruneScans = new LongAdder();

    SharedThrottleTracker() {
        this(System::nanoTime);
    }

    // Injectable clock for tests.
    SharedThrottleTracker(LongSupplier nanoTimeSupplier) {
        this(nanoTimeSupplier, expired -> {});
    }

    // Visible for tests. The service's default timings, with no deadline jitter.
    SharedThrottleTracker(LongSupplier nanoTimeSupplier, Consumer<List<ExpiredPermit>> expiredPermitConsumer) {
        this(nanoTimeSupplier, expiredPermitConsumer, WorkloadGroupSharedThrottleService.Timings.DEFAULT.trackerLimits(), () -> 0L);
    }

    SharedThrottleTracker(
        LongSupplier nanoTimeSupplier,
        Consumer<List<ExpiredPermit>> expiredPermitConsumer,
        Limits limits,
        LongSupplier holdJitterNanos
    ) {
        this.nanoTimeSupplier = nanoTimeSupplier;
        this.expiredPermitConsumer = expiredPermitConsumer;
        this.limits = limits;
        this.holdJitterNanos = holdJitterNanos;
    }

    /**
     * The probe rule. Admits one request into its bucket if no ticket is attached and fewer than the request's
     * {@code sharedLimit} permits are recorded, with a permit from the request's permit id, TTL, coordinator (an ephemeral
     * node id, for {@link #releaseAllFrom}) and coordinator task id, which its check asks about. An id that is already a
     * permit, a ticket or a tombstone is refused. The pop loop then gives any room left to the FIFO head.
     *
     * @return {@code true} if granted, {@code false} if refused
     */
    boolean tryAcquire(AcquirePermitRequest request, OwnerView view, List<TicketAnswer> answers) {
        final ComputeResult result = new ComputeResult();
        permitsByBucket.compute(request.bucketKey, (key, existing) -> {
            final long now = nanoTimeSupplier.getAsLong();
            final Bucket bucket = existing == null ? new Bucket() : existing;
            pruneTombstones(bucket, now);
            if (isKnownId(bucket, request.permitId) == false) {
                result.granted = grantByProbeRule(
                    key,
                    bucket,
                    request.sharedLimit,
                    request.permitId,
                    newPermit(now, request.ttlNanos, request.coordinatorId, request.coordinatorTaskId, false),
                    now,
                    result
                );
            }
            popLoop(key, bucket, view, now, answers);
            return keep(key, bucket);
        });
        reportExpired(result);
        return result.granted;
    }

    /**
     * A held ACQUIRE (a ticket). It returns at once with every decision but
     * {@link HoldDecision#HELD}. A HELD ticket is answered later through some compute's answers, possibly this one's,
     * since the pop loop that ends this compute can grant it.
     * <ol>
     *   <li>A tombstoned id is CANCELLED, and an id already recorded as a permit is DENIED.</li>
     *   <li>Unless the bucket is holdable and the coordinator a member, a detached ticket with the id is removed and the
     *       hold is answered by the probe rule. That is NOT_OWNER for a bucket this node does not own once its ring is
     *       initialized, else a GRANTED permit checked by permit id, or DENIED.</li>
     *   <li>A detached ticket of the same coordinator incarnation within its grace re-attaches in place, unless that
     *       coordinator already has {@link Limits#maxHeldPerCoordinator} attached tickets here, which is DENIED and drops
     *       the detached ticket. An attached ticket with the id, or a detached one of another incarnation, is DENIED. A
     *       detached ticket past its grace is dropped, and the hold joins the tail like a new one.</li>
     *   <li>With no ticket attached and room under both the request's and the live limit, the permit is recorded and
     *       GRANTED.</li>
     *   <li>A coordinator at its cap is DENIED. Otherwise the ticket is appended. Its deadline is the earlier of
     *       {@link Limits#holdDeadlineNanos} and its requester's timeout less {@link Limits#holdDeadlineMarginNanos},
     *       shortened by a random jitter. A local ticket has none.</li>
     * </ol>
     * A full bucket collects its expired permits for their checks before a ticket attaches, whether new or re-attached,
     * so a lost permit in a bucket with waiting tickets is found without the sweep.
     */
    HoldDecision hold(AcquirePermitRequest request, TicketHolder holder, OwnerView view, List<TicketAnswer> answers) {
        // Read before the compute, so a jitter supplier that throws leaves no ticket behind.
        final long deadlineOffset = deadlineOffset(holder);
        final ComputeResult result = new ComputeResult();
        permitsByBucket.compute(request.bucketKey, (key, existing) -> {
            final long now = nanoTimeSupplier.getAsLong();
            final Bucket bucket = existing == null ? new Bucket() : existing;
            pruneTombstones(bucket, now);
            result.decision = holdInBucket(key, bucket, request, holder, deadlineOffset, view, now, result);
            popLoop(key, bucket, view, now, answers);
            return keep(key, bucket);
        });
        reportExpired(result);
        return result.decision;
    }

    private HoldDecision holdInBucket(
        String key,
        Bucket bucket,
        AcquirePermitRequest request,
        TicketHolder holder,
        long deadlineOffset,
        OwnerView view,
        long now,
        ComputeResult result
    ) {
        final String permitId = request.permitId;
        if (bucket.tombstones.containsKey(permitId)) {
            return HoldDecision.CANCELLED;
        }
        if (bucket.permits.containsKey(permitId)) {
            return HoldDecision.DENIED;
        }
        Ticket existing = bucket.tickets.get(permitId);
        if (existing != null && existing.holder == null && existing.graceUntilNanos <= now) {
            bucket.tickets.remove(permitId);
            existing = null;
        }
        if (view.holdable(key) == false || view.isMember(request.coordinatorId) == false) {
            if (existing != null && existing.holder == null) {
                bucket.tickets.remove(permitId);
                existing = null;
            }
            if (view.ringInitialized() && view.owns(key) == false) {
                return HoldDecision.NOT_OWNER;
            }
            // An attached ticket with the id remains, which the probe rule refuses.
            final Permit permit = newPermit(now, request.ttlNanos, request.coordinatorId, TICKET_TASK_ID, true);
            return grantByProbeRule(key, bucket, request.sharedLimit, permitId, permit, now, result)
                ? HoldDecision.GRANTED
                : HoldDecision.DENIED;
        }
        final int liveLimit = view.liveLimit(key);
        if (existing != null) {
            if (existing.holder != null || existing.coordinatorId.equals(request.coordinatorId) == false) {
                return HoldDecision.DENIED;
            }
            if (attachedBy(bucket, request.coordinatorId) >= limits.maxHeldPerCoordinator()) {
                // The coordinator drops a denied ticket, so its detached entry has nothing left to wait for.
                bucket.tickets.remove(permitId);
                return HoldDecision.DENIED;
            }
            collectExpiredIfFull(key, bucket, liveLimit, now, result);
            attach(bucket, existing, holder, deadlineOffset, now);
            return HoldDecision.HELD;
        }
        if (bucket.attached == 0 && bucket.permits.size() < Math.min(request.sharedLimit, liveLimit)) {
            record(bucket, permitId, newPermit(now, request.ttlNanos, request.coordinatorId, TICKET_TASK_ID, true));
            return HoldDecision.GRANTED;
        }
        if (attachedBy(bucket, request.coordinatorId) >= limits.maxHeldPerCoordinator()) {
            return HoldDecision.DENIED;
        }
        collectExpiredIfFull(key, bucket, liveLimit, now, result);
        final Ticket ticket = new Ticket(permitId, request.coordinatorId, request.ttlNanos);
        bucket.tickets.put(permitId, ticket);
        attach(bucket, ticket, holder, deadlineOffset, now);
        return HoldDecision.HELD;
    }

    /**
     * Removes a permit by id. Otherwise it removes a ticket with that id, answering an attached one CANCELLED, and
     * tombstones the id, so the ACQUIRE of a ticket that a stalled channel delivers later is refused. Otherwise it only
     * tombstones the id, which may create the bucket's entry. On every branch the pop loop then grants waiting tickets up
     * to the live limit.
     */
    ReleaseResult release(String bucketKey, String permitId, OwnerView view, List<TicketAnswer> answers) {
        final ComputeResult result = new ComputeResult();
        permitsByBucket.compute(bucketKey, (key, existing) -> {
            final long now = nanoTimeSupplier.getAsLong();
            final Bucket bucket = existing == null ? new Bucket() : existing;
            pruneTombstones(bucket, now);
            if (bucket.permits.remove(permitId) != null) {
                // minExpiry intentionally left as is (see Bucket).
                result.released = ReleaseResult.PERMIT;
            } else {
                final Ticket ticket = bucket.tickets.remove(permitId);
                if (ticket != null && ticket.holder != null) {
                    final TicketHolder holder = ticket.holder;
                    unattach(bucket, ticket);
                    answers.add(new TicketAnswer(key, permitId, holder, TicketOutcome.CANCELLED));
                }
                tombstone(bucket, permitId, now);
                result.released = ticket == null ? ReleaseResult.TOMBSTONED : ReleaseResult.TICKET;
            }
            popLoop(key, bucket, view, now, answers);
            return keep(key, bucket);
        });
        return result.released;
    }

    /**
     * Drops every permit and ticket of one of {@code coordinatorIds} (ephemeral ids of coordinators that left the
     * cluster), across all buckets, answering attached tickets CANCELLED. It pops nothing, since it runs on the cluster
     * applier thread before any ring swap. The settle that follows every purge, after the swap when there is one, pops the
     * freed slots on GENERIC. An O(total permits and tickets) scan, so only call it on node removal. A bucket that fails is
     * logged and skipped, so the purge always reaches the others.
     */
    void releaseAllFrom(Set<String> coordinatorIds, List<TicketAnswer> answers) {
        if (coordinatorIds.isEmpty()) {
            return;
        }
        for (String bucketKey : permitsByBucket.keySet()) {
            try {
                permitsByBucket.computeIfPresent(bucketKey, (key, bucket) -> {
                    bucket.permits.values().removeIf(permit -> coordinatorIds.contains(permit.coordinatorId()));
                    for (Iterator<Ticket> it = bucket.tickets.values().iterator(); it.hasNext();) {
                        final Ticket ticket = it.next();
                        if (coordinatorIds.contains(ticket.coordinatorId)) {
                            it.remove();
                            if (ticket.holder != null) {
                                final TicketHolder holder = ticket.holder;
                                unattach(bucket, ticket);
                                answers.add(new TicketAnswer(key, ticket.permitId, holder, TicketOutcome.CANCELLED));
                            }
                        }
                    }
                    return keep(key, bucket);
                });
            } catch (RuntimeException e) {
                logger.warn("Failed to purge departed coordinators from shared throttle bucket [" + bucketKey + "]", e);
            }
        }
    }

    /**
     * Settles one bucket, as the owner's periodic pass and its ring hook do.
     * <ul>
     *   <li>On a bucket this node does not own, every ticket is drained and attached ones are answered NOT_OWNER.</li>
     *   <li>On a bucket that is not holdable, every ticket is drained and attached ones are answered DENIED.</li>
     *   <li>Otherwise an attached ticket of a cancelled task or a non-member is removed and answered CANCELLED, and a
     *       detached ticket past its grace or of a non-member is removed. The pop loop runs next, so a ticket that can
     *       take a free slot is granted rather than expired. An attached ticket past its deadline is then detached and
     *       answered EXPIRED, and keeps its place for {@link Limits#reattachGraceNanos}. A bucket with tickets still
     *       attached collects its expired permits for their checks.</li>
     * </ul>
     * Expired tombstones are pruned in every case.
     */
    void settle(String bucketKey, OwnerView view, List<TicketAnswer> answers) {
        final ComputeResult result = new ComputeResult();
        permitsByBucket.computeIfPresent(bucketKey, (key, bucket) -> {
            final long now = nanoTimeSupplier.getAsLong();
            pruneTombstones(bucket, now);
            if (bucket.tickets.isEmpty() == false) {
                if (view.owns(key) == false) {
                    drainTickets(key, bucket, TicketOutcome.NOT_OWNER, answers);
                } else if (view.holdable(key) == false) {
                    drainTickets(key, bucket, TicketOutcome.DENIED, answers);
                } else {
                    settleTickets(key, bucket, view, now, answers, result);
                }
            }
            return keep(key, bucket);
        });
        reportExpired(result);
    }

    private void settleTickets(String key, Bucket bucket, OwnerView view, long now, List<TicketAnswer> answers, ComputeResult result) {
        for (Iterator<Ticket> it = bucket.tickets.values().iterator(); it.hasNext();) {
            final Ticket ticket = it.next();
            final TicketHolder holder = ticket.holder;
            final boolean member = view.isMember(ticket.coordinatorId);
            if (holder == null) {
                if (member == false || ticket.graceUntilNanos <= now) {
                    it.remove();
                }
            } else if (member == false || holder.isCancelled()) {
                it.remove();
                unattach(bucket, ticket);
                answers.add(new TicketAnswer(key, ticket.permitId, holder, TicketOutcome.CANCELLED));
            }
        }
        popLoop(key, bucket, view, now, answers);
        for (Ticket ticket : bucket.tickets.values()) {
            final TicketHolder holder = ticket.holder;
            if (holder != null && ticket.deadlineNanos <= now) {
                unattach(bucket, ticket);
                ticket.graceUntilNanos = now + limits.reattachGraceNanos();
                answers.add(new TicketAnswer(key, ticket.permitId, holder, TicketOutcome.EXPIRED));
            }
        }
        if (bucket.attached > 0 && bucket.minExpiry <= now) {
            result.collect(collectExpired(key, bucket, now));
        }
    }

    /** Drains every ticket of every bucket, answering attached ones with {@code outcome}, as the owner's stop does. */
    void drainAll(TicketOutcome outcome, List<TicketAnswer> answers) {
        for (String bucketKey : permitsByBucket.keySet()) {
            permitsByBucket.computeIfPresent(bucketKey, (key, bucket) -> {
                drainTickets(key, bucket, outcome, answers);
                return keep(key, bucket);
            });
        }
    }

    /** A snapshot of the keys whose bucket holds a ticket or a tombstone, the buckets the owner's pass settles. */
    Set<String> bucketsToSettle() {
        return Set.copyOf(bucketsToSettle);
    }

    /** Collects due task checks across all buckets. An expired permit stays counted until its check frees it. */
    void sweepExpired() {
        final List<ExpiredPermit> expired = new ArrayList<>();
        for (String bucketKey : permitsByBucket.keySet()) {
            permitsByBucket.computeIfPresent(bucketKey, (key, bucket) -> {
                final long now = nanoTimeSupplier.getAsLong();
                if (bucket.minExpiry <= now) {
                    expired.addAll(collectExpired(key, bucket, now));
                }
                return keep(key, bucket);
            });
        }
        if (expired.isEmpty() == false) {
            expiredPermitConsumer.accept(expired);
        }
    }

    /**
     * Applies a check only while its exact pending permit record remains present. An active permit is renewed for its
     * full TTL. An inactive one is removed, and the pop loop gives its slot to the FIFO head.
     */
    void completeCheck(ExpiredPermit expired, boolean active, OwnerView view, List<TicketAnswer> answers) {
        if (active) {
            renew(expired, expired.expected.ttlNanos());
            return;
        }
        permitsByBucket.computeIfPresent(expired.bucketKey, (key, bucket) -> {
            final long now = nanoTimeSupplier.getAsLong();
            if (bucket.permits.get(expired.permitId) == expired.expected) {
                bucket.permits.remove(expired.permitId);
            }
            popLoop(key, bucket, view, now, answers);
            return keep(key, bucket);
        });
    }

    /** A failed check receives a short extension. The next active reply restores the original TTL. */
    void renewForRetry(ExpiredPermit expired, long retryTtlNanos) {
        renew(expired, retryTtlNanos);
    }

    private void renew(ExpiredPermit expired, long extensionNanos) {
        permitsByBucket.computeIfPresent(expired.bucketKey, (key, bucket) -> {
            if (bucket.permits.get(expired.permitId) == expired.expected) {
                final long expiresAt = nanoTimeSupplier.getAsLong() + extensionNanos;
                final Permit previous = expired.expected;
                bucket.permits.put(
                    expired.permitId,
                    new Permit(
                        expiresAt,
                        previous.ttlNanos(),
                        previous.coordinatorId(),
                        previous.coordinatorTaskId(),
                        previous.byPermitId()
                    )
                );
                bucket.minExpiry = Math.min(bucket.minExpiry, expiresAt);
            }
            return keep(key, bucket);
        });
    }

    // Raw number of permit records for a bucket, not filtered by expiry.
    int inFlight(String bucketKey) {
        Bucket bucket = permitsByBucket.get(bucketKey);
        return bucket == null ? 0 : bucket.permits.size();
    }

    // Visible for tests. Permits whose task check is pending (expiresAt == Long.MAX_VALUE, see Permit).
    int pendingChecks() {
        int pending = 0;
        for (Bucket bucket : permitsByBucket.values()) {
            for (Permit permit : bucket.permits.values()) {
                if (permit.expiresAt() == Long.MAX_VALUE) {
                    pending++;
                }
            }
        }
        return pending;
    }

    // Visible for tests.
    int activeBuckets() {
        return permitsByBucket.size();
    }

    // Visible for tests.
    long pruneScanCount() {
        return pruneScans.sum();
    }

    // Visible for tests.
    int attachedTickets(String bucketKey) {
        final BucketState state = bucketState(bucketKey);
        return state == null ? 0 : state.counters().attached();
    }

    // Visible for tests. The FIFO's permit ids, attached and detached.
    List<String> fifoOrder(String bucketKey) {
        final BucketState state = bucketState(bucketKey);
        return state == null ? List.of() : state.fifo().stream().map(TicketState::permitId).toList();
    }

    // Visible for tests.
    boolean isTombstoned(String bucketKey, String permitId) {
        final BucketState state = bucketState(bucketKey);
        return state != null && state.tombstones().containsKey(permitId);
    }

    /** Visible for tests. A ticket as {@link #bucketState} reports it. */
    record TicketState(String permitId, String coordinatorId, boolean attached, long deadlineNanos, long graceUntilNanos) {
    }

    /** Visible for tests. A bucket's counters, as the tracker keeps them beside its FIFO. */
    record Counters(int attached, Map<String, Integer> attachedByCoordinator, boolean listed) {
    }

    /** Visible for tests. A bucket's whole state, copied inside its compute. */
    record BucketState(Map<String, Permit> permits, List<TicketState> fifo, Map<String, Long> tombstones, Counters counters) {
    }

    // Visible for tests. A copy of one bucket's state, or null without an entry.
    @Nullable
    BucketState bucketState(String bucketKey) {
        final BucketState[] state = new BucketState[1];
        permitsByBucket.computeIfPresent(bucketKey, (key, bucket) -> {
            final List<TicketState> fifo = new ArrayList<>(bucket.tickets.size());
            for (Ticket ticket : bucket.tickets.values()) {
                fifo.add(
                    new TicketState(
                        ticket.permitId,
                        ticket.coordinatorId,
                        ticket.holder != null,
                        ticket.deadlineNanos,
                        ticket.graceUntilNanos
                    )
                );
            }
            state[0] = new BucketState(
                Map.copyOf(bucket.permits),
                List.copyOf(fifo),
                new LinkedHashMap<>(bucket.tombstones),
                new Counters(bucket.attached, Map.copyOf(bucket.attachedByCoordinator), bucket.listed)
            );
            return bucket;
        });
        return state[0];
    }

    // The pop loop, which every compute that takes a view runs, except a settle that drains the bucket. While the node owns
    // the bucket and fewer permits are recorded than its live limit, it takes the first attached ticket. A ticket of a
    // cancelled task or of a coordinator that is no longer a member is removed and answered CANCELLED. Any other is removed,
    // its permit recorded, and answered GRANTED. It tests for an attached ticket first, so a bucket without one never reads
    // the ring or the live limit, and an UNSET live limit (below 1) pops nothing.
    private void popLoop(String key, Bucket bucket, OwnerView view, long now, List<TicketAnswer> answers) {
        if (bucket.attached == 0 || view.owns(key) == false) {
            return;
        }
        final int liveLimit = view.liveLimit(key);
        final Iterator<Ticket> fifo = bucket.tickets.values().iterator();
        while (bucket.attached > 0 && bucket.permits.size() < liveLimit && fifo.hasNext()) {
            final Ticket ticket = fifo.next();
            final TicketHolder holder = ticket.holder;
            if (holder == null) {
                // A detached ticket keeps its place and is never popped.
                continue;
            }
            fifo.remove();
            unattach(bucket, ticket);
            if (holder.isCancelled() || view.isMember(ticket.coordinatorId) == false) {
                answers.add(new TicketAnswer(key, ticket.permitId, holder, TicketOutcome.CANCELLED));
            } else {
                record(bucket, ticket.permitId, newPermit(now, ticket.ttlNanos, ticket.coordinatorId, TICKET_TASK_ID, true));
                answers.add(new TicketAnswer(key, ticket.permitId, holder, TicketOutcome.GRANTED));
            }
        }
    }

    // The probe rule. A bucket with at least limit permits first collects its expired ones for their checks, and pending
    // checks keep their Long.MAX_VALUE expiry, which prevents repeated scans. Then permit is recorded if no ticket is
    // attached and fewer than limit permits are recorded.
    private boolean grantByProbeRule(String key, Bucket bucket, int limit, String permitId, Permit permit, long now, ComputeResult result) {
        if (bucket.permits.size() >= limit && bucket.minExpiry <= now) {
            result.collect(collectExpired(key, bucket, now));
        }
        if (bucket.attached > 0 || bucket.permits.size() >= limit) {
            return false;
        }
        record(bucket, permitId, permit);
        return true;
    }

    // Collects the expired permits of a full bucket that a ticket is about to wait in, so a lost permit there is found
    // without the periodic sweep.
    private void collectExpiredIfFull(String key, Bucket bucket, int liveLimit, long now, ComputeResult result) {
        if (bucket.permits.size() >= liveLimit && bucket.minExpiry <= now) {
            result.collect(collectExpired(key, bucket, now));
        }
    }

    // A permit checked by permit id gets its first check sooner than its TTL (see Limits#ticketFirstCheckNanos). Its
    // ttlNanos stays the full TTL, which an active check renews it for.
    private Permit newPermit(long now, long ttlNanos, String coordinatorId, long coordinatorTaskId, boolean byPermitId) {
        final long firstExpiry = byPermitId ? Math.min(ttlNanos, limits.ticketFirstCheckNanos()) : ttlNanos;
        return new Permit(now + firstExpiry, ttlNanos, coordinatorId, coordinatorTaskId, byPermitId);
    }

    private static void record(Bucket bucket, String permitId, Permit permit) {
        bucket.permits.put(permitId, permit);
        if (permit.expiresAt() < bucket.minExpiry) {
            bucket.minExpiry = permit.expiresAt();
        }
    }

    private static boolean isKnownId(Bucket bucket, String permitId) {
        return bucket.permits.containsKey(permitId) || bucket.tickets.containsKey(permitId) || bucket.tombstones.containsKey(permitId);
    }

    private static void attach(Bucket bucket, Ticket ticket, TicketHolder holder, long deadlineOffset, long now) {
        ticket.holder = holder;
        ticket.deadlineNanos = deadlineOffset == NO_DEADLINE ? NO_DEADLINE : now + deadlineOffset;
        ticket.graceUntilNanos = 0;
        bucket.attached++;
        bucket.attachedByCoordinator.merge(ticket.coordinatorId, 1, Integer::sum);
    }

    // Takes the ticket's holder, for a ticket that is being removed or detached.
    private static void unattach(Bucket bucket, Ticket ticket) {
        assert ticket.holder != null : "only an attached ticket is unattached";
        ticket.holder = null;
        bucket.attached--;
        final int remaining = bucket.attachedByCoordinator.get(ticket.coordinatorId) - 1;
        if (remaining == 0) {
            bucket.attachedByCoordinator.remove(ticket.coordinatorId);
        } else {
            bucket.attachedByCoordinator.put(ticket.coordinatorId, remaining);
        }
    }

    private static int attachedBy(Bucket bucket, String coordinatorId) {
        return bucket.attachedByCoordinator.getOrDefault(coordinatorId, 0);
    }

    // How long after it attaches a ticket expires, or NO_DEADLINE for a local ticket, which never does. A remote one waits at
    // most holdDeadlineNanos, and at least holdDeadlineMarginNanos less than its requester's timeout, shortened by the
    // jitter. A requester timeout shorter than the margin leaves no time, so the ticket expires at the next settle.
    private long deadlineOffset(TicketHolder holder) {
        final long replyTimeout = holder.replyTimeoutNanos();
        if (replyTimeout == NO_REPLY_TIMEOUT) {
            return NO_DEADLINE;
        }
        final long margin = limits.holdDeadlineMarginNanos();
        final long bound = replyTimeout > margin ? Math.min(limits.holdDeadlineNanos(), replyTimeout - margin) : 0;
        return Math.max(0, bound - holdJitterNanos.getAsLong());
    }

    private static void drainTickets(String key, Bucket bucket, TicketOutcome outcome, List<TicketAnswer> answers) {
        for (Ticket ticket : bucket.tickets.values()) {
            if (ticket.holder != null) {
                answers.add(new TicketAnswer(key, ticket.permitId, ticket.holder, outcome));
                ticket.holder = null;
            }
        }
        bucket.tickets.clear();
        bucket.attached = 0;
        bucket.attachedByCoordinator.clear();
    }

    // A repeated tombstone moves to the tail with a fresh expiry, which keeps insertion order the expiry order.
    private void tombstone(Bucket bucket, String permitId, long now) {
        bucket.tombstones.remove(permitId);
        bucket.tombstones.put(permitId, now + limits.tombstoneTtlNanos());
        final Iterator<String> oldest = bucket.tombstones.keySet().iterator();
        for (int excess = bucket.tombstones.size() - limits.maxTombstones(); excess > 0; excess--) {
            oldest.next();
            oldest.remove();
        }
    }

    private static void pruneTombstones(Bucket bucket, long now) {
        if (bucket.tombstones.isEmpty()) {
            return;
        }
        final Iterator<Long> expiries = bucket.tombstones.values().iterator();
        while (expiries.hasNext() && expiries.next() <= now) {
            expiries.remove();
        }
    }

    // Ends every compute. It keeps bucketsToSettle listing exactly the keys whose bucket holds a ticket or a tombstone, and
    // drops an empty bucket's entry.
    private Bucket keep(String key, Bucket bucket) {
        final boolean toSettle = bucket.tickets.isEmpty() == false || bucket.tombstones.isEmpty() == false;
        if (toSettle != bucket.listed) {
            if (toSettle) {
                bucketsToSettle.add(key);
            } else {
                bucketsToSettle.remove(key);
            }
            bucket.listed = toSettle;
        }
        return bucket.isEmpty() ? null : bucket;
    }

    private void reportExpired(ComputeResult result) {
        if (result.expired != null) {
            expiredPermitConsumer.accept(result.expired);
        }
    }

    // Runs under the bucket lock. Callbacks run after compute returns, so local checks cannot re-enter it.
    private List<ExpiredPermit> collectExpired(String bucketKey, Bucket bucket, long now) {
        pruneScans.increment();
        final List<ExpiredPermit> expired = new ArrayList<>();
        long min = Long.MAX_VALUE;
        for (Iterator<Entry<String, Permit>> it = bucket.permits.entrySet().iterator(); it.hasNext();) {
            final Entry<String, Permit> entry = it.next();
            Permit permit = entry.getValue();
            if (permit.expiresAt() <= now) {
                permit = new Permit(
                    Long.MAX_VALUE,
                    permit.ttlNanos(),
                    permit.coordinatorId(),
                    permit.coordinatorTaskId(),
                    permit.byPermitId()
                );
                entry.setValue(permit);
                expired.add(new ExpiredPermit(bucketKey, entry.getKey(), permit));
            }
            min = Math.min(min, permit.expiresAt());
        }
        bucket.minExpiry = min;
        return expired;
    }
}
