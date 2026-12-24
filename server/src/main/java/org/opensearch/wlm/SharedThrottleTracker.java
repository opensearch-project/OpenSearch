/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.common.Nullable;
import org.opensearch.common.UUIDs;
import org.opensearch.common.lease.Releasable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Owner-side in-flight counter for {@code shared_limit} buckets, the cluster-wide sibling of
 * {@link WorkloadGroupThrottleTracker}. Acquire and release arrive as separate RPCs from a coordinator, so each grant is
 * a permit with an id and a TTL rather than a self-releasing {@link Releasable}.
 * <ul>
 *   <li><b>Atomic admission:</b> check-then-add runs inside {@link ConcurrentHashMap#compute}, so racing coordinators
 *       can never push a bucket over its limit.</li>
 *   <li><b>Count = size of the permit map</b>, so release and sweep are idempotent by permit id: a stale or repeated
 *       release can never decrement another request's permit.</li>
 *   <li><b>Reservations:</b> an owner-push grant reserves a permit ({@link #reserve}) before the owner knows which request
 *       it admits, and names that request's task once the grant's outcome reports it ({@link #assignTask}).</li>
 *   <li><b>Departed coordinators:</b> each permit records its coordinator's ephemeral id, and {@link #releaseAllFrom}
 *       drops a departed coordinator's permits instead of leaving them until the TTL.</li>
 *   <li><b>TTL:</b> expired permits remain counted while their coordinator tasks are checked. Active tasks renew their
 *       permits. Completed tasks, and tasks waiting in their coordinator's queue, free their slots.</li>
 * </ul>
 * A bucket entry exists only while it holds a permit, so memory scales with concurrently active buckets.
 * <p>
 * Expired permits are found by an O(size) scan, which a saturated bucket skips while its cached earliest expiry
 * ({@code minExpiry}) is still in the future. Pending checks and short extensions after failed checks also skip scans,
 * keeping denied acquires O(1) under sustained load.
 */
final class SharedThrottleTracker {

    /**
     * Per-bucket state, only accessed under the outer map's per-key lock. {@code minExpiry} is a lower bound on the
     * earliest expiry. It is tightened on insert, check completion and task assignment, recomputed on scan, and left
     * stale on release, which can only cost one extra scan, never skip a scan that would free a slot.
     */
    private static final class Bucket {
        final Map<String, Permit> permits = new ConcurrentHashMap<>();
        long minExpiry = Long.MAX_VALUE;
    }

    /** A retained permit; {@code expiresAt == Long.MAX_VALUE} means a task check is already pending. */
    private record Permit(long expiresAt, long ttlNanos, String coordinatorId, long coordinatorTaskId) {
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
    }

    /** A permit reserved for an owner-push grant before the owner knows which request the grant admits. */
    record Reservation(String bucketKey, String permitId) {
    }

    private static final class AcquireResult {
        boolean granted;
        List<ExpiredPermit> expired;
    }

    // Task id of a reservation until assignTask names the task its grant admitted. TaskManager ids are positive, so a
    // reservation that is never assigned or released is freed by its first expiry check, which finds no such task.
    private static final long RESERVATION_TASK_ID = -1L;

    private final Map<String, Bucket> permitsByBucket = new ConcurrentHashMap<>();
    private final LongSupplier nanoTimeSupplier;
    private final Consumer<List<ExpiredPermit>> expiredPermitConsumer;

    // Expiry scans actually run; read by tests.
    private final LongAdder pruneScans = new LongAdder();

    SharedThrottleTracker() {
        this(System::nanoTime);
    }

    // Injectable clock for tests.
    SharedThrottleTracker(LongSupplier nanoTimeSupplier) {
        this(nanoTimeSupplier, expired -> {});
    }

    SharedThrottleTracker(LongSupplier nanoTimeSupplier, Consumer<List<ExpiredPermit>> expiredPermitConsumer) {
        this.nanoTimeSupplier = nanoTimeSupplier;
        this.expiredPermitConsumer = expiredPermitConsumer;
    }

    /**
     * Admits one request into its bucket if fewer than the request's {@code sharedLimit} permits are live. On a grant the
     * owner-side {@link Permit} is created from the request's permit id, TTL, coordinator (an ephemeral node id, for
     * {@link #releaseAllFrom}) and coordinator task id (for expiry checks).
     *
     * @return {@code true} if granted, {@code false} if the bucket is at its limit
     */
    boolean tryAcquire(WorkloadGroupSharedThrottleService.AcquirePermitRequest request) {
        final long now = nanoTimeSupplier.getAsLong();
        final Permit permit = new Permit(now + request.ttlNanos, request.ttlNanos, request.coordinatorId, request.coordinatorTaskId);
        return admit(request.bucketKey, request.sharedLimit, request.permitId, permit, now);
    }

    /**
     * Reserves one slot for an owner-push grant to {@code coordinatorId} if fewer than {@code sharedLimit} permits are live,
     * as {@link #tryAcquire} admits a request. The permit names no task until {@link #assignTask}, and its coordinator's
     * purge frees it like any other permit.
     *
     * @return the reservation, or {@code null} if the bucket is at its limit
     */
    @Nullable
    Reservation reserve(String bucketKey, int sharedLimit, String coordinatorId, long ttlNanos) {
        final long now = nanoTimeSupplier.getAsLong();
        final String permitId = UUIDs.base64UUID();
        final Permit permit = new Permit(now + ttlNanos, ttlNanos, coordinatorId, RESERVATION_TASK_ID);
        return admit(bucketKey, sharedLimit, permitId, permit, now) ? new Reservation(bucketKey, permitId) : null;
    }

    // Records permit if fewer than sharedLimit permits are live, after collecting a full bucket's expired permits for their
    // task checks. Shared by tryAcquire and reserve.
    private boolean admit(String bucketKey, int sharedLimit, String permitId, Permit permit, long now) {
        final AcquireResult result = new AcquireResult();
        permitsByBucket.compute(bucketKey, (k, bucket) -> {
            if (bucket == null) {
                bucket = new Bucket();
            }
            // Pending checks stay counted, and their Long.MAX_VALUE check time prevents repeated scans.
            if (bucket.permits.size() >= sharedLimit && bucket.minExpiry <= now) {
                result.expired = collectExpired(bucketKey, bucket, now);
            }
            if (bucket.permits.size() < sharedLimit) {
                bucket.permits.put(permitId, permit);
                if (permit.expiresAt() < bucket.minExpiry) {
                    bucket.minExpiry = permit.expiresAt();
                }
                result.granted = true;
            }
            return bucket.permits.isEmpty() ? null : bucket;
        });
        if (result.expired != null && result.expired.isEmpty() == false) {
            expiredPermitConsumer.accept(result.expired);
        }
        return result.granted;
    }

    /** Releases a permit by id, a no-op for an unknown or already-released id. Returns whether a slot just freed. */
    boolean release(String bucketKey, String permitId) {
        final boolean[] removed = new boolean[1];
        permitsByBucket.computeIfPresent(bucketKey, (k, bucket) -> {
            removed[0] = bucket.permits.remove(permitId) != null;
            // minExpiry intentionally left as is (see Bucket).
            return bucket.permits.isEmpty() ? null : bucket;
        });
        return removed[0];
    }

    /** As {@link #release(String, String)}, for a reservation. */
    boolean release(Reservation reservation) {
        return release(reservation.bucketKey(), reservation.permitId());
    }

    /**
     * Releases every permit held by one of {@code coordinatorIds} (ephemeral node ids of coordinators that left the
     * cluster), across all buckets. An O(total permits) scan, so only call it on node removal.
     *
     * @return each bucket that lost permits mapped to the number released (empty if none)
     */
    Map<String, Integer> releaseAllFrom(Set<String> coordinatorIds) {
        final Map<String, Integer> releasedByBucket = new HashMap<>();
        if (coordinatorIds.isEmpty()) {
            return releasedByBucket;
        }
        for (String bucketKey : permitsByBucket.keySet()) {
            permitsByBucket.computeIfPresent(bucketKey, (k, bucket) -> {
                int released = 0;
                for (Iterator<Permit> it = bucket.permits.values().iterator(); it.hasNext();) {
                    if (coordinatorIds.contains(it.next().coordinatorId())) {
                        it.remove();
                        released++;
                    }
                }
                if (released > 0) {
                    releasedByBucket.put(bucketKey, released);
                }
                return bucket.permits.isEmpty() ? null : bucket;
            });
        }
        return releasedByBucket;
    }

    /** Collects due task checks across all buckets. An expired permit stays counted until its check frees it. */
    void sweepExpired() {
        final long now = nanoTimeSupplier.getAsLong();
        final List<ExpiredPermit> expired = new ArrayList<>();
        for (String bucketKey : permitsByBucket.keySet()) {
            permitsByBucket.computeIfPresent(bucketKey, (k, bucket) -> {
                if (bucket.minExpiry <= now) {
                    expired.addAll(collectExpired(bucketKey, bucket, now));
                }
                return bucket.permits.isEmpty() ? null : bucket;
            });
        }
        if (expired.isEmpty() == false) {
            expiredPermitConsumer.accept(expired);
        }
    }

    /** Applies a task check only while its exact pending permit record remains present. Returns whether a slot freed. */
    boolean completeCheck(ExpiredPermit expired, boolean active) {
        if (active) {
            renew(expired, expired.expected.ttlNanos());
            return false;
        }
        final boolean[] removed = new boolean[1];
        permitsByBucket.computeIfPresent(expired.bucketKey, (k, bucket) -> {
            if (bucket.permits.get(expired.permitId) == expired.expected) {
                bucket.permits.remove(expired.permitId);
                removed[0] = true;
            }
            return bucket.permits.isEmpty() ? null : bucket;
        });
        return removed[0];
    }

    /** A failed check receives a short extension; the next active reply restores the original TTL. */
    void renewForRetry(ExpiredPermit expired, long retryTtlNanos) {
        renew(expired, retryTtlNanos);
    }

    /**
     * Names the task a reservation's grant admitted, once the grant's outcome reports it, as a new record with a fresh TTL.
     * It applies only while the permit still names no task, so a release or purge that overtook it is never undone, and a
     * check pending on the unassigned permit is fenced by the identity checks of {@link #completeCheck} and
     * {@link #renewForRetry}. Returns whether this call assigned it.
     */
    boolean assignTask(Reservation reservation, long coordinatorTaskId) {
        final String permitId = reservation.permitId();
        final long now = nanoTimeSupplier.getAsLong();
        final boolean[] assigned = new boolean[1];
        permitsByBucket.computeIfPresent(reservation.bucketKey(), (k, bucket) -> {
            final Permit current = bucket.permits.get(permitId);
            if (current != null && current.coordinatorTaskId() == RESERVATION_TASK_ID) {
                final long expiresAt = now + current.ttlNanos();
                bucket.permits.put(permitId, new Permit(expiresAt, current.ttlNanos(), current.coordinatorId(), coordinatorTaskId));
                bucket.minExpiry = Math.min(bucket.minExpiry, expiresAt);
                assigned[0] = true;
            }
            return bucket.permits.isEmpty() ? null : bucket;
        });
        return assigned[0];
    }

    private void renew(ExpiredPermit expired, long extensionNanos) {
        final long expiresAt = nanoTimeSupplier.getAsLong() + extensionNanos;
        permitsByBucket.computeIfPresent(expired.bucketKey, (k, bucket) -> {
            if (bucket.permits.get(expired.permitId) == expired.expected) {
                final Permit previous = expired.expected;
                bucket.permits.put(
                    expired.permitId,
                    new Permit(expiresAt, previous.ttlNanos(), previous.coordinatorId(), previous.coordinatorTaskId())
                );
                bucket.minExpiry = Math.min(bucket.minExpiry, expiresAt);
            }
            return bucket.permits.isEmpty() ? null : bucket;
        });
    }

    // Raw number of permit records for a bucket, not filtered by expiry.
    int inFlight(String bucketKey) {
        Bucket bucket = permitsByBucket.get(bucketKey);
        return bucket == null ? 0 : bucket.permits.size();
    }

    // Visible for tests: permits whose task check is pending (expiresAt == Long.MAX_VALUE, see Permit).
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

    // Runs under the bucket lock; callbacks run after compute returns, so local checks cannot re-enter it.
    private List<ExpiredPermit> collectExpired(String bucketKey, Bucket bucket, long now) {
        pruneScans.increment();
        final List<ExpiredPermit> expired = new ArrayList<>();
        long min = Long.MAX_VALUE;
        for (Iterator<Entry<String, Permit>> it = bucket.permits.entrySet().iterator(); it.hasNext();) {
            final Entry<String, Permit> entry = it.next();
            Permit permit = entry.getValue();
            if (permit.expiresAt() <= now) {
                permit = new Permit(Long.MAX_VALUE, permit.ttlNanos(), permit.coordinatorId(), permit.coordinatorTaskId());
                entry.setValue(permit);
                expired.add(new ExpiredPermit(bucketKey, entry.getKey(), permit));
            }
            min = Math.min(min, permit.expiresAt());
        }
        bucket.minExpiry = min;
        return expired;
    }
}
