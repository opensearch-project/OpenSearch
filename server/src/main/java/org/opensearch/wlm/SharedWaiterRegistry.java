/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.Nullable;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Owner-side registry of the coordinators that wait on each shared bucket this node owns, and of the GRANTs offered to
 * them that await a reply. It sits next to {@link SharedThrottleTracker}, which counts the bucket's permits, and holds no
 * permit itself. {@link WorkloadGroupSharedThrottleService} decides when a waiter is added or removed.
 * <ul>
 *   <li><b>Waiters:</b> for each bucket, the coordinator incarnations (exact {@link DiscoveryNode}, so registration is
 *       idempotent) that retain requests for it, in rotation order. An offer moves a waiter to the tail once it reserves a
 *       slot for it, so freed slots go round-robin. A waiter stays registered after a hand-off, since it may retain more
 *       requests. It is removed when a grant offered to it finds nothing to admit or a remote one fails. A remote waiter
 *       stays if it registered again while that grant was in flight, and the local waiter registers again at once if a
 *       request parked meanwhile. During its brief removal, a slot freed by a release on another thread waits for the next
 *       acquire or registration in the bucket. A waiter is also removed when an offer finds it disconnected, when
 *       its group loses the shared tier, when it leaves the cluster, and when this node loses the bucket. No request
 *       identity is held, since the requests live on their coordinators.</li>
 *   <li><b>Pending grants:</b> a {@link PendingGrant} marks a GRANT that an offer sent to a remote waiter and that awaits
 *       its reply. A remote waiter can be offered a slot only while it has none, so a bulk offer cannot rotate back to one
 *       paused waiter and reserve every shared slot for it. Each marker is a unique token, so a callback from before the
 *       bucket mapped away and back cannot clear a newer one. It also records whether its coordinator registered again
 *       while the grant was in flight, and such a coordinator stays a waiter even if the grant admits nothing, since it
 *       has demand the grant did not see. The local waiter needs no marker, since its grant is consumed synchronously, and
 *       a grant pushed for a denied acquire has none, so its outcome never changes membership.</li>
 * </ul>
 * Locking. {@link LinkedHashSet} is not thread-safe, so every access to a bucket's waiter set runs inside a compute or
 * computeIfPresent of that bucket on the waiter map, whose per-key remapping is the set's only lock. Removing a whole
 * entry and containsKey need no remapping. {@code registeredAgain} is read and written only under that lock for its
 * bucket ({@link #addWaiter} and {@link #resolveUnusedGrant}), so whether a coordinator that registered again stays a
 * waiter is decided atomically with the removal of its marker. When a call holds both maps' locks, the waiter remapping
 * is the outer lock, so the two cannot deadlock. Marker operations outside a waiter remapping need no waiter lock, since
 * a callback resolves only its own marker by identity and finds nothing once that marker is gone. Under a lock nothing
 * calls out of the registry except to read the local node and to evaluate a {@link #removeBucketIf} condition.
 * <p>
 * Bounds. A bucket has an entry only while it has a waiter. A coordinator registers only for a bucket where it retains
 * requests (see {@link WorkloadGroupSharedThrottleService#REGISTER_WAITER_ACTION_NAME}), so its limit of
 * {@link WorkloadGroupQueueSettings#MAX_GROUP_QUEUE_DEPTH} retained requests per group bounds the buckets it registers
 * for. An offer follows every registration, at once for a REGISTER_WAITER or a bucket's first waiter, otherwise when the
 * permits that denied it release or expire, and offers drop each coordinator they find with nothing to admit. An entry
 * holds one incarnation per coordinator, and briefly a stale one next to its replacement. There is at most one marker per
 * bucket and remote incarnation. The offer that installed it clears it if no GRANT is sent, and otherwise that GRANT's
 * reply, its failure or {@link WorkloadGroupSharedThrottleService#GRANT_TIMEOUT} does. A marker can outlive its waiter
 * entry, after a purge or a lost shared tier, until that callback, and an ownership loss drops both.
 */
final class SharedWaiterRegistry {

    /** The marker of a GRANT that an offer sent to a remote waiter and that awaits its reply. Each one is a unique token. */
    static final class PendingGrant {
        private final PendingGrantKey key;
        private final DiscoveryNode coordinator;
        // Read and written only under the waiter lock of the marker's bucket (see the class javadoc).
        private boolean registeredAgain;

        private PendingGrant(String bucketKey, DiscoveryNode coordinator) {
            this.key = new PendingGrantKey(bucketKey, coordinator.getEphemeralId());
            this.coordinator = coordinator;
        }
    }

    /** A waiter an offer picked, with the pending grant installed for it, which is null for the local waiter. */
    record PickedWaiter(DiscoveryNode coordinator, @Nullable PendingGrant marker) {
    }

    private record PendingGrantKey(String bucketKey, String coordinatorEphemeralId) {
    }

    // Identifies the local waiter, whose grant needs no marker.
    private final Supplier<DiscoveryNode> localNode;
    private final Map<String, LinkedHashSet<DiscoveryNode>> waitersByBucket = new ConcurrentHashMap<>();
    private final Map<PendingGrantKey, PendingGrant> grantsAwaitingResponse = new ConcurrentHashMap<>();

    SharedWaiterRegistry(Supplier<DiscoveryNode> localNode) {
        this.localNode = localNode;
    }

    /**
     * Adds {@code coordinator} as a waiter on {@code bucketKey} and returns whether the bucket had none. Adding it again
     * keeps its place in the rotation, so it cannot jump ahead, and marks its pending grant, if any, as registered again.
     */
    boolean addWaiter(String bucketKey, DiscoveryNode coordinator) {
        final boolean[] first = new boolean[1];
        waitersByBucket.compute(bucketKey, (k, nodes) -> {
            if (nodes == null) {
                nodes = new LinkedHashSet<>();
                first[0] = true;
            }
            nodes.add(coordinator);
            if (coordinator.equals(localNode.get()) == false) {
                final PendingGrantKey key = new PendingGrantKey(bucketKey, coordinator.getEphemeralId());
                grantsAwaitingResponse.computeIfPresent(key, (ignored, marker) -> {
                    marker.registeredAgain = true;
                    return marker;
                });
            }
            return nodes;
        });
        return first[0];
    }

    /**
     * Removes this exact incarnation of {@code coordinator} as a waiter on {@code bucketKey}, never a replacement that
     * reused its persistent id, since {@link DiscoveryNode} equality uses the ephemeral id. Its pending grant stays.
     */
    void removeWaiter(String bucketKey, DiscoveryNode coordinator) {
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            nodes.remove(coordinator);
            return nodes.isEmpty() ? null : nodes;
        });
    }

    /** Drops every waiter on {@code bucketKey}. Its pending grants stay. */
    void removeBucket(String bucketKey) {
        waitersByBucket.remove(bucketKey);
    }

    /**
     * Drops every waiter on {@code bucketKey} if {@code condition} holds for the bucket under its waiter lock, the lock a
     * registration takes, so a waiter that registers once the condition stops holding stays. Its pending grants stay.
     * {@code condition} must not call this registry.
     */
    void removeBucketIf(String bucketKey, Predicate<String> condition) {
        waitersByBucket.computeIfPresent(bucketKey, (key, nodes) -> condition.test(key) ? null : nodes);
    }

    /**
     * Drops every waiter whose ephemeral id is in {@code ephemeralIds}, in every bucket. Their pending grants stay until
     * each GRANT's failure resolves them.
     */
    void removeCoordinators(Set<String> ephemeralIds) {
        for (String bucketKey : waitersByBucket.keySet()) {
            waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
                nodes.removeIf(n -> ephemeralIds.contains(n.getEphemeralId()));
                return nodes.isEmpty() ? null : nodes;
            });
        }
    }

    /**
     * Drops the waiters and then the pending grants of every bucket {@code lost} matches, once this node no longer owns
     * those buckets. Dropping the pending grants too means a callback from an earlier tenure cannot remove a waiter that
     * registered again after the bucket mapped back here.
     */
    void removeLostBuckets(Predicate<String> lost) {
        for (String bucketKey : waitersByBucket.keySet()) {
            if (lost.test(bucketKey)) {
                waitersByBucket.remove(bucketKey);
            }
        }
        grantsAwaitingResponse.keySet().removeIf(key -> lost.test(key.bucketKey()));
    }

    /** Whether {@code bucketKey} has a waiter, read without a lock. An entry exists only while it has one. */
    boolean hasWaiters(String bucketKey) {
        return waitersByBucket.containsKey(bucketKey);
    }

    /** The number of coordinator incarnations waiting on {@code bucketKey}, read under its waiter lock. */
    int waiterCount(String bucketKey) {
        final int[] count = new int[1];
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            count[0] = nodes.size();
            return nodes;
        });
        return count[0];
    }

    /** A snapshot of the buckets that have a waiter. */
    Set<String> bucketKeys() {
        return Set.copyOf(waitersByBucket.keySet());
    }

    /**
     * Picks the first eligible waiter on {@code bucketKey} without rotating it, so a failed reservation does not cost it its
     * turn. The local waiter is always eligible, since its grant is consumed synchronously. A remote one is eligible only
     * if its pending grant can be installed atomically, which this does, so it is not picked again while that grant awaits
     * its reply, unless an ownership loss drops the marker. Registering again while a grant is pending keeps the waiter but
     * does not clear its marker.
     *
     * @return the picked waiter, or {@code null} if the bucket has no waiter or every remote waiter has a pending grant
     */
    @Nullable
    PickedWaiter pickEligibleWaiter(String bucketKey) {
        final PickedWaiter[] picked = new PickedWaiter[1];
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            final DiscoveryNode self = localNode.get();
            for (DiscoveryNode candidate : nodes) {
                if (candidate.equals(self)) {
                    picked[0] = new PickedWaiter(candidate, null);
                    break;
                }
                final PendingGrant marker = new PendingGrant(bucketKey, candidate);
                if (grantsAwaitingResponse.putIfAbsent(marker.key, marker) == null) {
                    picked[0] = new PickedWaiter(candidate, marker);
                    break;
                }
            }
            return nodes;
        });
        return picked[0];
    }

    /** Moves {@code coordinator} to the tail of the rotation on {@code bucketKey} if it still waits there. */
    void rotateToTail(String bucketKey, DiscoveryNode coordinator) {
        waitersByBucket.computeIfPresent(bucketKey, (k, nodes) -> {
            if (nodes.remove(coordinator)) {
                nodes.add(coordinator);
            }
            return nodes.isEmpty() ? null : nodes;
        });
    }

    /** Removes {@code marker} by identity and returns whether this call removed it, which is false for {@code null}. */
    boolean clearPendingGrant(@Nullable PendingGrant marker) {
        return marker != null && grantsAwaitingResponse.remove(marker.key, marker);
    }

    /**
     * Resolves a grant that admitted nothing or failed. Removes {@code marker} by identity and, only if this call removed it
     * and its coordinator did not register again meanwhile, removes that coordinator as a waiter, atomically with the
     * marker. It creates no entry for a bucket without waiters, and does nothing for {@code null}.
     */
    void resolveUnusedGrant(@Nullable PendingGrant marker) {
        if (marker == null) {
            return;
        }
        waitersByBucket.compute(marker.key.bucketKey(), (k, nodes) -> {
            if (grantsAwaitingResponse.remove(marker.key, marker) == false) {
                return nodes; // ownership loss or another terminal callback already resolved it
            }
            if (marker.registeredAgain == false && nodes != null) {
                nodes.remove(marker.coordinator);
            }
            return nodes == null || nodes.isEmpty() ? null : nodes;
        });
    }

    /** Whether the incarnation {@code coordinatorEphemeralId} has a pending grant on {@code bucketKey}. */
    boolean hasPendingGrant(String bucketKey, String coordinatorEphemeralId) {
        return grantsAwaitingResponse.containsKey(new PendingGrantKey(bucketKey, coordinatorEphemeralId));
    }

    // The number of pending grants on a bucket. Visible for tests.
    int pendingGrantCount(String bucketKey) {
        int count = 0;
        for (PendingGrantKey key : grantsAwaitingResponse.keySet()) {
            if (key.bucketKey().equals(bucketKey)) {
                count++;
            }
        }
        return count;
    }
}
