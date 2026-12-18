/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.Murmur3HashFunction;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Maps a throttle bucket to the node that owns its cluster-level counter, using a consistent-hash ring. Every node
 * builds the same ring from the same {@link DiscoveryNodes}, so any coordinator finds the owner without a lookup, and a
 * node joining or leaving remaps only about {@code 1/N} of buckets.
 * <ul>
 *   <li><b>Data-capable nodes only</b> ({@link DiscoveryNode#isDataNode()}); dedicated cluster-manager nodes are
 *       excluded because a cluster may run few or none.</li>
 *   <li><b>Version-filtered:</b> nodes older than {@link WorkloadGroupThrottleSettings#MIN_SUPPORTED_VERSION} lack the
 *       handler and are excluded, so
 *       during a rolling upgrade every bucket lands on a node that can answer.</li>
 *   <li><b>{@link #VIRTUAL_NODES} virtual nodes</b> per node spread buckets evenly and redistribute a departing node's
 *       share across all survivors.</li>
 *   <li><b>Empty ring:</b> with no eligible node, {@link #ownerFor} is empty and the shared tier is unavailable.</li>
 *   <li><b>Queueing support:</b> {@link #ownersSupportQueueing} says whether every eligible node also supports request
 *       queueing. Only eligible nodes can own a bucket, so a node outside the ring, such as a dedicated cluster-manager
 *       or a coordinating-only node, never affects it.</li>
 * </ul>
 * <p>
 * Accepted rebalance effect. Each node switches rings when it applies the new cluster state, so when a bucket moves,
 * the former and the new owner both admit for it until every node has applied the membership change. After that the
 * former owner refuses new requests but keeps the permits of requests already in flight, while the new owner counts
 * from zero. So the cluster can briefly admit up to ~2x {@code shared_limit}, until every node has applied the change
 * and the former owner's in-flight permits drain. Conversely, a node that regains a bucket counts its retained records
 * until they drain.
 */
final class ThrottleOwnerSelector {

    private static final int VIRTUAL_NODES = 128;

    // Ring position -> node id.
    private final NavigableMap<Integer, String> ring;
    private final Map<String, DiscoveryNode> nodesById;
    // Whether every eligible node supports request queueing, computed once since the snapshot never changes.
    private final boolean ownersSupportQueueing;

    private ThrottleOwnerSelector(NavigableMap<Integer, String> ring, Map<String, DiscoveryNode> nodesById) {
        this.ring = ring;
        this.nodesById = nodesById;
        this.ownersSupportQueueing = nodesById.values()
            .stream()
            .allMatch(node -> node.getVersion().onOrAfter(WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION));
    }

    /** Builds a ring from the eligible nodes (see the class javadoc). */
    static ThrottleOwnerSelector fromDiscoveryNodes(DiscoveryNodes discoveryNodes) {
        final NavigableMap<Integer, String> ring = new TreeMap<>();
        final Map<String, DiscoveryNode> nodesById = new HashMap<>();
        for (DiscoveryNode node : eligibleNodeSet(discoveryNodes)) {
            nodesById.put(node.getId(), node);
            for (int i = 0; i < VIRTUAL_NODES; i++) {
                // On a hash collision keep the smaller node id, so every node resolves the point the same way.
                ring.merge(
                    Murmur3HashFunction.hash(node.getId() + "#" + i),
                    node.getId(),
                    (existingOwner, candidateOwner) -> existingOwner.compareTo(candidateOwner) <= 0 ? existingOwner : candidateOwner
                );
            }
        }
        return new ThrottleOwnerSelector(ring, nodesById);
    }

    /** Whether the ring has no eligible node, so no bucket has an owner. */
    boolean isEmpty() {
        return ring.isEmpty();
    }

    /**
     * Whether every node in this ring is on {@link WorkloadGroupQueueSettings#MIN_SUPPORTED_VERSION} or later, so whichever
     * node owns a bucket registers the coordinators waiting for it and pushes them grants. True for an empty ring, which
     * has no owner at all (see {@link #isEmpty}). A node's version changes only when it restarts, which gives it a new
     * ephemeral id, so the ring is rebuilt and this is computed again.
     */
    boolean ownersSupportQueueing() {
        return ownersSupportQueueing;
    }

    /**
     * @return the node that owns the given bucket, or empty if the ring has no eligible node.
     */
    Optional<DiscoveryNode> ownerFor(String bucketKey) {
        if (ring.isEmpty()) {
            return Optional.empty();
        }
        final int hash = Murmur3HashFunction.hash(bucketKey);
        // First ring point at or after the hash, wrapping around.
        Map.Entry<Integer, String> point = ring.ceilingEntry(hash);
        if (point == null) {
            point = ring.firstEntry();
        }
        return Optional.ofNullable(nodesById.get(point.getValue()));
    }

    /**
     * The eligible nodes in this snapshot, for deciding whether to rebuild. {@link DiscoveryNode#equals} compares by
     * ephemeral id, so a same-id restart is detected and the stale node replaced.
     */
    Set<DiscoveryNode> eligibleNodeSet() {
        return new HashSet<>(nodesById.values());
    }

    /** The eligible owner set for {@code discoveryNodes}, computed without building a ring. */
    static Set<DiscoveryNode> eligibleNodeSet(DiscoveryNodes discoveryNodes) {
        Set<DiscoveryNode> eligible = new HashSet<>();
        for (DiscoveryNode node : discoveryNodes.getDataNodes().values()) {
            if (node.getVersion().onOrAfter(WorkloadGroupThrottleSettings.MIN_SUPPORTED_VERSION)) {
                eligible.add(node);
            }
        }
        return eligible;
    }
}
