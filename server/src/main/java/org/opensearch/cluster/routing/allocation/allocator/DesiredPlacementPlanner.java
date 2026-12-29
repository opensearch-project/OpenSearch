/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.routing.NodeGroup;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.core.index.shard.ShardId;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Plans voluntary local relocations during the cluster-manager reroute. Only a complete placement
 * can be reused. Reconciliation checks live allocation IDs, so a discarded reroute consumes no targets.
 */
final class DesiredPlacementPlanner {
    private static final Logger logger = LogManager.getLogger(DesiredPlacementPlanner.class);
    private static final int MAX_PASSES = 64;
    private static final DesiredPlacement FALLBACK = new DesiredPlacement(List.of(), List.of(), true);

    private record Cached(ClusterState state, ClusterInfo info, DesiredPlacement placement) {
    }

    private final BalancedShardsAllocator allocator;
    private Cached cached;
    private boolean timedOut;
    private volatile int computations;
    private volatile int reuses;
    private int simulationPasses;
    private int simulatedMoves;

    DesiredPlacementPlanner(BalancedShardsAllocator allocator) {
        this.allocator = allocator;
    }

    int computations() {
        return computations;
    }

    int reuses() {
        return reuses;
    }

    int simulationPasses() {
        return simulationPasses;
    }

    int simulatedMoves() {
        return simulatedMoves;
    }

    void invalidate() {
        cached = null;
        timedOut = false;
    }

    DesiredPlacement currentFor(RoutingAllocation live) {
        assert live.isSimulating() == false && live.routingNodesChanged() == false;
        if (timedOut) {
            // The allocator already scheduled a follow-up. Give it a chance to move real shards
            // instead of restarting a projection that may never fit in the configured timeout.
            timedOut = false;
            return FALLBACK;
        }
        ClusterState state = live.originalState();
        Cached previous = cached;
        cached = null;
        DesiredPlacement placement;
        if (previous != null
            && previous.info.hasSameAllocationInputs(live.clusterInfo())
            && previous.placement.canReuse(previous.state, state, allocator::allocatorTimedOut)) {
            placement = previous.placement;
            reuses++;
        } else if (allocator.allocatorTimedOut() == false) {
            placement = compute(live);
            computations++;
        } else {
            placement = FALLBACK;
        }
        if (allocator.allocatorTimedOut()) {
            timedOut = true;
            return FALLBACK;
        }
        if (placement.fallback() == false) {
            cached = new Cached(state, live.clusterInfo(), placement);
        }
        return placement;
    }

    private DesiredPlacement compute(RoutingAllocation live) {
        Supplier<Boolean> cancelled = allocator::allocatorTimedOut;
        RoutingAllocation view = RoutingAllocation.forSimulation(
            live.deciders(),
            live.originalState(),
            live.clusterInfo(),
            live.snapshotShardSizeInfo(),
            live.getCurrentNanoTime(),
            live.clusterSettings()
        );
        Set<ShardId> changed = new LinkedHashSet<>();
        List<ShardRouting> arrivals = new ArrayList<>();
        for (int pass = 0; pass < MAX_PASSES && cancelled.get() == false; pass++) {
            arrivals.clear();
            allocator.newLocalShardsBalancer(view, NodeGroup.DATA, cancelled).simulate(arrivals);
            allocator.newLocalShardsBalancer(view, NodeGroup.SEARCH, cancelled).simulate(arrivals);
            simulationPasses++;
            if (cancelled.get()) {
                return FALLBACK;
            }
            if (arrivals.isEmpty()) {
                DesiredPlacement plan = DesiredPlacement.between(live.routingTable(), view.routingNodes(), changed);
                return MovementOptimizer.optimize(plan, view, cancelled);
            }
            simulatedMoves += arrivals.size();
            // Finish only this pass's synthetic recoveries. Starting a primary can restart an initializing replica.
            arrivals.sort(Comparator.comparing(ShardRouting::primary));
            for (ShardRouting arrival : arrivals) {
                if (cancelled.get()) {
                    return FALLBACK;
                }
                changed.add(arrival.shardId());
                view.routingNodes().startShard(logger, arrival, view.changes());
            }
        }
        return FALLBACK;
    }
}
