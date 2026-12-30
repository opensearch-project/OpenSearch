/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.allocator.DesiredPlacement.Target;
import org.opensearch.cluster.routing.allocation.decider.Decision;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Removes redundant transfers from a converged plan without changing any node's count for an index and role. */
final class MovementOptimizer {
    // Bound the number of decider calls even if a large index has many incompatible candidates on the same node.
    private static final int MAX_CANDIDATES = 4;

    private record Key(Index index, String node, boolean primary) {
    }

    private MovementOptimizer() {}

    static DesiredPlacement optimize(DesiredPlacement plan, RoutingAllocation view, Supplier<Boolean> cancelled) {
        assert view.isSimulating();
        if (plan.fallback() || (plan.data().size() < 2 && plan.search().size() < 2)) {
            return plan;
        }
        Set<ShardId> changed = new HashSet<>();
        List<Target> data = optimize(plan.data(), view, changed, cancelled);
        List<Target> search = optimize(plan.search(), view, changed, cancelled);
        return changed.isEmpty() || cancelled.get() ? plan : new DesiredPlacement(data, search, false);
    }

    private static List<Target> optimize(List<Target> targets, RoutingAllocation view, Set<ShardId> changed, Supplier<Boolean> cancelled) {
        if (targets.size() < 2) {
            return targets;
        }
        Map<Key, ArrayDeque<Integer>> outgoing = new HashMap<>();
        for (int i = 0; i < targets.size(); i++) {
            if (cancelled.get()) {
                return targets;
            }
            Target target = targets.get(i);
            Key key = new Key(target.id().getIndex(), target.source(), target.primary());
            outgoing.computeIfAbsent(key, ignored -> new ArrayDeque<>(1)).add(i);
        }

        List<Target> result = null;
        for (int i = 0; i < targets.size(); i++) {
            if (cancelled.get()) {
                return targets;
            }
            Target in = targets.get(i);
            ArrayDeque<Integer> candidates = outgoing.get(new Key(in.id().getIndex(), in.destination(), in.primary()));
            if (candidates == null || changed.contains(in.id())) {
                continue;
            }
            int attempts = Math.min(MAX_CANDIDATES, candidates.size());
            while (attempts-- > 0) {
                int j = candidates.removeFirst();
                Target out = targets.get(j);
                if (changed.contains(out.id())) {
                    continue;
                }
                if (in.id().equals(out.id()) || canRedirect(in, out, view) == false) {
                    candidates.addLast(j);
                    continue;
                }

                // A -> B for X and B -> C for Y become A -> C for X. Y stays at B. A cycle needs neither transfer.
                if (result == null) {
                    result = new ArrayList<>(targets);
                }
                Target direct = in.source().equals(out.destination())
                    ? null
                    : new Target(in.id(), in.source(), in.allocationId(), out.destination(), in.primary(), in.search());
                result.set(i, direct);
                result.set(j, null);
                // Check at most one change per replication group against the unchanged projected owners.
                changed.add(in.id());
                changed.add(out.id());
                break;
            }
        }
        if (result == null) {
            return targets;
        }
        result.removeIf(Objects::isNull);
        return result;
    }

    private static boolean canRedirect(Target in, Target out, RoutingAllocation view) {
        // X and Y have already arrived in the simulation. Check both alternative owners there, including awareness
        // and other copies. Live reconciliation still checks the actual source, primary constraints and recovery limits.
        RoutingNode middle = view.routingNodes().node(in.destination());
        RoutingNode end = view.routingNodes().node(out.destination());
        ShardRouting x = middle.getByShardId(in.id());
        ShardRouting y = end.getByShardId(out.id());
        if (end.getByShardId(in.id()) != null || middle.getByShardId(out.id()) != null) {
            return false;
        }
        // The direct move must not depend on another copy first leaving its original owner.
        if (in.source().equals(out.destination()) == false) {
            for (ShardRouting copy : view.routingTable().shardRoutingTable(in.id()).assignedShards()) {
                if (out.destination().equals(copy.currentNodeId())) {
                    return false;
                }
            }
        }
        // Avoid accumulating extra disk charges from independent substitutions checked against the same snapshot.
        if (view.clusterInfo().getNodeMostAvailableDiskUsages().isEmpty() == false
            && view.clusterInfo().getShardSize(x, 0L) > view.clusterInfo().getShardSize(y, 0L)) {
            return false;
        }
        return view.deciders().canRebalance(x, view).type() == Decision.Type.YES
            && view.deciders().canAllocate(x, end, view).type() == Decision.Type.YES
            && view.deciders().canAllocate(y, middle, view).type() == Decision.Type.YES;
    }
}
