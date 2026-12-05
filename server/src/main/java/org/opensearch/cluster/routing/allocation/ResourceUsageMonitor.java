/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RerouteService;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.node.NodeResourceUsageStats;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Listens for new {@link ClusterInfo} and triggers a reroute when a node on which the CPU or JVM heap usage allocation
 * deciders throttled an allocation is no longer hot. Without this, shards those deciders held back would wait for an
 * unrelated reroute after the node cooled down.
 * <p>
 * The deciders record, per node, every unassigned shard they throttled in the {@link ResourceUsageThrottleTracker}. On
 * each refresh, for every recorded node that is now cool, the monitor looks up each recorded shard in the cluster state:
 * <ul>
 *     <li>the shard still has an unassigned copy: it is waiting, so the monitor reroutes and clears the node's records;</li>
 *     <li>no unassigned copy, or the index is gone: the record is dropped. The shard was placed on another node, or
 *     deleted.</li>
 * </ul>
 * The allocation status of the copy is not checked, because core only records
 * {@link UnassignedInfo.AllocationStatus#DECIDERS_THROTTLED} for primaries; a throttled replica keeps its previous
 * status. A recorded shard that is unassigned for another reason by the time its node cools down causes at most one
 * extra reroute: the records are cleared and are only added again if these deciders throttle the shard again.
 * The cluster state is only read once a recorded node has cooled down. While a node stays hot its records are kept; they
 * are bounded by the number of unassigned shards, because the deciders only record unassigned shards.
 * <p>
 * Only shards these deciders throttled are considered, so a shard throttled by any other decider, for example by the
 * concurrent recoveries limit, never makes the monitor reroute. Throttled relocations are not covered: those shards keep
 * serving from their current node and move at the next reroute.
 * <p>
 * A node counts as "hot" when an enabled decider would throttle allocations to it, that is when its fresh usage value is
 * at or above that decider's throttle threshold. Missing, unknown and stale values count as not hot, matching the
 * deciders, which fail open in those cases.
 *
 * @opensearch.internal
 */
public class ResourceUsageMonitor {

    private static final Logger logger = LogManager.getLogger(ResourceUsageMonitor.class);

    private final LongSupplier currentTimeMillisSupplier;
    private final RerouteService rerouteService;
    private final ResourceUsageThrottleTracker throttleTracker;
    private final Supplier<ClusterState> clusterStateSupplier;
    private final ResourceUsageAllocationSettings resourceUsageSettings;

    public ResourceUsageMonitor(
        Settings settings,
        ClusterSettings clusterSettings,
        LongSupplier currentTimeMillisSupplier,
        RerouteService rerouteService,
        ResourceUsageThrottleTracker throttleTracker,
        Supplier<ClusterState> clusterStateSupplier
    ) {
        this.currentTimeMillisSupplier = currentTimeMillisSupplier;
        this.rerouteService = rerouteService;
        this.throttleTracker = throttleTracker;
        this.clusterStateSupplier = clusterStateSupplier;
        this.resourceUsageSettings = new ResourceUsageAllocationSettings(settings, clusterSettings);
    }

    public void onNewInfo(ClusterInfo info) {
        // Read each setting once so that every node in this refresh is judged against the same values. Updates are
        // picked up at the next refresh.
        final List<ResourceUsageType> enabled = new ArrayList<>();
        final Map<ResourceUsageType, Double> thresholds = new EnumMap<>(ResourceUsageType.class);
        final Map<ResourceUsageType, TimeValue> maxAges = new EnumMap<>(ResourceUsageType.class);
        for (ResourceUsageType resource : ResourceUsageType.values()) {
            if (resourceUsageSettings.isEnabled(resource)) {
                enabled.add(resource);
                thresholds.put(resource, resourceUsageSettings.getThrottleThreshold(resource));
                maxAges.put(resource, resourceUsageSettings.getStatsMaxAge(resource));
            }
        }
        if (enabled.isEmpty()) {
            // nothing is being held back; a decider disabled at runtime is already handled by the settings-update reroute
            throttleTracker.clearAll();
            return;
        }

        final Set<String> throttledNodeIds = throttleTracker.throttledNodeIds();
        if (throttledNodeIds.isEmpty()) {
            // no allocation was throttled since the last reroute, so a node cooling down changes nothing
            return;
        }

        final Map<String, NodeResourceUsageStats> usageStats = info.getNodeResourceUsageStats();
        final long now = currentTimeMillisSupplier.getAsLong();
        final Set<String> cooledDown = new HashSet<>();
        for (String nodeId : throttledNodeIds) {
            final NodeResourceUsageStats stats = usageStats == null ? null : usageStats.get(nodeId);
            if (stats == null) {
                // missing stats: the deciders fail open, so whatever was held back on this node can now be allocated
                cooledDown.add(nodeId);
                continue;
            }
            final long ageMillis = now - stats.getTimestamp();
            boolean hot = false;
            for (ResourceUsageType resource : enabled) {
                if (isHot(resource.usagePercent(stats), ageMillis, thresholds.get(resource), maxAges.get(resource))) {
                    hot = true;
                    break;
                }
            }
            if (hot == false) {
                cooledDown.add(nodeId);
            }
        }
        if (cooledDown.isEmpty()) {
            return;
        }

        // Only now read the cluster state: check the shards held back on each cooled-down node.
        final ClusterState state = clusterStateSupplier.get();
        final Set<String> rerouteFor = new HashSet<>();
        for (String nodeId : cooledDown) {
            final List<ShardId> noLongerUnassigned = new ArrayList<>();
            boolean waiting = false;
            for (ShardId shardId : throttleTracker.throttledShards(nodeId)) {
                if (hasUnassignedCopy(state, shardId)) {
                    waiting = true;
                } else {
                    noLongerUnassigned.add(shardId);
                }
            }
            if (waiting) {
                rerouteFor.add(nodeId);
            } else {
                throttleTracker.remove(nodeId, noLongerUnassigned);
            }
        }
        if (rerouteFor.isEmpty()) {
            logger.trace("throttled nodes {} cooled down but none of the shards they held back is waiting, not rerouting", cooledDown);
            return;
        }

        // Clear before rerouting: if an allocation run still using older stats throttles one of these nodes again, the
        // record is kept and the next refresh reroutes again.
        rerouteFor.forEach(throttleTracker::clear);
        logger.debug("nodes {} holding back throttled shards dropped below the resource usage threshold, rerouting", rerouteFor);
        rerouteService.reroute(
            "resource usage monitor",
            Priority.HIGH,
            ActionListener.wrap(
                ignored -> logger.trace("reroute after nodes {} cooled down completed", rerouteFor),
                e -> logger.debug("reroute after resource usage dropped failed", e)
            )
        );
    }

    /**
     * Whether a usage value would make the deciders throttle: it is known (positive and finite), fresh, and at or above
     * the throttle threshold. Mirrors the checks in the deciders, which fail open on unknown and stale values.
     */
    private static boolean isHot(double usage, long ageMillis, double throttleThreshold, TimeValue maxAge) {
        if (Double.isFinite(usage) == false || usage <= 0) {
            return false;
        }
        if (ageMillis > maxAge.millis()) {
            return false;
        }
        return usage >= throttleThreshold;
    }

    /**
     * Whether the shard still has an unassigned copy. The allocation status is deliberately not checked: core only records
     * {@link UnassignedInfo.AllocationStatus#DECIDERS_THROTTLED} for primaries, so a throttled replica keeps its previous
     * status. The tracker record already shows that these deciders throttled the shard.
     */
    private static boolean hasUnassignedCopy(ClusterState state, ShardId shardId) {
        final IndexRoutingTable indexRoutingTable = state.routingTable().index(shardId.getIndex());
        if (indexRoutingTable == null || indexRoutingTable.getIndex().equals(shardId.getIndex()) == false) {
            // the index was deleted, or deleted and recreated with the same name
            return false;
        }
        final IndexShardRoutingTable shardRoutingTable = indexRoutingTable.shard(shardId.id());
        if (shardRoutingTable == null) {
            return false;
        }
        for (ShardRouting copy : shardRoutingTable) {
            if (copy.unassigned()) {
                return true;
            }
        }
        return false;
    }
}
