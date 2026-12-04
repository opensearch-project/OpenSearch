/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterInfoService;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.DiskUsage;
import org.opensearch.cluster.OpenSearchAllocationTestCase;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.cluster.routing.RoutingNodes;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.routing.allocation.AllocationDecision;
import org.opensearch.cluster.routing.allocation.AllocationService;
import org.opensearch.cluster.routing.allocation.DiskThresholdSettings;
import org.opensearch.cluster.routing.allocation.MoveDecision;
import org.opensearch.cluster.routing.allocation.RoutingAllocation;
import org.opensearch.cluster.routing.allocation.ShardAllocationDecision;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.gateway.TestGatewayAllocator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Unit tests for disk-usage-aware balancing via {@link BalancedShardsAllocator#DISK_USAGE_BALANCE_FACTOR_SETTING}.
 */
public class DiskUsageBalanceTests extends OpenSearchAllocationTestCase {

    private static final long GB = 1024L * 1024L * 1024L;
    private static final long TB = 1024L * GB;

    public void testWeightFunctionReducesToShardWeightForUniformShards() {
        final Metadata metadata = Metadata.builder().put(indexMeta("idx", 6, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(
                startedPrimary("idx", 0, "node1"),
                startedPrimary("idx", 1, "node1"),
                startedPrimary("idx", 2, "node1"),
                startedPrimary("idx", 3, "node1")
            ),
            "node2",
            List.of(startedPrimary("idx", 4, "node2"), startedPrimary("idx", 5, "node2"))
        );
        final ClusterState state = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = new HashMap<>();
        for (int i = 0; i < 6; i++) {
            shardSizes.put(primaryKey(new ShardId("idx", "idx", i)), 50L * GB);
        }
        final Map<String, DiskUsage> diskUsages = uniformOneTbDiskUsages(List.of("node1", "node2"));
        final ClusterInfo clusterInfo = buildClusterInfo(diskUsages, shardSizes);

        final BalancedShardsAllocator.WeightFunction shardOnly = new BalancedShardsAllocator.WeightFunction(
            0.0f,
            1.0f,
            0.0f,
            0.1f,
            10L,
            false,
            false
        );
        final BalancedShardsAllocator.WeightFunction diskOnly = new BalancedShardsAllocator.WeightFunction(
            0.0f,
            0.0f,
            1.0f,
            0.1f,
            10L,
            false,
            false
        );

        final LocalShardsBalancer shardBalancer = newBalancer(state, clusterInfo, shardOnly);
        final LocalShardsBalancer diskBalancer = newBalancer(state, clusterInfo, diskOnly);
        final BalancedShardsAllocator.ModelNode node1Shard = modelNodeFor(state.getRoutingNodes().node("node1"), shardSizes);
        final BalancedShardsAllocator.ModelNode node2Shard = modelNodeFor(state.getRoutingNodes().node("node2"), shardSizes);

        assertEquals(shardOnly.weight(shardBalancer, node1Shard, "idx"), diskOnly.weight(diskBalancer, node1Shard, "idx"), 1e-5f);
        assertEquals(shardOnly.weight(shardBalancer, node2Shard, "idx"), diskOnly.weight(diskBalancer, node2Shard, "idx"), 1e-5f);
        assertEquals(1.0f, diskOnly.relocationWeightDelta(diskBalancer, 50L * GB), 1e-5f);
    }

    public void testRebalanceMovesHeavyShardsWhenCountsBalanced() {
        final Metadata metadata = Metadata.builder().put(indexMeta("large", 3, 0)).put(indexMeta("small", 6, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("large", 0, "node1"), startedPrimary("large", 1, "node1"), startedPrimary("large", 2, "node1")),
            "node2",
            List.of(startedPrimary("small", 0, "node2"), startedPrimary("small", 1, "node2"), startedPrimary("small", 2, "node2")),
            "node3",
            List.of(startedPrimary("small", 3, "node3"), startedPrimary("small", 4, "node3"), startedPrimary("small", 5, "node3"))
        );
        final ClusterState initialState = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            shardSizes.put(primaryKey(new ShardId("large", "large", i)), 100L * GB);
        }
        for (int i = 0; i < 6; i++) {
            shardSizes.put(primaryKey(new ShardId("small", "small", i)), 1L * GB);
        }
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2", "node3")), shardSizes);

        // Disabled (default 0.0f) should not rebalance an already count-balanced cluster when index counts are balanced per index?
        // Note: large has 3 shards all on node1 so indexBalance would move large shards; set indexBalance=0 so only shard+disk apply.
        final ClusterState disabledState = settleRebalance(
            initialState,
            clusterInfo,
            Settings.builder()
                .put(BalancedShardsAllocator.INDEX_BALANCE_FACTOR_SETTING.getKey(), 0.0f)
                .put(BalancedShardsAllocator.SHARD_BALANCE_FACTOR_SETTING.getKey(), 1.0f)
                .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 0.0f)
                .build()
        );
        assertEquals(300L * GB, bytesOnNode(disabledState.getRoutingNodes().node("node1"), shardSizes));
        assertEquals(3L * GB, bytesOnNode(disabledState.getRoutingNodes().node("node2"), shardSizes));

        final ClusterState enabledState = settleRebalance(
            initialState,
            clusterInfo,
            Settings.builder()
                .put(BalancedShardsAllocator.INDEX_BALANCE_FACTOR_SETTING.getKey(), 0.0f)
                .put(BalancedShardsAllocator.SHARD_BALANCE_FACTOR_SETTING.getKey(), 0.5f)
                .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 1.0f)
                .build()
        );
        final long node1Bytes = bytesOnNode(enabledState.getRoutingNodes().node("node1"), shardSizes);
        final long node2Bytes = bytesOnNode(enabledState.getRoutingNodes().node("node2"), shardSizes);
        final long node3Bytes = bytesOnNode(enabledState.getRoutingNodes().node("node3"), shardSizes);
        final long maxBytes = Math.max(node1Bytes, Math.max(node2Bytes, node3Bytes));
        final long minBytes = Math.min(node1Bytes, Math.min(node2Bytes, node3Bytes));
        assertTrue("Expected disk spread <= 3 GB after rebalance, got " + (maxBytes - minBytes), maxBytes - minBytes <= 3L * GB);
        assertEquals(1, countIndexShardsOnNode(enabledState.getRoutingNodes().node("node1"), "large"));
        assertEquals(1, countIndexShardsOnNode(enabledState.getRoutingNodes().node("node2"), "large"));
        assertEquals(1, countIndexShardsOnNode(enabledState.getRoutingNodes().node("node3"), "large"));
    }

    public void testRebalanceResolvesModerateDiskSkewBelowOneHundredPercent() {
        // Simulates a post-blue/green cluster where 3 nodes are ~95% full and 1 node is ~60% full
        // with identical shard counts per node (skew < 40% of average).
        final Metadata metadata = Metadata.builder().put(indexMeta("heavy", 20, 0)).put(indexMeta("light", 20, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            concatShards(
                startedPrimaries(new ShardRange("heavy", 0, 6), "node1"),
                startedPrimaries(new ShardRange("light", 0, 4), "node1")
            ),
            "node2",
            concatShards(
                startedPrimaries(new ShardRange("heavy", 6, 6), "node2"),
                startedPrimaries(new ShardRange("light", 4, 4), "node2")
            ),
            "node3",
            concatShards(
                startedPrimaries(new ShardRange("heavy", 12, 6), "node3"),
                startedPrimaries(new ShardRange("light", 8, 4), "node3")
            ),
            "node4",
            concatShards(
                startedPrimaries(new ShardRange("heavy", 18, 2), "node4"),
                startedPrimaries(new ShardRange("light", 12, 8), "node4")
            )
        );
        final ClusterState initialState = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            shardSizes.put(primaryKey(new ShardId("heavy", "heavy", i)), 100L * GB);
            shardSizes.put(primaryKey(new ShardId("light", "light", i)), 10L * GB);
        }
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2", "node3", "node4")), shardSizes);

        final long initialSpread = diskSpread(initialState, shardSizes);
        assertEquals(360L * GB, initialSpread);

        final ClusterState balanced = settleRebalance(
            initialState,
            clusterInfo,
            Settings.builder()
                .put(BalancedShardsAllocator.INDEX_BALANCE_FACTOR_SETTING.getKey(), 0.55f)
                .put(BalancedShardsAllocator.SHARD_BALANCE_FACTOR_SETTING.getKey(), 0.45f)
                .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 0.50f)
                .build()
        );
        final long finalSpread = diskSpread(balanced, shardSizes);
        assertTrue(
            "Expected disk spread to shrink significantly, before=" + initialSpread + " after=" + finalSpread,
            finalSpread <= 90L * GB
        );
    }

    public void testRebalanceDoesNotOscillateOnOversizedShard() {
        // node1 holds a single 100GB shard + 1GB shard; node2 holds two 1GB shards.
        // Relocating the 100GB shard would overshoot (102GB vs 1GB) and must be skipped.
        final Metadata metadata = Metadata.builder().put(indexMeta("big", 1, 0)).put(indexMeta("tiny", 3, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("big", 0, "node1"), startedPrimary("tiny", 0, "node1")),
            "node2",
            List.of(startedPrimary("tiny", 1, "node2"), startedPrimary("tiny", 2, "node2"))
        );
        final ClusterState initialState = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("big", "big", 0)),
            100L * GB,
            primaryKey(new ShardId("tiny", "tiny", 0)),
            1L * GB,
            primaryKey(new ShardId("tiny", "tiny", 1)),
            1L * GB,
            primaryKey(new ShardId("tiny", "tiny", 2)),
            1L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2")), shardSizes);
        final AllocationService service = newAllocationService(diskOnlySettings(), clusterInfo);
        final ClusterState firstPass = service.reroute(initialState, "reroute-1");
        final ShardRouting bigShard = firstPass.routingTable().index("big").shard(0).primaryShard();
        assertEquals("node1", bigShard.currentNodeId());
        assertFalse("Oversized shard must not relocate when move would invert balance", bigShard.relocating());
    }

    public void testDiskOnlyModeSkipsZeroByteShards() {
        final Metadata metadata = Metadata.builder().put(indexMeta("empty", 1, 0)).put(indexMeta("data", 2, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("empty", 0, "node1"), startedPrimary("data", 0, "node1"), startedPrimary("data", 1, "node1")),
            "node2",
            List.of()
        );
        final ClusterState initialState = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("empty", "empty", 0)),
            0L,
            primaryKey(new ShardId("data", "data", 0)),
            100L * GB,
            primaryKey(new ShardId("data", "data", 1)),
            100L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2")), shardSizes);
        final AllocationService service = newAllocationService(diskOnlySettings(), clusterInfo);
        final ClusterState after = service.reroute(initialState, "reroute");
        final ShardRouting emptyShard = after.routingTable().index("empty").shard(0).primaryShard();
        assertEquals("node1", emptyShard.currentNodeId());
        assertFalse("Zero-byte shard must not relocate under disk-only balancing", emptyShard.relocating());
    }

    public void testHeterogeneousDiskCapacityRebalancesByUtilization() {
        // node1 has a 1 TB disk, node2 has a 3 TB disk; both start with 400 GB (40% vs 13.3%).
        // Target utilization is 800 GB / 4 TB = 20% (200 GB on node1, 600 GB on node2).
        final Metadata metadata = Metadata.builder().put(indexMeta("idx", 8, 0)).build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            startedPrimaries(new ShardRange("idx", 0, 4), "node1"),
            "node2",
            startedPrimaries(new ShardRange("idx", 4, 4), "node2")
        );
        final ClusterState initialState = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = new HashMap<>();
        for (int i = 0; i < 8; i++) {
            shardSizes.put(primaryKey(new ShardId("idx", "idx", i)), 100L * GB);
        }
        final Map<String, DiskUsage> diskUsages = Map.of(
            "node1",
            new DiskUsage("node1", "node1", "/data", 1L * TB, 600L * GB),
            "node2",
            new DiskUsage("node2", "node2", "/data", 3L * TB, 2600L * GB)
        );
        final ClusterInfo clusterInfo = buildClusterInfo(diskUsages, shardSizes);

        final ClusterState balanced = settleRebalance(initialState, clusterInfo, diskOnlySettings());
        assertEquals(200L * GB, bytesOnNode(balanced.getRoutingNodes().node("node1"), shardSizes));
        assertEquals(600L * GB, bytesOnNode(balanced.getRoutingNodes().node("node2"), shardSizes));
    }

    public void testAllocateUnassignedPrefersNodeWithMoreDiskHeadroom() {
        final Metadata metadata = Metadata.builder()
            .put(indexMeta("heavy", 1, 0))
            .put(indexMeta("light", 1, 0))
            .put(indexMeta("incoming", 1, 0))
            .build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("heavy", 0, "node1")),
            "node2",
            List.of(startedPrimary("light", 0, "node2"))
        );
        final ClusterState state = buildClusterState(metadata, placement, List.of(unassignedPrimary("incoming", 0)));
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("heavy", "heavy", 0)),
            200L * GB,
            primaryKey(new ShardId("light", "light", 0)),
            1L * GB,
            primaryKey(new ShardId("incoming", "incoming", 0)),
            50L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2")), shardSizes);

        final AllocationService service = newAllocationService(
            Settings.builder().put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 1.0f).build(),
            clusterInfo
        );
        final ClusterState allocated = service.reroute(state, "allocate");
        assertEquals("node2", allocated.routingTable().index("incoming").shard(0).primaryShard().currentNodeId());
    }

    public void testMoveShardsFromExcludedNodePrefersLowDiskNode() {
        final Metadata metadata = Metadata.builder()
            .put(indexMeta("heavy", 2, 0))
            .put(indexMeta("light", 2, 0))
            .put(indexMeta("evac", 1, 0))
            .build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("heavy", 0, "node1"), startedPrimary("heavy", 1, "node1")),
            "node2",
            List.of(startedPrimary("light", 0, "node2"), startedPrimary("light", 1, "node2")),
            "node3",
            List.of(startedPrimary("evac", 0, "node3"))
        );
        final ClusterState state = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("heavy", "heavy", 0)),
            300L * GB,
            primaryKey(new ShardId("heavy", "heavy", 1)),
            300L * GB,
            primaryKey(new ShardId("light", "light", 0)),
            1L * GB,
            primaryKey(new ShardId("light", "light", 1)),
            1L * GB,
            primaryKey(new ShardId("evac", "evac", 0)),
            100L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2", "node3")), shardSizes);

        final Settings settings = Settings.builder()
            .put("cluster.routing.allocation.exclude._name", "node3")
            .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 1.0f)
            .build();
        final AllocationService service = newAllocationService(settings, clusterInfo);
        final ClusterState rerouted = service.reroute(state, "evacuate");
        final ShardRouting evacShard = rerouted.routingTable().index("evac").shard(0).primaryShard();
        assertTrue("Expected evac shard to relocate off excluded node3", evacShard.relocating());
        assertEquals("node2", evacShard.relocatingNodeId());
    }

    public void testDecideRebalanceExplainAllowsBalancedDiskMove() {
        final Metadata metadata = Metadata.builder()
            .put(indexMeta("big", 1, 0))
            .put(indexMeta("medium", 2, 0))
            .put(indexMeta("tiny", 3, 0))
            .build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("big", 0, "node1"), startedPrimary("medium", 0, "node1"), startedPrimary("medium", 1, "node1")),
            "node2",
            List.of(startedPrimary("tiny", 0, "node2"), startedPrimary("tiny", 1, "node2"), startedPrimary("tiny", 2, "node2"))
        );
        final ClusterState state = buildClusterState(metadata, placement);
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("big", "big", 0)),
            500L * GB,
            primaryKey(new ShardId("medium", "medium", 0)),
            50L * GB,
            primaryKey(new ShardId("medium", "medium", 1)),
            50L * GB,
            primaryKey(new ShardId("tiny", "tiny", 0)),
            1L * GB,
            primaryKey(new ShardId("tiny", "tiny", 1)),
            1L * GB,
            primaryKey(new ShardId("tiny", "tiny", 2)),
            1L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2")), shardSizes);
        final BalancedShardsAllocator allocator = new BalancedShardsAllocator(diskOnlySettings());
        final RoutingAllocation allocation = explainAllocation(state, clusterInfo);

        final ShardAllocationDecision mediumDecision = allocator.decideShardAllocation(
            state.routingTable().index("medium").shard(0).primaryShard(),
            allocation
        );
        assertEquals(MoveDecision.class, mediumDecision.getMoveDecision().getClass());
        assertEquals(AllocationDecision.YES, mediumDecision.getMoveDecision().getAllocationDecision());
        assertEquals("node2", mediumDecision.getMoveDecision().getTargetNode().getId());
    }

    public void testDecideRebalanceExplainBlocksOversizedShardMove() {
        final Metadata metadata = Metadata.builder().put(indexMeta("huge", 1, 0)).build();
        final ClusterState state = buildClusterState(
            metadata,
            Map.of("node1", List.of(startedPrimary("huge", 0, "node1")), "node2", List.of())
        );
        final ClusterInfo clusterInfo = buildClusterInfo(
            uniformOneTbDiskUsages(List.of("node1", "node2")),
            Map.of(primaryKey(new ShardId("huge", "huge", 0)), 500L * GB)
        );
        final BalancedShardsAllocator allocator = new BalancedShardsAllocator(diskOnlySettings());
        final RoutingAllocation allocation = explainAllocation(state, clusterInfo);
        final ShardAllocationDecision hugeDecision = allocator.decideShardAllocation(
            state.routingTable().index("huge").shard(0).primaryShard(),
            allocation
        );
        assertEquals(AllocationDecision.NO, hugeDecision.getMoveDecision().getAllocationDecision());
    }

    public void testReplicaFallbackToPrimarySize() {
        final Metadata metadata = Metadata.builder()
            .put(indexMeta("heavy", 1, 1))
            .put(indexMeta("light", 1, 0))
            .put(indexMeta("incoming", 1, 0))
            .build();
        final Map<String, List<ShardRouting>> placement = Map.of(
            "node1",
            List.of(startedPrimary("heavy", 0, "node1")),
            "node2",
            List.of(startedReplica("heavy", 0, "node2")),
            "node3",
            List.of(startedPrimary("light", 0, "node3"))
        );
        final ClusterState state = buildClusterState(metadata, placement, List.of(unassignedPrimary("incoming", 0)));
        // Only primary size [p] is reported in ClusterInfo, NOT replica [r]; node2 should still be seen as heavy via primary fallback.
        final Map<String, Long> shardSizes = Map.of(
            primaryKey(new ShardId("heavy", "heavy", 0)),
            300L * GB,
            primaryKey(new ShardId("light", "light", 0)),
            1L * GB,
            primaryKey(new ShardId("incoming", "incoming", 0)),
            10L * GB
        );
        final ClusterInfo clusterInfo = buildClusterInfo(uniformOneTbDiskUsages(List.of("node1", "node2", "node3")), shardSizes);

        final AllocationService service = newAllocationService(
            Settings.builder().put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 1.0f).build(),
            clusterInfo
        );
        final ClusterState allocated = service.reroute(state, "allocate");
        assertEquals("node3", allocated.routingTable().index("incoming").shard(0).primaryShard().currentNodeId());
    }

    private static IndexMetadata.Builder indexMeta(String name, int shards, int replicas) {
        return IndexMetadata.builder(name).settings(settings(Version.CURRENT)).numberOfShards(shards).numberOfReplicas(replicas);
    }

    private static ShardRouting startedPrimary(String index, int shardId, String nodeId) {
        return TestShardRouting.newShardRouting(index, shardId, nodeId, true, ShardRoutingState.STARTED);
    }

    private static ShardRouting startedReplica(String index, int shardId, String nodeId) {
        return TestShardRouting.newShardRouting(index, shardId, nodeId, false, ShardRoutingState.STARTED);
    }

    private static ShardRouting unassignedPrimary(String index, int shardId) {
        return TestShardRouting.newShardRouting(
            new ShardId(index, IndexMetadata.INDEX_UUID_NA_VALUE, shardId),
            null,
            true,
            ShardRoutingState.UNASSIGNED,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE
        );
    }

    private static String primaryKey(ShardId shardId) {
        return shardId + "[p]";
    }

    private static String shardKey(ShardRouting shard) {
        return shard.shardId() + "[" + (shard.primary() ? "p" : "r") + "]";
    }

    private static Map<String, DiskUsage> uniformOneTbDiskUsages(List<String> nodeIds) {
        final Map<String, DiskUsage> usages = new HashMap<>();
        for (String nodeId : nodeIds) {
            usages.put(nodeId, new DiskUsage(nodeId, nodeId, "/data", 1L * TB, 512L * GB));
        }
        return usages;
    }

    private static ClusterInfo buildClusterInfo(Map<String, DiskUsage> diskUsages, Map<String, Long> shardSizes) {
        return new ClusterInfo(diskUsages, diskUsages, shardSizes, Map.of(), Map.of(), Map.of(), Map.of());
    }

    private static ClusterState buildClusterState(Metadata metadata, Map<String, List<ShardRouting>> placement) {
        return buildClusterState(metadata, placement, List.of());
    }

    private static ClusterState buildClusterState(
        Metadata metadata,
        Map<String, List<ShardRouting>> placement,
        List<ShardRouting> unassignedShards
    ) {
        final DiscoveryNodes.Builder nodesBuilder = buildDiscoveryNodes(placement.keySet());
        final Map<String, IndexRoutingTable.Builder> indexBuilders = new HashMap<>();
        for (IndexMetadata indexMetadata : metadata) {
            indexBuilders.put(indexMetadata.getIndex().getName(), new IndexRoutingTable.Builder(indexMetadata.getIndex()));
        }
        final Map<String, Map<Integer, Set<String>>> inSyncByIndex = registerPlacedShards(placement, indexBuilders);
        for (ShardRouting shard : unassignedShards) {
            indexBuilders.get(shard.getIndexName()).addShard(shard);
        }
        final RoutingTable.Builder rtBuilder = RoutingTable.builder();
        indexBuilders.values().forEach(rtBuilder::add);
        return ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.getDefault(Settings.EMPTY))
            .metadata(applyInSyncAllocationIds(metadata, inSyncByIndex))
            .nodes(nodesBuilder)
            .routingTable(rtBuilder.build())
            .build();
    }

    private static DiscoveryNodes.Builder buildDiscoveryNodes(Set<String> nodeIds) {
        final DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder();
        for (String nodeId : nodeIds) {
            nodesBuilder.add(newNode(nodeId, nodeId, Collections.emptyMap()));
        }
        return nodesBuilder;
    }

    private static Map<String, Map<Integer, Set<String>>> registerPlacedShards(
        Map<String, List<ShardRouting>> placement,
        Map<String, IndexRoutingTable.Builder> indexBuilders
    ) {
        final Map<String, Map<Integer, Set<String>>> inSyncByIndex = new HashMap<>();
        for (List<ShardRouting> shards : placement.values()) {
            for (ShardRouting shard : shards) {
                indexBuilders.get(shard.getIndexName()).addShard(shard);
                if (shard.active()) {
                    inSyncByIndex.computeIfAbsent(shard.getIndexName(), k -> new HashMap<>())
                        .computeIfAbsent(shard.id(), k -> new HashSet<>())
                        .add(shard.allocationId().getId());
                }
            }
        }
        return inSyncByIndex;
    }

    private static Metadata applyInSyncAllocationIds(Metadata metadata, Map<String, Map<Integer, Set<String>>> inSyncByIndex) {
        final Metadata.Builder metadataBuilder = Metadata.builder(metadata);
        for (Map.Entry<String, Map<Integer, Set<String>>> entry : inSyncByIndex.entrySet()) {
            final IndexMetadata.Builder idxBuilder = IndexMetadata.builder(metadata.index(entry.getKey()));
            entry.getValue().forEach(idxBuilder::putInSyncAllocationIds);
            metadataBuilder.put(idxBuilder);
        }
        return metadataBuilder.build();
    }

    private record ShardRange(String index, int startId, int count) {
    }

    private static List<ShardRouting> startedPrimaries(ShardRange range, String nodeId) {
        final List<ShardRouting> shards = new ArrayList<>(range.count());
        for (int i = 0; i < range.count(); i++) {
            shards.add(startedPrimary(range.index(), range.startId() + i, nodeId));
        }
        return shards;
    }

    private static List<ShardRouting> concatShards(List<ShardRouting> first, List<ShardRouting> second) {
        final List<ShardRouting> combined = new ArrayList<>(first.size() + second.size());
        combined.addAll(first);
        combined.addAll(second);
        return combined;
    }

    private static Settings diskOnlySettings() {
        return Settings.builder()
            .put(BalancedShardsAllocator.INDEX_BALANCE_FACTOR_SETTING.getKey(), 0.0f)
            .put(BalancedShardsAllocator.SHARD_BALANCE_FACTOR_SETTING.getKey(), 0.0f)
            .put(BalancedShardsAllocator.DISK_USAGE_BALANCE_FACTOR_SETTING.getKey(), 1.0f)
            .build();
    }

    private RoutingAllocation explainAllocation(ClusterState state, ClusterInfo clusterInfo) {
        final RoutingAllocation allocation = new RoutingAllocation(
            yesAllocationDeciders(),
            new RoutingNodes(state, false),
            state,
            clusterInfo,
            null,
            System.nanoTime()
        );
        allocation.debugDecision(true);
        return allocation;
    }

    private static AllocationService newAllocationService(Settings settings, ClusterInfo clusterInfo) {
        final Settings effective = Settings.builder()
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey(), false)
            .put("cluster.routing.allocation.cluster_concurrent_rebalance", 100)
            .put(settings)
            .build();
        final ClusterSettings clusterSettings = new ClusterSettings(effective, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final ClusterInfoService infoService = () -> clusterInfo;
        return new MockAllocationService(
            randomAllocationDeciders(effective, clusterSettings, random()),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(effective, clusterSettings),
            infoService,
            SNAPSHOT_INFO_SERVICE_WITH_NO_SHARD_SIZES,
            effective
        );
    }

    private static ClusterState settleRebalance(ClusterState state, ClusterInfo clusterInfo, Settings settings) {
        final AllocationService service = newAllocationService(settings, clusterInfo);
        ClusterState current = state;
        for (int round = 0; round < 20; round++) {
            final ClusterState next = service.reroute(current, "rebalance-" + round);
            final List<ShardRouting> relocating = next.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING);
            if (relocating.isEmpty()) {
                return next;
            }
            current = startRelocatingShards(service, next);
        }
        return current;
    }

    private static ClusterState startRelocatingShards(AllocationService service, ClusterState state) {
        final List<ShardRouting> initializing = state.getRoutingNodes().shardsWithState(ShardRoutingState.INITIALIZING);
        return service.applyStartedShards(state, initializing);
    }

    private static long bytesOnNode(RoutingNode node, Map<String, Long> shardSizes) {
        long total = 0L;
        for (ShardRouting shard : node) {
            if (shard.state() != ShardRoutingState.RELOCATING) {
                total += shardSizes.getOrDefault(shardKey(shard), 0L);
            }
        }
        return total;
    }

    private static long diskSpread(ClusterState state, Map<String, Long> shardSizes) {
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (RoutingNode node : state.getRoutingNodes()) {
            final long bytes = bytesOnNode(node, shardSizes);
            min = Math.min(min, bytes);
            max = Math.max(max, bytes);
        }
        return max - min;
    }

    private static int countIndexShardsOnNode(RoutingNode node, String indexName) {
        int count = 0;
        for (ShardRouting shard : node) {
            if (shard.getIndexName().equals(indexName)) {
                count++;
            }
        }
        return count;
    }

    private LocalShardsBalancer newBalancer(
        ClusterState state,
        ClusterInfo clusterInfo,
        BalancedShardsAllocator.WeightFunction weightFunction
    ) {
        final RoutingAllocation allocation = new RoutingAllocation(
            yesAllocationDeciders(),
            new RoutingNodes(state, false),
            state,
            clusterInfo,
            null,
            System.nanoTime()
        );
        return new LocalShardsBalancer(logger, allocation, null, weightFunction, 1.0f, false, false, true, false, () -> false);
    }

    private static BalancedShardsAllocator.ModelNode modelNodeFor(RoutingNode routingNode, Map<String, Long> shardSizes) {
        final BalancedShardsAllocator.ModelNode node = new BalancedShardsAllocator.ModelNode(routingNode);
        for (ShardRouting shard : routingNode) {
            node.addShard(shard, shardSizes.getOrDefault(shardKey(shard), 0L));
        }
        return node;
    }
}
