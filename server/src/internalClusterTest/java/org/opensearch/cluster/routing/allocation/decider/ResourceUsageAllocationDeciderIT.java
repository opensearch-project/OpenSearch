/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.decider;

import org.opensearch.action.admin.cluster.allocation.ClusterAllocationExplanation;
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.support.ActiveShardCount;
import org.opensearch.cluster.ClusterInfoService;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.InternalClusterInfoService;
import org.opensearch.cluster.MockInternalClusterInfoService;
import org.opensearch.cluster.health.ClusterHealthStatus;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.AllocationDecision;
import org.opensearch.cluster.routing.allocation.NodeAllocationResult;
import org.opensearch.cluster.routing.allocation.ResourceUsageAllocationSettings;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.node.IoUsageStats;
import org.opensearch.node.NodeResourceUsageStats;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Runs the CPU and JVM heap usage allocation deciders on a real in-memory cluster. Node usage is faked through
 * {@link MockInternalClusterInfoService} so that one node can be made "hot" deterministically.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class ResourceUsageAllocationDeciderIT extends OpenSearchIntegTestCase {

    private static final String CPU_ENABLED = ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_ENABLED_SETTING
        .getKey();
    private static final String JVM_ENABLED = ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING
        .getKey();

    /** nodeId -> {memoryPercent, cpuPercent}; nodes missing from the map report 10% for both */
    private final Map<String, double[]> usage = new ConcurrentHashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singletonList(MockInternalClusterInfoService.TestPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        // the first scheduled cluster info refresh uses this interval (10s is the minimum); later ones use 200ms, see startNodes
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(InternalClusterInfoService.INTERNAL_CLUSTER_INFO_UPDATE_INTERVAL_SETTING.getKey(), "10s")
            .build();
    }

    private List<String> startNodes() {
        internalCluster().startNodes(3);
        ensureStableCluster(3);
        final MockInternalClusterInfoService service = clusterInfoService();
        service.setUpdateFrequency(TimeValue.timeValueMillis(200));
        service.setNodeResourceUsageFunctionAndRefresh(this::stats);
        return nodeIds();
    }

    private NodeResourceUsageStats stats(String nodeId) {
        final double[] values = usage.getOrDefault(nodeId, new double[] { 10.0, 10.0 });
        return new NodeResourceUsageStats(nodeId, System.currentTimeMillis(), values[0], values[1], new IoUsageStats(0.0), 0.0);
    }

    private void setUsage(String nodeId, double memoryPercent, double cpuPercent) {
        usage.put(nodeId, new double[] { memoryPercent, cpuPercent });
        clusterInfoService().refresh();
    }

    private void setUsageForAll(List<String> nodeIds, double memoryPercent, double cpuPercent) {
        nodeIds.forEach(id -> usage.put(id, new double[] { memoryPercent, cpuPercent }));
        clusterInfoService().refresh();
    }

    private void enable(String... keys) {
        final Settings.Builder settings = Settings.builder();
        for (String key : keys) {
            settings.put(key, true);
        }
        assertAcked(client().admin().cluster().prepareUpdateSettings().setTransientSettings(settings));
    }

    private void createIndex(String name, int shards, int replicas) {
        assertAcked(
            prepareCreate(name).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, replicas)
            )
        );
    }

    // ---- placement ----

    public void testReplicaIsThrottledOnCpuHotNode() throws Exception {
        startNodes();
        enable(CPU_ENABLED);
        final String hot = nodeWithoutCopyOf(createIndexWithPrimaryOnly("test"));
        setUsage(hot, 10.0, 97.0);
        setReplicas("test", 2);
        ensureYellow("test");

        assertThat(clusterState().getRoutingNodes().node(hot).size(), equalTo(0));
        assertThat(health("test"), equalTo(ClusterHealthStatus.YELLOW));
        final NodeAllocationResult result = explainUnassignedReplica("test", hot);
        assertThat(result.getNodeDecision(), equalTo(AllocationDecision.THROTTLED));
        assertDecision(
            result.getCanAllocateDecision(),
            CpuUsageAllocationDecider.NAME,
            Decision.Type.THROTTLE,
            "at or above the throttle threshold"
        );
    }

    public void testAllNodesHotHoldsPrimariesUntilUsageDrops() throws Exception {
        final List<String> nodeIds = startNodes();
        enable(CPU_ENABLED, JVM_ENABLED);
        setUsageForAll(nodeIds, 99.0, 99.0);

        // primaries are throttled like replicas, so with every node hot nothing is placed
        createIndexWithoutWaiting("test", 3, 1);
        assertBusy(() -> {
            final ClusterState state = clusterState();
            assertThat(state.routingTable().index("test").shardsWithState(ShardRoutingState.UNASSIGNED).size(), equalTo(6));
            // the monitor relies on this status to know that something is waiting
            for (ShardRouting shard : state.routingTable().index("test").shardsWithState(ShardRoutingState.UNASSIGNED)) {
                if (shard.primary()) {
                    assertThat(
                        shard.unassignedInfo().getLastAllocationStatus(),
                        equalTo(UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED)
                    );
                }
            }
        }, 30, TimeUnit.SECONDS);
        // a new index's primaries that are throttled rather than denied report YELLOW, not RED (see ClusterShardHealth)
        assertThat(health("test"), equalTo(ClusterHealthStatus.YELLOW));
        assertThat(clusterState().routingTable().index("test").primaryShardsActive(), equalTo(0));

        // no explicit reroute: the monitor reroutes once the throttled nodes cool down
        setUsageForAll(nodeIds, 10.0, 10.0);
        assertBusy(() -> assertThat(health("test"), equalTo(ClusterHealthStatus.GREEN)), 30, TimeUnit.SECONDS);
    }

    public void testHotNodeDoesNotReceiveRelocations() throws Exception {
        final List<String> nodeIds = startNodes();
        enable(CPU_ENABLED);
        createIndex("test", 6, 0);
        ensureGreen("test");

        final String hot = nodeIds.get(0);
        final String drained = nodeIds.get(1);
        final Set<ShardId> onHotBefore = shardIdsOn(hot);
        setUsage(hot, 10.0, 97.0);

        // drain one node: none of its shards may move to the hot node, and the hot node keeps what it had
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setTransientSettings(Settings.builder().put("cluster.routing.allocation.exclude._id", drained))
        );
        assertBusy(() -> {
            final ClusterState state = clusterState();
            assertThat(state.getRoutingNodes().node(drained).size(), equalTo(0));
            assertThat(state.getRoutingNodes().shardsWithState(ShardRoutingState.RELOCATING).size(), equalTo(0));
        }, 30, TimeUnit.SECONDS);
        ensureGreen("test");
        assertThat(shardIdsOn(hot), equalTo(onHotBefore));
    }

    // ---- recovery once usage drops ----

    /**
     * Checks that shards held back by a hot node are placed once usage drops, without any explicit reroute: the
     * {@link org.opensearch.cluster.routing.allocation.ResourceUsageMonitor} triggers it.
     */
    public void testReplicaAssignedAfterUsageDropsWithoutReroute() throws Exception {
        startNodes();
        enable(CPU_ENABLED);
        final String hot = nodeWithoutCopyOf(createIndexWithPrimaryOnly("test"));
        setUsage(hot, 10.0, 97.0);
        setReplicas("test", 2);
        // wait until the replica on the cool node has started, so that its shard-started reroute cannot be what places
        // the held-back replica later
        final ClusterHealthResponse settled = client().admin()
            .cluster()
            .prepareHealth("test")
            .setWaitForYellowStatus()
            .setWaitForNoInitializingShards(true)
            .setWaitForNoRelocatingShards(true)
            .setWaitForEvents(Priority.LANGUID)
            .get();
        assertFalse(settled.isTimedOut());
        assertThat(settled.getActiveShards(), equalTo(2));
        assertThat(clusterState().getRoutingNodes().node(hot).size(), equalTo(0));
        // the waiting copy is a replica, which keeps NO_ATTEMPT: core only records DECIDERS_THROTTLED for primaries
        final ShardRouting waiting = clusterState().routingTable().index("test").shardsWithState(ShardRoutingState.UNASSIGNED).get(0);
        assertFalse(waiting.primary());

        setUsage(hot, 10.0, 10.0);
        assertBusy(() -> assertThat(health("test"), equalTo(ClusterHealthStatus.GREEN)), 30, TimeUnit.SECONDS);
        assertThat(clusterState().getRoutingNodes().node(hot).size(), equalTo(1));
    }

    // ---- helpers ----

    /** Creates a one-shard index with no replicas and returns the node that holds its primary. */
    /** Creates an index without waiting for any shard to become active, for indices whose primaries may be throttled. */
    private void createIndexWithoutWaiting(String name, int shards, int replicas) {
        assertAcked(
            prepareCreate(name).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, replicas)
            ).setWaitForActiveShards(ActiveShardCount.NONE)
        );
    }

    private String createIndexWithPrimaryOnly(String index) {
        createIndex(index, 1, 0);
        ensureGreen(index);
        return clusterState().routingTable().index(index).shard(0).primaryShard().currentNodeId();
    }

    private String nodeWithoutCopyOf(String primaryNodeId) {
        return nodeIds().stream().filter(id -> id.equals(primaryNodeId) == false).findFirst().orElseThrow();
    }

    private void setReplicas(String index, int replicas) {
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(index)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, replicas))
        );
    }

    private Set<ShardId> shardIdsOn(String nodeId) {
        final Set<ShardId> shardIds = new HashSet<>();
        clusterState().getRoutingNodes().node(nodeId).forEach(shard -> shardIds.add(shard.shardId()));
        return shardIds;
    }

    private static void assertDecision(Decision decision, String label, Decision.Type type, String explanationPart) {
        final List<Decision> matching = decision.getDecisions().stream().filter(d -> label.equals(d.label())).collect(Collectors.toList());
        assertThat("no decision from [" + label + "] in " + decision, matching.size(), equalTo(1));
        assertThat(matching.get(0).type(), equalTo(type));
        assertThat(matching.get(0).getExplanation(), containsString(explanationPart));
    }

    private MockInternalClusterInfoService clusterInfoService() {
        return (MockInternalClusterInfoService) internalCluster().getCurrentClusterManagerNodeInstance(ClusterInfoService.class);
    }

    private ClusterState clusterState() {
        return client().admin().cluster().prepareState().get().getState();
    }

    private ClusterHealthStatus health(String index) {
        return client().admin().cluster().prepareHealth(index).get().getStatus();
    }

    private List<String> nodeIds() {
        return StreamSupport.stream(clusterState().nodes().getDataNodes().values().spliterator(), false)
            .map(DiscoveryNode::getId)
            .sorted()
            .collect(Collectors.toList());
    }

    private NodeAllocationResult explainUnassignedReplica(String index, String nodeId) {
        final ClusterAllocationExplanation explanation = client().admin()
            .cluster()
            .prepareAllocationExplain()
            .setIndex(index)
            .setShard(0)
            .setPrimary(false)
            .get()
            .getExplanation();
        assertThat(explanation.getShardState(), equalTo(ShardRoutingState.UNASSIGNED));
        return explanation.getShardAllocationDecision()
            .getAllocateDecision()
            .getNodeDecisions()
            .stream()
            .filter(result -> result.getNode().getId().equals(nodeId))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no allocation decision for node " + nodeId));
    }
}
