/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterInfo;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.node.IoUsageStats;
import org.opensearch.node.NodeResourceUsageStats;
import org.opensearch.test.OpenSearchTestCase;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

public class ResourceUsageMonitorTests extends OpenSearchTestCase {

    private static final long NOW = 1_000_000_000L;
    private static final String CPU_ENABLED = ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_ENABLED_SETTING
        .getKey();
    private static final String JVM_ENABLED = ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_JVM_ENABLED_SETTING
        .getKey();

    private final AtomicInteger reroutes = new AtomicInteger();
    private static final IndexMetadata INDEX = indexMetadata("test");
    private static final ShardId SHARD = new ShardId(INDEX.getIndex(), 0);

    private final ResourceUsageThrottleTracker tracker = new ResourceUsageThrottleTracker();
    // by default a shard is waiting after a throttled allocation attempt, so cooled-down throttled nodes trigger a reroute
    private final AtomicReference<ClusterState> clusterState = new AtomicReference<>(
        stateWithUnassignedShard(UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED)
    );

    private ResourceUsageMonitor monitor(Settings settings) {
        return monitor(settings, new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
    }

    private ResourceUsageMonitor monitor(Settings settings, ClusterSettings clusterSettings) {
        return new ResourceUsageMonitor(settings, clusterSettings, () -> NOW, (reason, priority, listener) -> {
            assertThat(reason, equalTo("resource usage monitor"));
            reroutes.incrementAndGet();
            listener.onResponse(null);
        }, tracker, clusterState::get);
    }

    private static Settings cpuEnabled() {
        return Settings.builder().put(CPU_ENABLED, true).build();
    }

    /** cpu and memory usage per node, all sampled at {@code timestamp} */
    private static ClusterInfo infoAt(long timestamp, Object... nodeCpuMemory) {
        final Map<String, NodeResourceUsageStats> stats = new HashMap<>();
        for (int i = 0; i < nodeCpuMemory.length; i += 3) {
            final String nodeId = (String) nodeCpuMemory[i];
            final double cpu = (Double) nodeCpuMemory[i + 1];
            final double memory = (Double) nodeCpuMemory[i + 2];
            stats.put(nodeId, new NodeResourceUsageStats(nodeId, timestamp, memory, cpu, new IoUsageStats(0.0), 0.0));
        }
        return new ClusterInfo(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), stats);
    }

    private static ClusterInfo info(Object... nodeCpuMemory) {
        return infoAt(NOW, nodeCpuMemory);
    }

    /** records that the deciders throttled {@link #SHARD} on the given node */
    private void throttled(String nodeId) {
        tracker.onThrottled(nodeId, SHARD);
    }

    private static IndexMetadata indexMetadata(String name) {
        return IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    /** a cluster state whose only shard is {@link #SHARD}, unassigned, with a last allocation attempt that ended with {@code status} */
    private static ClusterState stateWithUnassignedShard(UnassignedInfo.AllocationStatus status) {
        return stateWithUnassignedShard(INDEX, status);
    }

    /**
     * A cluster state where {@link #SHARD}'s primary is started and its only replica is unassigned with {@code status}. Core
     * never records {@link UnassignedInfo.AllocationStatus#DECIDERS_THROTTLED} for replicas, so a throttled replica keeps
     * its previous status, typically {@link UnassignedInfo.AllocationStatus#NO_ATTEMPT}.
     */
    private static ClusterState stateWithUnassignedReplica(UnassignedInfo.AllocationStatus status) {
        final IndexMetadata indexMetadata = IndexMetadata.builder(INDEX).numberOfReplicas(1).build();
        final ShardRouting primary = TestShardRouting.newShardRouting(SHARD, "b", true, ShardRoutingState.STARTED);
        final ShardRouting replica = ShardRouting.newUnassigned(
            SHARD,
            false,
            RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(
                UnassignedInfo.Reason.REPLICA_ADDED,
                "test",
                null,
                0,
                System.nanoTime(),
                System.currentTimeMillis(),
                false,
                status,
                Set.of()
            )
        );
        final IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(indexMetadata.getIndex())
            .addIndexShard(new IndexShardRoutingTable.Builder(SHARD).addShard(primary).addShard(replica).build())
            .build();
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
            .build();
    }

    private static ClusterState stateWithUnassignedShard(IndexMetadata indexMetadata, UnassignedInfo.AllocationStatus status) {
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final UnassignedInfo unassignedInfo = new UnassignedInfo(
            UnassignedInfo.Reason.INDEX_CREATED,
            "test",
            null,
            0,
            System.nanoTime(),
            System.currentTimeMillis(),
            false,
            status,
            Set.of()
        );
        final ShardRouting shard = ShardRouting.newUnassigned(
            shardId,
            true,
            RecoverySource.EmptyStoreRecoverySource.INSTANCE,
            unassignedInfo
        );
        final IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(indexMetadata.getIndex())
            .addIndexShard(new IndexShardRoutingTable.Builder(shardId).addShard(shard).build())
            .build();
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
            .build();
    }

    public void testReroutesWhenThrottledNodeCoolsDown() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        monitor.onNewInfo(info("a", 97.0, 10.0, "b", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        monitor.onNewInfo(info("a", 10.0, 10.0, "b", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
        // the record was cleared, so further cool samples do not reroute again
        monitor.onNewInfo(info("a", 10.0, 10.0, "b", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
    }

    public void testNoRerouteWhenAnotherNodeCoolsDown() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("b");
        // "a" cools down but only "b", which is still hot, has something held back
        monitor.onNewInfo(info("a", 97.0, 10.0, "b", 97.0, 10.0));
        monitor.onNewInfo(info("a", 10.0, 10.0, "b", 97.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of("b")));
    }

    public void testThresholdCountsAsHot() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        monitor.onNewInfo(info("a", 95.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        monitor.onNewInfo(info("a", 94.9, 10.0));
        assertThat(reroutes.get(), equalTo(1));
    }

    public void testOneRerouteForSeveralCooledNodes() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        throttled("b");
        monitor.onNewInfo(info("a", 10.0, 10.0, "b", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testThrottleRecordedAfterRerouteTriggersAnotherReroute() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
        // an allocation run still using older stats throttles "a" again after the monitor saw it cool
        throttled("a");
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(2));
    }

    public void testOnlyEnabledResourceCounts() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // heap is at 99% but the JVM decider is disabled, so the node counts as cool
        monitor.onNewInfo(info("a", 10.0, 99.0));
        assertThat(reroutes.get(), equalTo(1));
    }

    public void testNodeStillHotOnOtherResourceDoesNotReroute() {
        final ResourceUsageMonitor monitor = monitor(Settings.builder().put(CPU_ENABLED, true).put(JVM_ENABLED, true).build());
        throttled("a");
        // CPU dropped but heap is still hot: the node is still held back
        monitor.onNewInfo(info("a", 10.0, 97.0));
        assertThat(reroutes.get(), equalTo(0));
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
    }

    public void testDisabledNeverReroutesAndClearsRecords() {
        final ResourceUsageMonitor monitor = monitor(Settings.EMPTY);
        throttled("a");
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testStaleOrMissingStatsCountAsCooledDown() {
        // the deciders fail open on stale or missing stats, so shards held back on that node become allocatable
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        monitor.onNewInfo(infoAt(NOW - TimeValue.timeValueMinutes(5).millis(), "a", 97.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));

        throttled("a");
        monitor.onNewInfo(info("b", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(2));
    }

    public void testUnknownValuesCountAsCool() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        monitor.onNewInfo(info("a", -1.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
        throttled("a");
        monitor.onNewInfo(info("a", 0.0, 10.0));
        assertThat(reroutes.get(), equalTo(2));
    }

    public void testNoRerouteOnceRecordedShardIsAssigned() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // the throttled shard was placed on another node, or its index was deleted
        clusterState.set(ClusterState.builder(ClusterName.DEFAULT).build());
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        // nothing can be waiting on that record any more, so it is dropped
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testReroutesForThrottledReplica() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // a throttled replica keeps NO_ATTEMPT, because core only records DECIDERS_THROTTLED for primaries
        clusterState.set(stateWithUnassignedReplica(UnassignedInfo.AllocationStatus.NO_ATTEMPT));
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testNoRerouteOnceThrottledReplicaIsAssigned() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // primary and replica both started: only an unassigned copy counts as waiting
        final IndexMetadata indexMetadata = IndexMetadata.builder(INDEX).numberOfReplicas(1).build();
        final IndexRoutingTable indexRoutingTable = IndexRoutingTable.builder(indexMetadata.getIndex())
            .addIndexShard(
                new IndexShardRoutingTable.Builder(SHARD).addShard(
                    TestShardRouting.newShardRouting(SHARD, "b", true, ShardRoutingState.STARTED)
                ).addShard(TestShardRouting.newShardRouting(SHARD, "c", false, ShardRoutingState.STARTED)).build()
            )
            .build();
        clusterState.set(
            ClusterState.builder(ClusterName.DEFAULT)
                .metadata(Metadata.builder().put(indexMetadata, false))
                .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
                .build()
        );
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testNoRerouteForShardThrottledByAnotherDecider() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // another index's shard is throttled, for example by the concurrent recoveries limit, but not by these deciders
        clusterState.set(stateWithUnassignedShard(indexMetadata("other"), UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED));
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testNoRerouteForRecreatedIndexWithSameName() {
        final ResourceUsageMonitor monitor = monitor(cpuEnabled());
        throttled("a");
        // an index with the same name but a new UUID is not the shard that was throttled
        final IndexMetadata recreated = IndexMetadata.builder("test")
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, "recreated-uuid"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        clusterState.set(stateWithUnassignedShard(recreated, UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED));
        monitor.onNewInfo(info("a", 10.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
    }

    public void testReroutesWhateverTheAllocationStatus() {
        // the record shows these deciders throttled the shard, so any unassigned copy counts as waiting
        for (UnassignedInfo.AllocationStatus status : UnassignedInfo.AllocationStatus.values()) {
            reroutes.set(0);
            throttled("a");
            clusterState.set(stateWithUnassignedShard(status));
            monitor(cpuEnabled()).onNewInfo(info("a", 10.0, 10.0));
            assertThat(status.toString(), reroutes.get(), equalTo(1));
            assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
        }
    }

    public void testDoesNotReadClusterStateWhileThrottledNodeIsHot() {
        final ResourceUsageMonitor monitor = new ResourceUsageMonitor(
            cpuEnabled(),
            new ClusterSettings(cpuEnabled(), ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            () -> NOW,
            (reason, priority, listener) -> fail("unexpected reroute"),
            tracker,
            () -> {
                throw new AssertionError("cluster state should only be read once a throttled node has cooled down");
            }
        );
        throttled("a");
        monitor.onNewInfo(info("a", 97.0, 10.0));
        // the record is kept while the node is hot
        assertThat(tracker.throttledShards("a"), equalTo(Set.of(SHARD)));
    }

    public void testFollowsDynamicSettings() {
        final ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        final ResourceUsageMonitor monitor = monitor(Settings.EMPTY, clusterSettings);
        clusterSettings.applySettings(
            Settings.builder()
                .put(CPU_ENABLED, true)
                .put(ResourceUsageAllocationSettings.CLUSTER_ROUTING_ALLOCATION_RESOURCE_CPU_THROTTLE_THRESHOLD_SETTING.getKey(), 50.0)
                .build()
        );
        throttled("a");
        monitor.onNewInfo(info("a", 55.0, 10.0));
        assertThat(reroutes.get(), equalTo(0));
        monitor.onNewInfo(info("a", 45.0, 10.0));
        assertThat(reroutes.get(), equalTo(1));
    }
}
