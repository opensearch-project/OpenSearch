/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation.allocator;

import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.CheckedRunnable;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.Settings;
import org.opensearch.indices.recovery.PeerRecoverySourceService;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class DesiredPlacementIT extends OpenSearchIntegTestCase {
    private static final String ENABLED = "cluster.routing.allocation.desired_placement.enabled";
    private static final String INCLUDE = "index.routing.allocation.include._name";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put("cluster.routing.allocation.cluster_concurrent_rebalance", 1)
            .build();
    }

    public void testReusesPlacementAndRespectsChangedAllocationFilters() throws Exception {
        List<String> nodes = internalCluster().startNodes(3);
        createPinnedIndex(nodes.get(0));
        assertNull(allocator().planner());

        setEnabled(true);
        DesiredPlacementPlanner planner = awaitPlanner();
        int initialReuses = planner.reuses();
        allowNodes(nodes.get(0), nodes.get(1));
        assertBalanced(nodes.get(0), nodes.get(1));
        assertBusy(() -> assertTrue("expected reuse across recoveries", planner.reuses() > initialReuses));

        // An excluded node must be evacuated even if it appeared in a previous balance plan.
        allowNodes(nodes.get(0), nodes.get(2));
        assertBalanced(nodes.get(0), nodes.get(2));
    }

    public void testRerouteDuringRecoveryPreservesTransferAndConverges() throws Exception {
        List<String> nodes = internalCluster().startNodes(2);
        createPinnedIndex(nodes.get(0));
        setEnabled(true);
        awaitPlanner();
        withFirstRecoveryHeld(nodes, () -> {
            ClusterService manager = internalCluster().getCurrentClusterManagerNodeInstance(ClusterService.class);
            List<ShardRouting> pending = manager.state().getRoutingNodes().shardsWithState("test", INITIALIZING);
            assertEquals(1, pending.size());
            ClusterState rerouted = reroute(manager);
            assertEquals(pending, rerouted.getRoutingNodes().shardsWithState("test", INITIALIZING));
            assertEquals(1, rerouted.getRoutingNodes().getRelocatingShardCount());
        });
        assertBalanced(nodes.get(0), nodes.get(1));
    }

    public void testRebalancingResumesWhenClusterRecoveryBudgetOpens() throws Exception {
        List<String> nodes = internalCluster().startNodes(2);
        createPinnedIndex(nodes.get(0));
        setEnabled(true);
        awaitPlanner();
        String limit = "cluster.routing.allocation.cluster_concurrent_recoveries";
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(Settings.builder().put(limit, 0)));
        try {
            allowNodes(nodes.get(0), nodes.get(1));
            ClusterState blocked = reroute(internalCluster().getCurrentClusterManagerNodeInstance(ClusterService.class));
            String source = blocked.nodes().resolveNode(nodes.get(0)).getId();
            assertEquals(8, blocked.getRoutingNodes().node(source).shardsWithState("test", STARTED).size());
            assertEquals(0, blocked.getRoutingNodes().getRelocatingShardCount());
        } finally {
            assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(Settings.builder().putNull(limit)));
        }
        assertBalanced(nodes.get(0), nodes.get(1));
    }

    private ClusterState reroute(ClusterService manager) throws Exception {
        PlainActionFuture<ClusterState> result = new PlainActionFuture<>();
        manager.getRerouteService().reroute("verify live recovery limits", Priority.NORMAL, result);
        return result.get(30, TimeUnit.SECONDS);
    }

    public void testDisablingPreservesActiveRecoveryAndRestoresStockBalancing() throws Exception {
        List<String> nodes = internalCluster().startNodes(2);
        createPinnedIndex(nodes.get(0));
        setEnabled(true);
        DesiredPlacementPlanner planner = awaitPlanner();

        withFirstRecoveryHeld(nodes, () -> {
            ClusterService manager = internalCluster().getCurrentClusterManagerNodeInstance(ClusterService.class);
            List<ShardRouting> pending = manager.state().getRoutingNodes().shardsWithState("test", INITIALIZING);
            setEnabled(false);
            assertBusy(() -> assertNull(allocator().planner()));
            assertEquals(pending, manager.state().getRoutingNodes().shardsWithState("test", INITIALIZING));
        });
        // Only one of four required moves was in flight. The default allocator must finish the rest unaided.
        assertBalanced(nodes.get(0), nodes.get(1));
        assertNull(allocator().planner());

        int previousComputations = planner.computations();
        setEnabled(true);
        assertBusy(() -> assertTrue(planner.computations() > previousComputations));
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(Settings.builder().putNull(ENABLED)));
        assertBusy(() -> assertNull(allocator().planner()));
    }

    public void testNewClusterManagerResumesBalancingDuringRecovery() throws Exception {
        internalCluster().startClusterManagerOnlyNodes(3);
        List<String> nodes = internalCluster().startDataOnlyNodes(2);
        createPinnedIndex(nodes.get(0));
        setEnabled(true);
        DesiredPlacementPlanner previous = awaitPlanner();

        withFirstRecoveryHeld(nodes, () -> {
            long term = getClusterState().term();
            internalCluster().stopCurrentClusterManagerNode();
            internalCluster().validateClusterFormed();
            assertTrue(getClusterState().term() > term);
            assertNotSame(previous, awaitPlanner());
        });
        assertBalanced(nodes.get(0), nodes.get(1));
    }

    private void withFirstRecoveryHeld(List<String> nodes, CheckedRunnable<Exception> whileHeld) throws Exception {
        MockTransportService source = (MockTransportService) internalCluster().getInstance(TransportService.class, nodes.get(0));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        source.addRequestHandlingBehavior(PeerRecoverySourceService.Actions.START_RECOVERY, (handler, request, channel, task) -> {
            started.countDown();
            assertTrue("recovery was never released", release.await(60, TimeUnit.SECONDS));
            handler.messageReceived(request, channel, task);
        });
        try {
            allowNodes(nodes.get(0), nodes.get(1));
            assertTrue("first recovery never started", started.await(30, TimeUnit.SECONDS));
            // The target can request recovery before the cluster manager finishes applying the published state.
            ClusterService manager = internalCluster().getCurrentClusterManagerNodeInstance(ClusterService.class);
            assertBusy(() -> assertEquals(1, manager.state().getRoutingNodes().shardsWithState("test", INITIALIZING).size()));
            whileHeld.run();
        } finally {
            release.countDown();
            source.clearInboundRules();
        }
    }

    private void createPinnedIndex(String source) {
        Settings settings = Settings.builder()
            .put("index.number_of_shards", 8)
            .put("index.number_of_replicas", 0)
            .put(INCLUDE, source)
            .build();
        createIndex("test", settings);
        ensureGreen("test");
    }

    private void allowNodes(String first, String second) {
        Settings.Builder filter = Settings.builder().put(INCLUDE, first + "," + second);
        assertAcked(client().admin().indices().prepareUpdateSettings("test").setSettings(filter));
    }

    private void assertBalanced(String first, String second) throws Exception {
        ClusterService cluster = internalCluster().getCurrentClusterManagerNodeInstance(ClusterService.class);
        assertBusy(() -> {
            ClusterState state = cluster.state();
            for (String name : List.of(first, second)) {
                String id = state.nodes().resolveNode(name).getId();
                assertEquals(4, state.getRoutingNodes().node(id).shardsWithState("test", STARTED).size());
            }
            assertTrue(state.getRoutingNodes().shardsWithState("test", INITIALIZING, RELOCATING).isEmpty());
        }, 40, TimeUnit.SECONDS);
    }

    private void setEnabled(boolean enabled) {
        assertAcked(client().admin().cluster().prepareUpdateSettings().setPersistentSettings(Settings.builder().put(ENABLED, enabled)));
    }

    private BalancedShardsAllocator allocator() {
        return (BalancedShardsAllocator) internalCluster().getCurrentClusterManagerNodeInstance(ShardsAllocator.class);
    }

    private DesiredPlacementPlanner awaitPlanner() throws Exception {
        BalancedShardsAllocator allocator = allocator();
        assertBusy(() -> {
            DesiredPlacementPlanner planner = allocator.planner();
            assertNotNull(planner);
            assertTrue(planner.computations() > 0);
        });
        return allocator.planner();
    }
}
