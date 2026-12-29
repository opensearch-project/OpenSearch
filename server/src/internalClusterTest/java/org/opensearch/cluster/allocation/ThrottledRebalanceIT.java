/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.allocation;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.routing.RoutingNode;
import org.opensearch.common.settings.Settings;
import org.opensearch.indices.recovery.PeerRecoverySourceService;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.opensearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.opensearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.opensearch.cluster.routing.ShardRoutingState.STARTED;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class ThrottledRebalanceIT extends OpenSearchIntegTestCase {
    private static final String INCLUDE = "index.routing.allocation.include._name";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    public void testDeferredRebalanceCompletesAfterRecovery() throws Exception {
        List<String> nodes = internalCluster().startNodes(
            4,
            Settings.builder()
                .put("cluster.routing.allocation.node_concurrent_incoming_recoveries", 1)
                .put("cluster.routing.allocation.cluster_concurrent_rebalance", 4)
                .put("cluster.routing.allocation.allow_rebalance", "always")
                .build()
        );
        String donor = nodes.get(0);
        String source = nodes.get(1);
        String target = nodes.get(2);
        String replica = nodes.get(3);
        createPinnedIndex("first", 4, 0, donor);
        createPinnedIndex("second", 4, 0, donor);
        createPinnedIndex("candidate", 2, 1, source + "," + replica);
        createPinnedIndex("fixed", 4, 0, target);
        ensureGreen();

        // The two candidate copies on source may move to target, but there is initially no benefit.
        allowNodes("candidate", source + "," + target + "," + replica);
        ensureGreen();
        assertEquals(2, node(getClusterState(), source).shardsWithState("candidate", STARTED).size());

        CountDownLatch recoveryStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<MockTransportService> transports = nodes.stream()
            .map(name -> (MockTransportService) internalCluster().getInstance(TransportService.class, name))
            .toList();
        try {
            for (MockTransportService transport : transports) {
                transport.addRequestHandlingBehavior(
                    PeerRecoverySourceService.Actions.START_RECOVERY,
                    (handler, request, channel, task) -> {
                        if (transport == transports.get(0)) {
                            recoveryStarted.countDown();
                        }
                        assertTrue("recovery was never released", release.await(60, TimeUnit.SECONDS));
                        handler.messageReceived(request, channel, task);
                    }
                );
            }
            // Only the first inbound relocation can start. Further moves to source exist only in the model.
            assertAcked(
                client().admin()
                    .indices()
                    .prepareUpdateSettings("first", "second")
                    .setSettings(Settings.builder().put(INCLUDE, donor + "," + source))
            );
            assertTrue("first recovery never started", recoveryStarted.await(30, TimeUnit.SECONDS));
            ClusterState blocked = getClusterState();
            RoutingNode receiving = node(blocked, source);
            assertEquals(1, receiving.numberOfShardsWithState(INITIALIZING));
            assertEquals(0, receiving.shardsWithState("candidate", RELOCATING).size());
            assertEquals(0, node(blocked, target).shardsWithState("candidate", INITIALIZING).size());
            assertEquals(3, receiving.numberOfOwningShards());
        } finally {
            release.countDown();
            transports.forEach(MockTransportService::clearAllRules);
        }

        // Recovery completions must drive the remaining balancing without a manual reroute.
        ensureGreen();
        assertBusy(() -> assertBalanced(getClusterState(), nodes), 30, TimeUnit.SECONDS);
        ClusterState settled = getClusterState();
        client().admin().cluster().prepareReroute().get();
        ClusterState rerouted = getClusterState();
        assertBalanced(rerouted, nodes);
        // The reroute API can publish a new routing-table version even when every shard stays put.
        assertEquals(Set.copyOf(settled.routingTable().allShards()), Set.copyOf(rerouted.routingTable().allShards()));
    }

    private void assertBalanced(ClusterState state, List<String> nodes) {
        String donorName = nodes.get(0);
        String sourceName = nodes.get(1);
        String targetName = nodes.get(2);
        String replicaName = nodes.get(3);
        assertEquals(0, state.getRoutingNodes().unassigned().size());
        assertEquals(0, state.getRoutingNodes().shardsWithState(INITIALIZING, RELOCATING).size());
        assertEquals(16, state.getRoutingNodes().shardsWithState(STARTED).size());
        for (String index : List.of("first", "second")) {
            assertEquals(2, node(state, donorName).shardsWithState(index, STARTED).size());
            assertEquals(2, node(state, sourceName).shardsWithState(index, STARTED).size());
        }
        assertEquals(1, node(state, sourceName).shardsWithState("candidate", STARTED).size());
        assertEquals(1, node(state, targetName).shardsWithState("candidate", STARTED).size());
        assertEquals(2, node(state, replicaName).shardsWithState("candidate", STARTED).size());
    }

    private RoutingNode node(ClusterState state, String name) {
        return state.getRoutingNodes().node(state.nodes().resolveNode(name).getId());
    }

    private void createPinnedIndex(String index, int primaries, int replicas, String allowed) {
        createIndex(
            index,
            Settings.builder()
                .put("index.number_of_shards", primaries)
                .put("index.number_of_replicas", replicas)
                .put(INCLUDE, allowed)
                .build()
        );
    }

    private void allowNodes(String index, String allowed) {
        assertAcked(client().admin().indices().prepareUpdateSettings(index).setSettings(Settings.builder().put(INCLUDE, allowed)));
    }
}
