/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.coordination;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ConcurrentCollections;
import org.opensearch.node.Node.DiscoverySettings;
import org.opensearch.plugins.DiscoveryPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.InternalTestCluster;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Checks that the join validators also run on joins accepted during a cluster-manager election, which bypass the
 * validation done for joins received by an elected cluster-manager.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0, autoManageMasterNodes = false)
public class JoinValidationDuringElectionIT extends OpenSearchIntegTestCase {

    private static final String REFUSE_JOIN_ATTRIBUTE = "refuse_join";

    public static class RefuseJoinPlugin extends Plugin implements DiscoveryPlugin {
        @Override
        public BiConsumer<DiscoveryNode, ClusterState> getJoinValidator() {
            return (node, state) -> {
                if (Boolean.parseBoolean(node.getAttributes().get(REFUSE_JOIN_ATTRIBUTE))) {
                    throw new IllegalStateException("join of node [" + node + "] refused by the test join validator");
                }
            };
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(RefuseJoinPlugin.class);
    }

    public void testRefusedNodesDoNotJoinDuringElection() throws Exception {
        internalCluster().setBootstrapClusterManagerNodeIndex(0);
        final List<String> acceptedNodes = internalCluster().startNodes(3);
        ensureStableCluster(3);
        final String oldClusterManager = internalCluster().getClusterManagerName(acceptedNodes.get(0));
        final List<String> survivors = acceptedNodes.stream()
            .filter(n -> n.equals(oldClusterManager) == false)
            .collect(Collectors.toList());

        // Record every node id that a survivor ever applies in its cluster nodes or voting configurations
        final Set<String> appliedNodeIds = ConcurrentCollections.newConcurrentSet();
        final Set<String> survivorsWithNewClusterManager = ConcurrentCollections.newConcurrentSet();
        for (String survivor : survivors) {
            internalCluster().getInstance(ClusterService.class, survivor).addListener(event -> {
                final ClusterState state = event.state();
                state.nodes().forEach(node -> appliedNodeIds.add(node.getId()));
                appliedNodeIds.addAll(state.getLastCommittedConfiguration().getNodeIds());
                appliedNodeIds.addAll(state.getLastAcceptedConfiguration().getNodeIds());
                final DiscoveryNode clusterManager = state.nodes().getClusterManagerNode();
                if (clusterManager != null && clusterManager.getName().equals(oldClusterManager) == false) {
                    survivorsWithNewClusterManager.add(survivor);
                }
            });
        }

        // The validator refuses these nodes, so do not wait for them to receive an initial cluster state
        final List<String> refusedNodes = internalCluster().startNodes(
            2,
            Settings.builder()
                .put("node.attr." + REFUSE_JOIN_ATTRIBUTE, true)
                .put(DiscoverySettings.INITIAL_STATE_TIMEOUT_SETTING.getKey(), "0s")
                .build()
        );
        final List<String> refusedNodeIds = refusedNodes.stream()
            .map(name -> internalCluster().getInstance(ClusterService.class, name).localNode().getId())
            .collect(Collectors.toList());

        // Stopping the cluster-manager starts an election, and refused nodes may send their joins to a candidate
        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(oldClusterManager));
        assertBusy(() -> assertThat(survivorsWithNewClusterManager, equalTo(Set.copyOf(survivors))));
        ensureStableCluster(2, survivors.get(0));
        assertNoneApplied(appliedNodeIds, refusedNodeIds);

        for (String refusedNode : refusedNodes) {
            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(refusedNode));
        }
    }

    private static void assertNoneApplied(Set<String> appliedNodeIds, List<String> refusedNodeIds) {
        for (String refusedNodeId : refusedNodeIds) {
            assertThat(appliedNodeIds, not(hasItem(refusedNodeId)));
        }
    }
}
