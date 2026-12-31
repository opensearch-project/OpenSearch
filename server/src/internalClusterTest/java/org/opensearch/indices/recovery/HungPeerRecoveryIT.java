/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.recovery;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.AllocateUnassignedDecision;
import org.opensearch.cluster.routing.allocation.AllocationDecision;
import org.opensearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.opensearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Reproduces <a href="https://github.com/opensearch-project/OpenSearch/issues/20177">#20177</a>: a peer recovery that never makes
 * progress stays in INITIALIZING forever and keeps holding a recovery slot, so other recoveries on the same nodes are throttled
 * until the node is restarted.
 * <p>
 * The source primary answers every {@code START_RECOVERY} for one index with {@link DelayRecoveryException}, as it does while it
 * cannot see the target allocation id in its routing table. The target retries that exception every
 * {@code indices.recovery.retry_delay_state_sync} with no bound, and the {@code indices.recovery.recovery_activity_timeout}
 * watchdog never fires because each retry replaces the recovery target, and with it the watchdog, and because every lookup of a
 * target counts as activity.
 * <p>
 * The test expects the hung recovery to be failed once it has made no progress for the activity timeout, and the freed slot to let
 * a second, healthy recovery proceed.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class HungPeerRecoveryIT extends OpenSearchIntegTestCase {

    protected static final String HUNG_INDEX = "hung";
    protected static final String WAITING_INDEX = "waiting";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    public void testHungRecoveryIsFailedAndReleasesRecoverySlot() throws Exception {
        // The activity timeout stays long until the test has seen the hung recovery block the other one, so that a slow run cannot
        // fail the hung recovery before then. It is lowered once that has been checked.
        final Settings nodeSettings = Settings.builder()
            .put(RecoverySettings.INDICES_RECOVERY_RETRY_DELAY_STATE_SYNC_SETTING.getKey(), "100ms")
            .put(RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING.getKey(), "1h")
            .build();
        internalCluster().startClusterManagerOnlyNode(nodeSettings);
        final String sourceNode = internalCluster().startDataOnlyNode(nodeSettings);

        // One recovery slot per node, so a single hung recovery is enough to block every other recovery to or from these nodes.
        // No rebalancing, so both primaries stay on the source node and both replicas recover in the same direction.
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(
                    Settings.builder()
                        .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), 1)
                        .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_OUTGOING_RECOVERIES_SETTING.getKey(), 1)
                        .put(
                            EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(),
                            EnableAllocationDecider.Rebalance.NONE
                        )
                )
        );

        // Both primaries live on the source node. A single failed allocation leaves the hung replica unassigned, so that it does
        // not take the slot back before the waiting replica gets it.
        final Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
            .build();
        createIndex(HUNG_INDEX, indexSettings);
        createIndex(WAITING_INDEX, indexSettings);
        ensureGreen(HUNG_INDEX, WAITING_INDEX);
        for (String index : List.of(HUNG_INDEX, WAITING_INDEX)) {
            final int numDocs = between(1, 20);
            for (int i = 0; i < numDocs; i++) {
                client().prepareIndex(index).setSource("{}", MediaTypeRegistry.JSON).get();
            }
        }
        refresh(HUNG_INDEX, WAITING_INDEX);

        // The only place a replica can go.
        internalCluster().startDataOnlyNode(nodeSettings);
        ensureStableCluster(3);

        final AtomicInteger hungStartAttempts = new AtomicInteger();
        final MockTransportService sourceTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            sourceNode
        );
        sourceTransport.addRequestHandlingBehavior(PeerRecoverySourceService.Actions.START_RECOVERY, (handler, request, channel, task) -> {
            if (((StartRecoveryRequest) request).shardId().getIndexName().equals(HUNG_INDEX)) {
                hungStartAttempts.incrementAndGet();
                throw new DelayRecoveryException("simulated: source never sees the target allocation id");
            }
            handler.messageReceived(request, channel, task);
        });

        addReplica(HUNG_INDEX);
        assertBusy(() -> {
            final ShardRouting replica = replica(clusterState(), HUNG_INDEX);
            assertThat(replica.state(), equalTo(ShardRoutingState.INITIALIZING));
            assertThat(hungStartAttempts.get(), greaterThanOrEqualTo(1));
        }, 30, TimeUnit.SECONDS);

        // While the hung recovery holds the slot, the healthy replica cannot even start.
        addReplica(WAITING_INDEX);
        assertBusy(() -> {
            final ClusterState state = clusterState();
            assertThat(
                "hung replica " + replica(state, HUNG_INDEX),
                replica(state, HUNG_INDEX).state(),
                equalTo(ShardRoutingState.INITIALIZING)
            );
            assertThat(
                "waiting replica " + replica(state, WAITING_INDEX),
                replica(state, WAITING_INDEX).state(),
                equalTo(ShardRoutingState.UNASSIGNED)
            );
            assertThat(replicaAllocationDecision(WAITING_INDEX), equalTo(AllocationDecision.THROTTLED));
        }, 30, TimeUnit.SECONDS);

        // The hung recovery has made no progress since it started. Each retry picks up the new activity timeout, so lowering the
        // timeout must now fail it and free the slot.
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(Settings.builder().put(RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING.getKey(), "2s"))
        );
        assertBusy(() -> {
            final ShardRouting replica = replica(clusterState(), HUNG_INDEX);
            assertTrue(
                "hung replica still " + replica.state() + " after " + hungStartAttempts.get() + " start attempts",
                replica.unassigned()
            );
            assertThat(replica.unassignedInfo().getReason(), equalTo(UnassignedInfo.Reason.ALLOCATION_FAILED));
            // failed by the activity timeout, and not by another recovery failure
            assertThat(replica.unassignedInfo().getDetails(), containsString("no activity after"));
        }, 60, TimeUnit.SECONDS);
        ensureGreen(WAITING_INDEX);
    }

    protected void addReplica(String index) {
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(index)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
        );
    }

    protected ClusterState clusterState() {
        return client().admin().cluster().prepareState().get().getState();
    }

    protected static ShardRouting replica(ClusterState state, String index) {
        final List<ShardRouting> replicas = state.routingTable().index(index).shard(0).replicaShards();
        assertThat(replicas.size(), equalTo(1));
        return replicas.get(0);
    }

    protected AllocationDecision replicaAllocationDecision(String index) {
        final AllocateUnassignedDecision decision = client().admin()
            .cluster()
            .prepareAllocationExplain()
            .setIndex(index)
            .setShard(0)
            .setPrimary(false)
            .get()
            .getExplanation()
            .getShardAllocationDecision()
            .getAllocateDecision();
        // the explain API reports no decision until the replica allocator has fetched shard data from the nodes
        assertTrue("no allocation decision yet for the " + index + " replica", decision.isDecisionTaken());
        return decision.getAllocationDecision();
    }
}
