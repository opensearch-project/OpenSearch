/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.index.Index;
import org.opensearch.index.IndexService;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.ReplicationStats;
import org.opensearch.index.SegmentReplicationShardStats;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.indices.IndicesService;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.replication.SegmentReplicationSourceService;
import org.opensearch.indices.replication.SegmentReplicationState;
import org.opensearch.indices.replication.SegmentReplicationTarget;
import org.opensearch.indices.replication.SegmentReplicationTargetService;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.disruption.SlowClusterStateProcessing;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * This class runs tests with remote store + segRep while blocking file downloads
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class SegmentReplicationUsingRemoteStoreDisruptionIT extends AbstractRemoteStoreMockRepositoryIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @Override
    public Settings indexSettings() {
        return remoteStoreIndexSettings(1);
    }

    public void testCancelReplicationWhileSyncingSegments() throws Exception {
        Path location = randomRepoPath().toAbsolutePath();
        setup(location, 0d, "metadata", Long.MAX_VALUE, 1);

        final Set<String> dataNodeNames = internalCluster().getDataNodeNames();
        final String replicaNode = getNode(dataNodeNames, false);
        final String primaryNode = getNode(dataNodeNames, true);

        SegmentReplicationTargetService targetService = internalCluster().getInstance(SegmentReplicationTargetService.class, replicaNode);
        ensureGreen(INDEX_NAME);
        blockNodeOnAnySegmentFile(REPOSITORY_NAME, replicaNode);
        final IndexShard indexShard = getIndexShard(replicaNode, INDEX_NAME);
        indexSingleDoc();
        refresh(INDEX_NAME);
        waitForBlock(replicaNode, REPOSITORY_NAME, TimeValue.timeValueSeconds(10));
        SegmentReplicationTarget segmentReplicationTarget = targetService.get(indexShard.shardId());
        assertNotNull(segmentReplicationTarget);
        assertEquals(SegmentReplicationState.Stage.GET_FILES, segmentReplicationTarget.state().getStage());
        assertTrue(segmentReplicationTarget.refCount() > 0);
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(INDEX_NAME)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0))
        );
        assertNull(targetService.getOngoingEventSegmentReplicationState(indexShard.shardId()));
        assertEquals("Target should be closed", 0, segmentReplicationTarget.refCount());
        unblockNode(REPOSITORY_NAME, replicaNode);
        cleanupRepo();
    }

    public void testCancelReplicationWhileFetchingMetadata() throws Exception {
        Path location = randomRepoPath().toAbsolutePath();
        setup(location, 0d, "metadata", Long.MAX_VALUE, 1);

        final Set<String> dataNodeNames = internalCluster().getDataNodeNames();
        final String replicaNode = getNode(dataNodeNames, false);

        SegmentReplicationTargetService targetService = internalCluster().getInstance(SegmentReplicationTargetService.class, replicaNode);
        ensureGreen(INDEX_NAME);
        blockNodeOnAnyFiles(REPOSITORY_NAME, replicaNode);
        final IndexShard indexShard = getIndexShard(replicaNode, INDEX_NAME);
        indexSingleDoc();
        refresh(INDEX_NAME);
        waitForBlock(replicaNode, REPOSITORY_NAME, TimeValue.timeValueSeconds(10));
        SegmentReplicationTarget segmentReplicationTarget = targetService.get(indexShard.shardId());
        assertNotNull(segmentReplicationTarget);
        assertEquals(SegmentReplicationState.Stage.GET_CHECKPOINT_INFO, segmentReplicationTarget.state().getStage());
        assertTrue(segmentReplicationTarget.refCount() > 0);
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(INDEX_NAME)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0))
        );
        assertNull(targetService.get(indexShard.shardId()));
        assertEquals("Target should be closed", 0, segmentReplicationTarget.refCount());
        unblockNode(REPOSITORY_NAME, replicaNode);
        cleanupRepo();
    }

    public void testUpdateVisibleCheckpointWithLaggingClusterStateUpdates_primaryRelocation() throws Exception {
        Path location = randomRepoPath().toAbsolutePath();
        Settings nodeSettings = Settings.builder().put(buildRemoteStoreNodeAttributes(location, 0d, "metadata", Long.MAX_VALUE)).build();
        internalCluster().startClusterManagerOnlyNode(nodeSettings);
        internalCluster().startDataOnlyNodes(2, nodeSettings);
        final Settings indexSettings = Settings.builder().put(indexSettings()).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1).build();
        createIndex(INDEX_NAME, indexSettings);
        ensureGreen(INDEX_NAME);
        final Set<String> dataNodeNames = internalCluster().getDataNodeNames();
        final String replicaNode = getNode(dataNodeNames, false);
        final String oldPrimary = getNode(dataNodeNames, true);

        // index a doc.
        client().prepareIndex(INDEX_NAME).setId("1").setSource("foo", randomInt()).get();
        refresh(INDEX_NAME);

        logger.info("--> start another node");
        final String newPrimary = internalCluster().startDataOnlyNode(nodeSettings);
        ClusterHealthResponse clusterHealthResponse = client().admin()
            .cluster()
            .prepareHealth()
            .setWaitForEvents(Priority.LANGUID)
            .setWaitForNodes("4")
            .get();
        assertEquals(clusterHealthResponse.isTimedOut(), false);

        SlowClusterStateProcessing disruption = new SlowClusterStateProcessing(replicaNode, random(), 0, 0, 1000, 2000);
        internalCluster().setDisruptionScheme(disruption);
        disruption.startDisrupting();

        // relocate the primary
        logger.info("--> relocate the shard");
        client().admin()
            .cluster()
            .prepareReroute()
            .add(new MoveAllocationCommand(INDEX_NAME, 0, oldPrimary, newPrimary))
            .execute()
            .actionGet();
        clusterHealthResponse = client().admin()
            .cluster()
            .prepareHealth()
            .setWaitForEvents(Priority.LANGUID)
            .setWaitForNoRelocatingShards(true)
            .setTimeout(new TimeValue(5, TimeUnit.MINUTES))
            .execute()
            .actionGet();
        assertEquals(clusterHealthResponse.isTimedOut(), false);

        IndexShard newPrimary_shard = getIndexShard(newPrimary, INDEX_NAME);
        IndexShard replica = getIndexShard(replicaNode, INDEX_NAME);
        assertBusy(() -> {
            assertEquals(
                newPrimary_shard.getLatestReplicationCheckpoint().getSegmentInfosVersion(),
                replica.getLatestReplicationCheckpoint().getSegmentInfosVersion()
            );
        });

        assertBusy(() -> {
            ClusterStatsResponse clusterStatsResponse = client().admin().cluster().prepareClusterStats().get();
            ReplicationStats replicationStats = clusterStatsResponse.getIndicesStats().getSegments().getReplicationStats();
            assertEquals(0L, replicationStats.maxBytesBehind);
            assertEquals(0L, replicationStats.maxReplicationLag);
            assertEquals(0L, replicationStats.totalBytesBehind);
        });
        disruption.stopDisrupting();
        disableRepoConsistencyCheck("Remote Store Creates System Repository");
        cleanupRepo();
    }

    public void testUpdateVisibleCheckpointRecoversAfterCircuitBreakerRejection() throws Exception {
        disableRepoConsistencyCheck("Remote Store Creates System Repository");
        Path location = randomRepoPath().toAbsolutePath();
        Settings nodeSettings = Settings.builder()
            .put(buildRemoteStoreNodeAttributes(location, 0d, "metadata", Long.MAX_VALUE))
            .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(1))
            .build();
        internalCluster().startClusterManagerOnlyNode(nodeSettings);
        internalCluster().startDataOnlyNodes(2, nodeSettings);
        final Settings idxSettings = Settings.builder()
            .put(indexSettings())
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
            .build();
        createIndex(INDEX_NAME, idxSettings);
        ensureGreen(INDEX_NAME);

        final Set<String> dataNodeNames = internalCluster().getDataNodeNames();
        final String primaryNode = getNode(dataNodeNames, true);
        final String replicaNode = getNode(dataNodeNames, false);
        final IndexShard primaryShard = getIndexShard(primaryNode, INDEX_NAME);
        final IndexShard replicaShard = getIndexShard(replicaNode, INDEX_NAME);
        final SegmentReplicationTargetService targetService = internalCluster().getInstance(
            SegmentReplicationTargetService.class,
            replicaNode
        );

        final MockTransportService primaryTransportService = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            primaryNode
        );
        final AtomicBoolean rejectReports = new AtomicBoolean(true);
        final AtomicInteger rejectedCount = new AtomicInteger(0);
        final AtomicInteger acceptedCount = new AtomicInteger(0);
        final AtomicLong firstRejectionNanos = new AtomicLong(-1L);

        primaryTransportService.addRequestHandlingBehavior(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            (handler, request, channel, task) -> {
                if (rejectReports.get()) {
                    firstRejectionNanos.compareAndSet(-1L, System.nanoTime());
                    rejectedCount.incrementAndGet();
                    throw new CircuitBreakingException("[parent] Data too large", 100, 50, CircuitBreaker.Durability.TRANSIENT);
                }
                acceptedCount.incrementAndGet();
                handler.messageReceived(request, channel, task);
            }
        );

        try {
            client().prepareIndex(INDEX_NAME).setId("1").setSource("foo", "bar").get();
            refresh(INDEX_NAME);

            // Wait until the replica downloads the new segments and initial report retries have been exhausted (> 1s).
            assertBusy(() -> {
                assertEquals(
                    primaryShard.getLatestReplicationCheckpoint().getSegmentInfosVersion(),
                    replicaShard.getLatestReplicationCheckpoint().getSegmentInfosVersion()
                );
                assertTrue(rejectedCount.get() >= 2);
                assertTrue(firstRejectionNanos.get() > 0);
                assertTrue(System.nanoTime() - firstRejectionNanos.get() > TimeUnit.SECONDS.toNanos(2));
            }, 30, TimeUnit.SECONDS);

            // Primary still reports checkpoint and byte lag while circuit breaker rejects checkpoint reports.
            Set<SegmentReplicationShardStats> laggingReplicaStats = primaryShard.getReplicationStatsForTrackedReplicas();
            assertEquals(1, laggingReplicaStats.size());
            SegmentReplicationShardStats laggingStat = laggingReplicaStats.iterator().next();
            assertTrue("Expected primary to report checkpoints behind > 0", laggingStat.getCheckpointsBehindCount() > 0L);
            assertTrue("Expected primary to report bytes behind > 0", laggingStat.getBytesBehindCount() > 0L);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());

            // Clear circuit breaker pressure without issuing another write, refresh, or checkpoint publish.
            rejectReports.set(false);

            assertBusy(() -> {
                assertTrue(acceptedCount.get() >= 1);
                Set<SegmentReplicationShardStats> recoveredReplicaStats = primaryShard.getReplicationStatsForTrackedReplicas();
                assertEquals(1, recoveredReplicaStats.size());
                SegmentReplicationShardStats recoveredStat = recoveredReplicaStats.iterator().next();
                assertEquals(0L, recoveredStat.getCheckpointsBehindCount());
                assertEquals(0L, recoveredStat.getBytesBehindCount());
                assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());
            }, 30, TimeUnit.SECONDS);
        } finally {
            primaryTransportService.clearAllRules();
            disableRepoConsistencyCheck("Remote Store Creates System Repository");
            cleanupRepo();
        }
    }

    private String getNode(Set<String> dataNodeNames, boolean primary) {
        assertEquals(2, dataNodeNames.size());
        for (String name : dataNodeNames) {
            final IndexShard indexShard = getIndexShard(name, INDEX_NAME);
            if (indexShard.routingEntry().primary() == primary) {
                return name;
            }
        }
        return null;
    }

    private IndexShard getIndexShard(String node, String indexName) {
        final Index index = resolveIndex(indexName);
        IndicesService indicesService = internalCluster().getInstance(IndicesService.class, node);
        IndexService indexService = indicesService.indexService(index);
        assertNotNull(indexService);
        final Optional<Integer> shardId = indexService.shardIds().stream().findFirst();
        return shardId.map(indexService::getShard).orElse(null);
    }
}
