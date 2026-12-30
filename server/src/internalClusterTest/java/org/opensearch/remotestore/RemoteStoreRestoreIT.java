/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import org.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreResponse;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.health.ClusterHealthStatus;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.index.Index;
import org.opensearch.index.IndexService;
import org.opensearch.index.remote.RemoteSegmentTransferTracker;
import org.opensearch.index.remote.RemoteStoreStatsTrackerFactory;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadata;
import org.opensearch.indices.IndicesService;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.fs.ReloadableFsRepository;
import org.opensearch.test.InternalTestCluster;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.junit.annotations.TestIssueLogging;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.opensearch.node.remotestore.RemoteStoreNodeAttribute.REMOTE_STORE_REPOSITORY_SETTINGS_ATTRIBUTE_KEY_PREFIX;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.greaterThan;

@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class RemoteStoreRestoreIT extends BaseRemoteStoreRestoreIT {

    /**
     * Simulates all data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRemoteTranslogRestoreWithNoDataPostCommit() throws Exception {
        testRestoreFlow(1, true, true, randomIntBetween(1, 5));
    }

    /**
     * Simulates all data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRemoteTranslogRestoreWithNoDataPostRefresh() throws Exception {
        testRestoreFlow(1, false, true, randomIntBetween(1, 5));
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRemoteTranslogRestoreWithRefreshedData() throws Exception {
        testRestoreFlow(randomIntBetween(2, 5), false, false, randomIntBetween(1, 5));
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRemoteTranslogRestoreWithCommittedData() throws Exception {
        testRestoreFlow(randomIntBetween(2, 5), true, false, randomIntBetween(1, 5));
    }

    /**
     * Simulates all data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithNoDataPostCommitPrimaryReplicaDown() throws Exception {
        testRestoreFlowBothPrimaryReplicasDown(1, true, true, randomIntBetween(1, 5));
    }

    /**
     * Simulates all data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    @TestIssueLogging(value = "_root:TRACE", issueUrl = "https://github.com/opensearch-project/OpenSearch/issues/11085")
    public void testRTSRestoreWithNoDataPostRefreshPrimaryReplicaDown() throws Exception {
        testRestoreFlowBothPrimaryReplicasDown(1, false, true, randomIntBetween(1, 5));
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithRefreshedDataPrimaryReplicaDown() throws Exception {
        testRestoreFlowBothPrimaryReplicasDown(randomIntBetween(2, 5), false, false, randomIntBetween(1, 5));
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithCommittedDataPrimaryReplicaDown() throws Exception {
        testRestoreFlowBothPrimaryReplicasDown(randomIntBetween(2, 5), true, false, randomIntBetween(1, 5));
    }

    private void restoreAndVerify(int shardCount, int replicaCount, Map<String, Long> indexStats) throws Exception {
        restore(INDEX_NAME);
        ensureGreen(INDEX_NAME);
        // This is required to get updated number from already active shards which were not restored
        assertEquals(shardCount * (1 + replicaCount), getNumShards(INDEX_NAME).totalNumShards);
        assertEquals(replicaCount, getNumShards(INDEX_NAME).numReplicas);
        verifyRestoredData(indexStats, INDEX_NAME);
    }

    /**
     * Helper function to test restoring an index with no replication from remote store. Only primary node is dropped.
     * @param numberOfIterations Number of times a refresh/flush should be invoked, followed by indexing some data.
     * @param invokeFlush If true, a flush is invoked. Otherwise, a refresh is invoked.
     * @throws IOException IO Exception.
     */
    private void testRestoreFlow(int numberOfIterations, boolean invokeFlush, boolean emptyTranslog, int shardCount) throws Exception {
        prepareCluster(1, 3, INDEX_NAME, 0, shardCount);
        Map<String, Long> indexStats = indexData(numberOfIterations, invokeFlush, emptyTranslog, INDEX_NAME);
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);

        assertHitCount(client().prepareSearch(INDEX_NAME).setSize(0).get(), indexStats.get(REFRESHED_OR_FLUSHED_OPERATIONS));

        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(INDEX_NAME)));
        ensureRed(INDEX_NAME);

        restoreAndVerify(shardCount, 0, indexStats);
    }

    public void testMultipleWriters() throws Exception {
        prepareCluster(1, 2, INDEX_NAME, 1, 1);
        Map<String, Long> indexStats = indexData(randomIntBetween(2, 5), true, true, INDEX_NAME);
        assertEquals(2, getNumShards(INDEX_NAME).totalNumShards);

        // ensure replica has latest checkpoint
        flushAndRefresh(INDEX_NAME);
        flushAndRefresh(INDEX_NAME);

        Index indexObj = clusterService().state().metadata().indices().get(INDEX_NAME).getIndex();
        IndicesService indicesService = internalCluster().getInstance(IndicesService.class, primaryNodeName(INDEX_NAME));
        IndexService indexService = indicesService.indexService(indexObj);
        IndexShard indexShard = indexService.getShard(0);
        RemoteSegmentMetadata remoteSegmentMetadataBeforeFailover = indexShard.getRemoteDirectory().readLatestMetadataFile();

        // ensure all segments synced to replica
        assertBusy(
            () -> assertHitCount(
                client(primaryNodeName(INDEX_NAME)).prepareSearch(INDEX_NAME).setSize(0).get(),
                indexStats.get(TOTAL_OPERATIONS)
            ),
            30,
            TimeUnit.SECONDS
        );
        assertBusy(
            () -> assertHitCount(
                client(replicaNodeName(INDEX_NAME)).prepareSearch(INDEX_NAME).setSize(0).get(),
                indexStats.get(TOTAL_OPERATIONS)
            ),
            30,
            TimeUnit.SECONDS
        );

        String newPrimaryNodeName = replicaNodeName(INDEX_NAME);
        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(INDEX_NAME)));
        ensureYellow(INDEX_NAME);

        indicesService = internalCluster().getInstance(IndicesService.class, newPrimaryNodeName);
        indexService = indicesService.indexService(indexObj);
        indexShard = indexService.getShard(0);
        IndexShard finalIndexShard = indexShard;
        assertBusy(() -> assertTrue(finalIndexShard.isStartedPrimary() && finalIndexShard.isPrimaryMode()));
        assertEquals(
            finalIndexShard.getLatestSegmentInfosAndCheckpoint().v2().getPrimaryTerm(),
            remoteSegmentMetadataBeforeFailover.getPrimaryTerm() + 1
        );
    }

    /**
     * Helper function to test restoring an index having replicas from remote store when all the nodes housing the primary/replica drop.
     * @param numberOfIterations Number of times a refresh/flush should be invoked, followed by indexing some data.
     * @param invokeFlush If true, a flush is invoked. Otherwise, a refresh is invoked.
     * @throws IOException IO Exception.
     */
    private void testRestoreFlowBothPrimaryReplicasDown(int numberOfIterations, boolean invokeFlush, boolean emptyTranslog, int shardCount)
        throws Exception {
        prepareCluster(1, 2, INDEX_NAME, 1, shardCount);
        Map<String, Long> indexStats = indexData(numberOfIterations, invokeFlush, emptyTranslog, INDEX_NAME);
        assertEquals(shardCount * 2, getNumShards(INDEX_NAME).totalNumShards);

        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(replicaNodeName(INDEX_NAME)));
        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(INDEX_NAME)));
        ensureRed(INDEX_NAME);
        internalCluster().startDataOnlyNodes(2);

        restoreAndVerify(shardCount, 1, indexStats);
    }

    /**
     * Helper function to test restoring multiple indices from remote store when all the nodes housing the primary/replica drop.
     * @param numberOfIterations Number of times a refresh/flush should be invoked, followed by indexing some data.
     * @param invokeFlush If true, a flush is invoked. Otherwise, a refresh is invoked.
     * @throws IOException IO Exception.
     */
    private void testRestoreFlowMultipleIndices(int numberOfIterations, boolean invokeFlush, int shardCount) throws Exception {
        prepareCluster(1, 3, INDEX_NAMES, 1, shardCount);
        String[] indices = INDEX_NAMES.split(",");
        Map<String, Map<String, Long>> indicesStats = new HashMap<>();
        for (String index : indices) {
            Map<String, Long> indexStats = indexData(numberOfIterations, invokeFlush, index);
            indicesStats.put(index, indexStats);
            assertEquals(shardCount * 2, getNumShards(index).totalNumShards);
        }

        for (String index : indices) {
            ClusterHealthStatus indexHealth = ensureRed(index);
            if (ClusterHealthStatus.RED.equals(indexHealth)) {
                continue;
            }

            if (ClusterHealthStatus.GREEN.equals(indexHealth)) {
                internalCluster().stopRandomNode(InternalTestCluster.nameFilter(replicaNodeName(index)));
            }

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(index)));
        }

        ensureRed(indices);
        internalCluster().startDataOnlyNodes(3);

        boolean restoreAllShards = randomBoolean();
        if (restoreAllShards) {
            assertAcked(client().admin().indices().prepareClose(indices));
        }
        client().admin()
            .cluster()
            .restoreRemoteStore(
                new RestoreRemoteStoreRequest().indices(INDEX_NAMES_WILDCARD.split(",")).restoreAllShards(restoreAllShards),
                PlainActionFuture.newFuture()
            );
        ensureGreen(indices);
        for (String index : indices) {
            assertEquals(shardCount * 2, getNumShards(index).totalNumShards);
            verifyRestoredData(indicesStats.get(index), index);
        }
    }

    public void testRestoreFlowAllShardsNoRedIndex() throws InterruptedException {
        int shardCount = randomIntBetween(1, 5);
        prepareCluster(1, 3, INDEX_NAME, 0, shardCount);
        indexData(randomIntBetween(2, 5), true, INDEX_NAME);
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);

        PlainActionFuture<RestoreRemoteStoreResponse> future = PlainActionFuture.newFuture();
        client().admin().cluster().restoreRemoteStore(new RestoreRemoteStoreRequest().indices(INDEX_NAME).restoreAllShards(true), future);
        try {
            future.get();
        } catch (ExecutionException e) {
            // If the request goes to co-ordinator, e.getCause() can be RemoteTransportException
            assertTrue(e.getCause() instanceof IllegalStateException || e.getCause().getCause() instanceof IllegalStateException);
        }
    }

    public void testRestoreFlowNoRedIndex() throws Exception {
        int shardCount = randomIntBetween(1, 5);
        prepareCluster(1, 3, INDEX_NAME, 0, shardCount);
        Map<String, Long> indexStats = indexData(randomIntBetween(2, 5), true, INDEX_NAME);
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);

        client().admin()
            .cluster()
            .restoreRemoteStore(new RestoreRemoteStoreRequest().indices(INDEX_NAME).restoreAllShards(false), PlainActionFuture.newFuture());

        ensureGreen(INDEX_NAME);
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);
        verifyRestoredData(indexStats, INDEX_NAME);
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store
     * for multiple indices matching a wildcard name pattern.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithCommittedDataMultipleIndicesPatterns() throws Exception {
        testRestoreFlowMultipleIndices(2, true, randomIntBetween(1, 5));
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store,
     * with all remote-enabled red indices considered for the restore by default.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithCommittedDataDefaultAllIndices() throws Exception {
        int shardCount = randomIntBetween(1, 5);
        int replicaCount = 1;
        prepareCluster(1, 3, INDEX_NAMES, replicaCount, shardCount);
        String[] indices = INDEX_NAMES.split(",");
        Map<String, Map<String, Long>> indicesStats = new HashMap<>();
        for (String index : indices) {
            Map<String, Long> indexStats = indexData(2, true, index);
            indicesStats.put(index, indexStats);
            assertEquals(shardCount * (replicaCount + 1), getNumShards(index).totalNumShards);
        }

        for (String index : indices) {
            if (ClusterHealthStatus.RED.equals(ensureRed(index))) {
                continue;
            }

            if (ClusterHealthStatus.GREEN.equals(ensureRed(index))) {
                internalCluster().stopRandomNode(InternalTestCluster.nameFilter(replicaNodeName(index)));
            }

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(index)));
        }

        ensureRed(indices);
        internalCluster().startDataOnlyNodes(3);

        restore(indices);
        ensureGreen(indices);

        for (String index : indices) {
            assertEquals(shardCount * (replicaCount + 1), getNumShards(index).totalNumShards);
            verifyRestoredData(indicesStats.get(index), index);
        }
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store,
     * with only some of the remote-enabled red indices requested for the restore.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithCommittedDataNotAllRedRemoteIndices() throws Exception {
        int shardCount = randomIntBetween(1, 5);
        prepareCluster(1, 3, INDEX_NAMES, 0, shardCount);
        String[] indices = INDEX_NAMES.split(",");
        Map<String, Map<String, Long>> indicesStats = new HashMap<>();
        for (String index : indices) {
            Map<String, Long> indexStats = indexData(2, true, index);
            indicesStats.put(index, indexStats);
            assertEquals(shardCount, getNumShards(index).totalNumShards);
        }

        for (String index : indices) {
            if (ClusterHealthStatus.RED.equals(ensureRed(index))) {
                continue;
            }

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(index)));
        }

        ensureRed(indices);
        internalCluster().startDataOnlyNodes(3);

        boolean restoreAllShards = randomBoolean();
        if (restoreAllShards) {
            assertAcked(client().admin().indices().prepareClose(indices[0], indices[1]));
        }
        client().admin()
            .cluster()
            .restoreRemoteStore(
                new RestoreRemoteStoreRequest().indices(indices[0], indices[1]).restoreAllShards(restoreAllShards),
                PlainActionFuture.newFuture()
            );
        ensureGreen(indices[0], indices[1]);
        assertEquals(shardCount, getNumShards(indices[0]).totalNumShards);
        verifyRestoredData(indicesStats.get(indices[0]), indices[0]);
        assertEquals(shardCount, getNumShards(indices[1]).totalNumShards);
        verifyRestoredData(indicesStats.get(indices[1]), indices[1]);
        ensureRed(indices[2], indices[3]);
    }

    /**
     * Simulates refreshed data restored using Remote Segment Store
     * and unrefreshed data restored using Remote Translog Store,
     * with all remote-enabled red indices being considered for the restore
     * except those matching the specified exclusion pattern.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreWithCommittedDataExcludeIndicesPatterns() throws Exception {
        int shardCount = randomIntBetween(1, 5);
        int replicaCount = 1;
        prepareCluster(1, 3, INDEX_NAMES, replicaCount, shardCount);
        String[] indices = INDEX_NAMES.split(",");
        Map<String, Map<String, Long>> indicesStats = new HashMap<>();
        for (String index : indices) {
            Map<String, Long> indexStats = indexData(2, true, index);
            indicesStats.put(index, indexStats);
            assertEquals(shardCount * (replicaCount + 1), getNumShards(index).totalNumShards);
        }

        for (String index : indices) {
            if (ClusterHealthStatus.RED.equals(ensureRed(index))) {
                continue;
            }

            if (ClusterHealthStatus.GREEN.equals(ensureRed(index))) {
                internalCluster().stopRandomNode(InternalTestCluster.nameFilter(replicaNodeName(index)));
            }

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(index)));
        }

        ensureRed(indices);
        internalCluster().startDataOnlyNodes(3);

        boolean restoreAllShards = randomBoolean();
        if (restoreAllShards) {
            assertAcked(client().admin().indices().prepareClose(indices[0], indices[1]));
        }
        client().admin()
            .cluster()
            .restoreRemoteStore(
                new RestoreRemoteStoreRequest().indices("*", "-remote-store-test-index-*").restoreAllShards(restoreAllShards),
                PlainActionFuture.newFuture()
            );
        ensureGreen(indices[0], indices[1]);
        assertEquals(shardCount * (replicaCount + 1), getNumShards(indices[0]).totalNumShards);
        verifyRestoredData(indicesStats.get(indices[0]), indices[0]);
        assertEquals(shardCount * (replicaCount + 1), getNumShards(indices[1]).totalNumShards);
        verifyRestoredData(indicesStats.get(indices[1]), indices[1]);
        ensureRed(indices[2], indices[3]);
    }

    /**
     * Simulates no-op restore from remote store,
     * when the index has no data.
     * @throws IOException IO Exception.
     */
    public void testRTSRestoreDataOnlyInTranslog() throws Exception {
        testRestoreFlow(0, true, false, randomIntBetween(1, 5));
    }

    public void testRateLimitedRemoteDownloads() throws Exception {
        clusterSettingsSuppliedByTest = true;
        int shardCount = randomIntBetween(1, 3);
        Path segmentRepoPath = randomRepoPath();
        Path tlogRepoPath = randomRepoPath();
        prepareCluster(
            1,
            3,
            INDEX_NAME,
            0,
            shardCount,
            buildRemoteStoreNodeAttributes(REPOSITORY_NAME, segmentRepoPath, REPOSITORY_2_NAME, tlogRepoPath, true)
        );

        // validate inplace repository metadata update
        ClusterService clusterService = internalCluster().getInstance(ClusterService.class);
        DiscoveryNode node = clusterService.localNode();
        String settingsAttributeKeyPrefix = String.format(
            Locale.getDefault(),
            REMOTE_STORE_REPOSITORY_SETTINGS_ATTRIBUTE_KEY_PREFIX,
            REPOSITORY_NAME
        );
        Map<String, String> settingsMap = node.getAttributes()
            .keySet()
            .stream()
            .filter(key -> key.startsWith(settingsAttributeKeyPrefix))
            .collect(Collectors.toMap(key -> key.replace(settingsAttributeKeyPrefix, ""), key -> node.getAttributes().get(key)));
        Settings.Builder settings = Settings.builder();
        settingsMap.entrySet().forEach(entry -> settings.put(entry.getKey(), entry.getValue()));
        settings.put("location", segmentRepoPath).put("max_remote_download_bytes_per_sec", 4, ByteSizeUnit.KB);
        createRepository(REPOSITORY_NAME, ReloadableFsRepository.TYPE, settings);

        for (RepositoriesService repositoriesService : internalCluster().getDataNodeInstances(RepositoriesService.class)) {
            Repository segmentRepo = repositoriesService.repository(REPOSITORY_NAME);
            assertEquals("4096b", segmentRepo.getMetadata().settings().get("max_remote_download_bytes_per_sec"));
        }

        Map<String, Long> indexStats = indexData(5, false, INDEX_NAME);
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);
        internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNodeName(INDEX_NAME)));
        ensureRed(INDEX_NAME);
        restore(INDEX_NAME);
        assertBusy(() -> {
            long downloadPauseTime = 0L;
            for (RepositoriesService repositoriesService : internalCluster().getDataNodeInstances(RepositoriesService.class)) {
                downloadPauseTime += repositoriesService.repository(REPOSITORY_NAME).getRemoteDownloadThrottleTimeInNanos();
            }
            assertThat(downloadPauseTime, greaterThan(TimeValue.timeValueSeconds(randomIntBetween(3, 5)).nanos()));
        }, 30, TimeUnit.SECONDS);
        // Waiting for extended period for green state so that rate limit does not cause flakiness
        ensureGreen(TimeValue.timeValueSeconds(120), INDEX_NAME);
        // This is required to get updated number from already active shards which were not restored
        assertEquals(shardCount, getNumShards(INDEX_NAME).totalNumShards);
        assertEquals(0, getNumShards(INDEX_NAME).numReplicas);
        verifyRestoredData(indexStats, INDEX_NAME);

        // revert repo metadata to pass asserts on repo metadata vs. node attrs during teardown
        // https://github.com/opensearch-project/OpenSearch/pull/9569#discussion_r1345668700
        settings.remove("max_remote_download_bytes_per_sec");
        createRepository(REPOSITORY_NAME, ReloadableFsRepository.TYPE, settings);
        for (RepositoriesService repositoriesService : internalCluster().getDataNodeInstances(RepositoriesService.class)) {
            Repository segmentRepo = repositoriesService.repository(REPOSITORY_NAME);
            assertNull(segmentRepo.getMetadata().settings().get("max_remote_download_bytes_per_sec"));
        }
    }

    /**
     * End-to-end regression test for overlapping refresh during a retried remote segment upload.
     * Fails one segment upload so a retry is scheduled, slows down the retry while indexing and refreshing
     * additional acknowledged documents, then loses the primary before the newer refresh uploads its segments
     * and restores from remote store to verify no acknowledged documents are lost.
     */
    public void testRestoreAfterOverlappingRefreshDuringRetriedSegmentUpload() throws Exception {
        clusterSettingsSuppliedByTest = true;
        Path segmentRepoPath = randomRepoPath();
        Path tlogRepoPath = randomRepoPath();
        prepareCluster(
            1,
            2,
            INDEX_NAME,
            0,
            1,
            buildRemoteStoreNodeAttributes(REPOSITORY_NAME, segmentRepoPath, REPOSITORY_2_NAME, tlogRepoPath, false)
        );

        String primaryNode = primaryNodeName(INDEX_NAME);
        IndexShard primaryShard = getIndexShard(primaryNode, INDEX_NAME);
        RemoteSegmentTransferTracker tracker = internalCluster().getInstance(RemoteStoreStatsTrackerFactory.class, primaryNode)
            .getRemoteSegmentTransferTracker(primaryShard.shardId());

        int initialDocs = 5;
        for (int i = 0; i < initialDocs; i++) {
            indexSingleDoc(INDEX_NAME);
        }
        refresh(INDEX_NAME);
        assertBusy(() -> assertTrue(primaryShard.isRemoteSegmentStoreInSync()), 30, TimeUnit.SECONDS);

        // Fail segment uploads (segment repository only) so the next refresh schedules an async retry.
        updateSegmentRepository(segmentRepoPath, 100, 0);
        long failedBefore = tracker.getTotalUploadsFailed();

        int retriedBatchDocs = 5;
        for (int i = 0; i < retriedBatchDocs; i++) {
            indexSingleDoc(INDEX_NAME);
        }
        refresh(INDEX_NAME);
        assertBusy(() -> {
            assertTrue(tracker.getTotalUploadsFailed() > failedBefore);
            assertFalse(primaryShard.isRemoteSegmentStoreInSync());
        }, 30, TimeUnit.SECONDS);

        // Allow the scheduled retry to proceed, but slow segment repository writes down so it stays in flight.
        long succeededBeforeRetry = tracker.getTotalUploadsSucceeded();
        updateSegmentRepository(segmentRepoPath, 0, 3);

        // Wait until the retry has acquired its catalog snapshot and is actively uploading segment bytes.
        assertBusy(() -> {
            assertTrue(tracker.getInflightUploads() > 0);
            assertTrue(tracker.getInflightUploadBytes() > 0);
        }, 30, TimeUnit.SECONDS);

        // Index additional acknowledged documents (persisted to remote translog, which is not failed/slowed)
        // and trigger an overlapping refresh while the retry upload is still in flight.
        int overlappingBatchDocs = 5;
        for (int i = 0; i < overlappingBatchDocs; i++) {
            indexSingleDoc(INDEX_NAME);
        }
        long localRefreshSeqNoBeforeOverlap = tracker.getLocalRefreshSeqNo();

        ActionFuture<RefreshResponse> overlappingRefresh = client(internalCluster().getClusterManagerName()).admin()
            .indices()
            .prepareRefresh(INDEX_NAME)
            .execute();
        try {
            // Confirm the overlapping refresh ran beforeRefresh() (advancing currentOngoingRefreshCheckpoint)
            // and entered afterRefresh() (incrementing localRefreshSeqNo before blocking on the listener lock)
            // while the retried upload for the older batch is still running.
            assertBusy(() -> assertTrue(tracker.getLocalRefreshSeqNo() > localRefreshSeqNoBeforeOverlap), 30, TimeUnit.SECONDS);

            // Wait for the retried upload (which contains only the older segments) to upload its metadata.
            assertBusy(() -> assertTrue(tracker.getTotalUploadsSucceeded() > succeededBeforeRetry), 60, TimeUnit.SECONDS);

            // Fail further segment uploads immediately so the overlapping refresh cannot overwrite the
            // retry's remote metadata while the primary shuts down.
            updateSegmentRepository(segmentRepoPath, 100, 0);
            assertEquals(succeededBeforeRetry + 1, tracker.getTotalUploadsSucceeded());

            internalCluster().stopRandomNode(InternalTestCluster.nameFilter(primaryNode));
            ensureRed(INDEX_NAME);
        } finally {
            try {
                overlappingRefresh.get(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // Expected if the primary node is stopped before the overlapping refresh completes.
            }
        }

        // Re-enable segment repository and restore from remote store; all acknowledged documents must survive.
        updateSegmentRepository(segmentRepoPath, 0, 0);
        restore(INDEX_NAME);
        ensureGreen(INDEX_NAME);
        refresh(INDEX_NAME);

        int totalDocs = initialDocs + retriedBatchDocs + overlappingBatchDocs;
        assertBusy(
            () -> assertHitCount(client().prepareSearch(INDEX_NAME).setSize(0).setTrackTotalHits(true).get(), totalDocs),
            30,
            TimeUnit.SECONDS
        );
    }

    private void updateSegmentRepository(Path segmentRepoPath, int failRate, int slowdownSeconds) {
        ClusterService clusterService = internalCluster().getInstance(ClusterService.class);
        DiscoveryNode node = clusterService.localNode();
        String settingsAttributeKeyPrefix = String.format(
            Locale.getDefault(),
            REMOTE_STORE_REPOSITORY_SETTINGS_ATTRIBUTE_KEY_PREFIX,
            REPOSITORY_NAME
        );
        Settings.Builder settings = Settings.builder();
        node.getAttributes()
            .keySet()
            .stream()
            .filter(key -> key.startsWith(settingsAttributeKeyPrefix))
            .forEach(key -> settings.put(key.replace(settingsAttributeKeyPrefix, ""), node.getAttributes().get(key)));
        settings.put("location", segmentRepoPath);
        if (failRate > 0) {
            settings.put(ReloadableFsRepository.REPOSITORIES_FAILRATE_SETTING.getKey(), failRate);
        }
        if (slowdownSeconds > 0) {
            settings.put(ReloadableFsRepository.REPOSITORIES_SLOWDOWN_SETTING.getKey(), slowdownSeconds);
        }
        createRepository(REPOSITORY_NAME, ReloadableFsRepository.TYPE, settings);
    }

    // TODO: Restore flow - index aliases
}
