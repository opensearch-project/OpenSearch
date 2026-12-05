/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.snapshots;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.opensearch.action.admin.cluster.node.stats.NodesStatsRequest;
import org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.remote.RemoteStoreEnums;
import org.opensearch.index.store.remote.file.CleanerDaemonThreadLeakFilter;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.node.Node;
import org.opensearch.node.remotestore.RemoteStorePinnedTimestampService;
import org.opensearch.remotestore.RemoteStoreBaseIntegTestCase;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.repositories.fs.FsRepository;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.threadpool.ThreadPoolStats;
import org.opensearch.transport.client.Client;
import org.junit.After;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.opensearch.cluster.routing.UnassignedInfo.INDEX_DELAYED_NODE_LEFT_TIMEOUT_SETTING;
import static org.opensearch.common.util.FeatureFlags.WRITABLE_WARM_INDEX_SETTING;
import static org.opensearch.index.IndexSettings.INDEX_REMOTE_TRANSLOG_KEEP_EXTRA_GEN_SETTING;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.awaitility.Awaitility.await;

@ThreadLeakFilters(filters = CleanerDaemonThreadLeakFilter.class)
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class DeleteSnapshotV2IT extends AbstractSnapshotIntegTestCase {

    public DeleteSnapshotV2IT(Settings nodeSettings) {
        super(nodeSettings);
    }

    @ParametersFactory
    public static Collection<Object[]> parameters() {
        return Arrays.asList(
            new Object[] { Settings.builder().put(WRITABLE_WARM_INDEX_SETTING.getKey(), false).build() },
            new Object[] { Settings.builder().put(WRITABLE_WARM_INDEX_SETTING.getKey(), true).build() }
        );
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        ByteSizeValue cacheSize = new ByteSizeValue(16, ByteSizeUnit.GB);
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(Node.NODE_SEARCH_CACHE_SIZE_SETTING.getKey(), cacheSize.toString())
            .build();
    }

    @After
    public void teardown() {
        if (WRITABLE_WARM_INDEX_SETTING.get(settings)) {
            assertAcked(client().admin().indices().prepareDelete("_all").get());
            var nodes = internalCluster().getDataNodeInstances(Node.class);
            for (var node : nodes) {
                var fileCache = node.fileCache();
                fileCache.clear();
            }
        }
    }

    private static final String REMOTE_REPO_NAME = "remote-store-repo-name";

    private void keepPinnedTimestampSchedulerUpdated() {
        long currentTime = System.currentTimeMillis();
        await().atMost(Duration.ofSeconds(10))
            .pollDelay(Duration.ofSeconds(1))
            .until(() -> RemoteStorePinnedTimestampService.getPinnedTimestamps().v1() > currentTime);
    }

    public void testDeleteShallowCopyV2() throws Exception {
        disableRepoConsistencyCheck("Remote store repository is being used in the test");

        final Path remoteStoreRepoPath = randomRepoPath();
        internalCluster().startClusterManagerOnlyNode(snapshotV2Settings(remoteStoreRepoPath));

        internalCluster().startDataAndWarmNodes(1, snapshotV2Settings(remoteStoreRepoPath));
        internalCluster().startDataAndWarmNodes(1, snapshotV2Settings(remoteStoreRepoPath));

        String indexName1 = "testindex1";
        String indexName2 = "testindex2";
        String indexName3 = "testindex3";
        String snapshotRepoName = "test-create-snapshot-repo";
        String snapshotName1 = "test-create-snapshot1";
        String snapshotName2 = "test-create-snapshot2";
        Path absolutePath1 = randomRepoPath().toAbsolutePath();
        logger.info("Snapshot Path [{}]", absolutePath1);

        Client client = client();

        assertAcked(
            client.admin()
                .cluster()
                .preparePutRepository(snapshotRepoName)
                .setType(FsRepository.TYPE)
                .setSettings(
                    Settings.builder()
                        .put(FsRepository.LOCATION_SETTING.getKey(), absolutePath1)
                        .put(FsRepository.COMPRESS_SETTING.getKey(), randomBoolean())
                        .put(FsRepository.CHUNK_SIZE_SETTING.getKey(), randomIntBetween(100, 1000), ByteSizeUnit.BYTES)
                        .put(BlobStoreRepository.REMOTE_STORE_INDEX_SHALLOW_COPY.getKey(), true)
                        .put(BlobStoreRepository.SHALLOW_SNAPSHOT_V2.getKey(), true)
                )
        );

        createIndex(indexName1, getRemoteStoreBackedIndexSettings());
        createIndex(indexName2, getRemoteStoreBackedIndexSettings());

        final int numDocsInIndex1 = 1;
        final int numDocsInIndex2 = 2;
        indexRandomDocs(indexName1, numDocsInIndex1);
        indexRandomDocs(indexName2, numDocsInIndex2);
        ensureGreen(indexName1, indexName2);

        CreateSnapshotResponse createSnapshotResponse = client().admin()
            .cluster()
            .prepareCreateSnapshot(snapshotRepoName, snapshotName1)
            .setWaitForCompletion(true)
            .get();
        SnapshotInfo snapshotInfo = createSnapshotResponse.getSnapshotInfo();
        assertThat(snapshotInfo.state(), equalTo(SnapshotState.SUCCESS));
        assertThat(snapshotInfo.successfulShards(), greaterThan(0));
        assertThat(snapshotInfo.successfulShards(), equalTo(snapshotInfo.totalShards()));
        assertThat(snapshotInfo.snapshotId().getName(), equalTo(snapshotName1));

        createIndex(indexName3, getRemoteStoreBackedIndexSettings());
        indexRandomDocs(indexName3, 1);
        CreateSnapshotResponse createSnapshotResponse2 = client().admin()
            .cluster()
            .prepareCreateSnapshot(snapshotRepoName, snapshotName2)
            .setWaitForCompletion(true)
            .get();
        snapshotInfo = createSnapshotResponse2.getSnapshotInfo();
        assertThat(snapshotInfo.state(), equalTo(SnapshotState.SUCCESS));
        assertThat(snapshotInfo.successfulShards(), greaterThan(0));
        assertThat(snapshotInfo.successfulShards(), equalTo(snapshotInfo.totalShards()));
        assertThat(snapshotInfo.snapshotId().getName(), equalTo(snapshotName2));

        assertAcked(client().admin().indices().prepareDelete(indexName1));

        AcknowledgedResponse deleteResponse = client().admin().cluster().prepareDeleteSnapshot(snapshotRepoName, snapshotName2).get();
        assertTrue(deleteResponse.isAcknowledged());

        // test delete non-existent snapshot
        assertThrows(
            SnapshotMissingException.class,
            () -> client().admin().cluster().prepareDeleteSnapshot(snapshotRepoName, "random-snapshot").get()
        );
    }

    public void testRemoteStoreCleanupForDeletedIndexForSnapshotV2() throws Exception {
        disableRepoConsistencyCheck("Remote store repository is being used in the test");
        final Path remoteStoreRepoPath = randomRepoPath();
        Settings settings = remoteStoreClusterSettings(REMOTE_REPO_NAME, remoteStoreRepoPath);
        settings = Settings.builder()
            .put(settings)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING.getKey(), RemoteStoreEnums.PathType.FIXED.toString())
            .build();
        String clusterManagerName = internalCluster().startClusterManagerOnlyNode(settings);
        internalCluster().startDataAndWarmNodes(1, settings);
        final Client clusterManagerClient = internalCluster().clusterManagerClient();
        ensureStableCluster(2);

        RemoteStorePinnedTimestampService remoteStorePinnedTimestampService = internalCluster().getInstance(
            RemoteStorePinnedTimestampService.class,
            clusterManagerName
        );

        final String snapshotRepoName = "snapshot-repo-name";
        final Path snapshotRepoPath = randomRepoPath();
        createRepository(snapshotRepoName, "mock", snapshotRepoSettingsForShallowV2(snapshotRepoPath));

        final String remoteStoreEnabledIndexName = "remote-index-1";
        final Settings remoteStoreEnabledIndexSettings = getRemoteStoreBackedIndexSettings();
        createIndex(remoteStoreEnabledIndexName, remoteStoreEnabledIndexSettings);
        indexRandomDocs(remoteStoreEnabledIndexName, 25);

        String indexUUID = client().admin()
            .indices()
            .prepareGetSettings(remoteStoreEnabledIndexName)
            .get()
            .getSetting(remoteStoreEnabledIndexName, IndexMetadata.SETTING_INDEX_UUID);

        logger.info("--> create two remote index shallow snapshots");
        CreateSnapshotResponse createSnapshotResponse = client().admin()
            .cluster()
            .prepareCreateSnapshot(snapshotRepoName, "snap1")
            .setWaitForCompletion(true)
            .get();
        SnapshotInfo snapshotInfo1 = createSnapshotResponse.getSnapshotInfo();

        Path indexPath = Path.of(String.valueOf(remoteStoreRepoPath), indexUUID);
        Path shardPath = Path.of(String.valueOf(indexPath), "0");

        // delete remote store index
        assertAcked(client().admin().indices().prepareDelete(remoteStoreEnabledIndexName));

        logger.info("--> delete snapshot 1");

        Path segmentsPath = Path.of(String.valueOf(shardPath), "segments");
        Path translogPath = Path.of(String.valueOf(shardPath), "translog");

        RemoteStoreSettings.setPinnedTimestampsLookbackInterval(TimeValue.ZERO);

        remoteStorePinnedTimestampService.rescheduleAsyncUpdatePinnedTimestampTask(TimeValue.timeValueSeconds(1));

        keepPinnedTimestampSchedulerUpdated();

        AcknowledgedResponse deleteSnapshotResponse = clusterManagerClient.admin()
            .cluster()
            .prepareDeleteSnapshot(snapshotRepoName, snapshotInfo1.snapshotId().getName())
            .get();
        assertAcked(deleteSnapshotResponse);

        // Delete is async. Give time for it
        assertBusy(() -> {
            try {
                assertEquals(0, RemoteStoreBaseIntegTestCase.getFileCount(segmentsPath));
            } catch (NoSuchFileException e) {
                fail();
            }
        }, 60, TimeUnit.SECONDS);

        assertBusy(() -> {
            try {
                assertEquals(0, RemoteStoreBaseIntegTestCase.getFileCount(translogPath));
            } catch (NoSuchFileException e) {
                fail();
            }
        }, 60, TimeUnit.SECONDS);
    }

    public void testRemoteStoreCleanupForDeletedIndexForSnapshotV2MultipleSnapshots() throws Exception {
        disableRepoConsistencyCheck("Remote store repository is being used in the test");
        final Path remoteStoreRepoPath = randomRepoPath();
        Settings settings = remoteStoreClusterSettings(REMOTE_REPO_NAME, remoteStoreRepoPath);
        settings = Settings.builder()
            .put(settings)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING.getKey(), RemoteStoreEnums.PathType.FIXED.toString())
            .build();
        String clusterManagerName = internalCluster().startClusterManagerOnlyNode(settings);
        internalCluster().startDataAndWarmNodes(1, settings);
        final Client clusterManagerClient = internalCluster().clusterManagerClient();
        ensureStableCluster(2);

        RemoteStorePinnedTimestampService remoteStorePinnedTimestampService = internalCluster().getInstance(
            RemoteStorePinnedTimestampService.class,
            clusterManagerName
        );
        remoteStorePinnedTimestampService.rescheduleAsyncUpdatePinnedTimestampTask(TimeValue.timeValueSeconds(1));

        final String snapshotRepoName = "snapshot-repo-name";
        final Path snapshotRepoPath = randomRepoPath();
        createRepository(snapshotRepoName, "mock", snapshotRepoSettingsForShallowV2(snapshotRepoPath));

        final String remoteStoreEnabledIndexName = "remote-index-1";
        final Settings remoteStoreEnabledIndexSettings = getRemoteStoreBackedIndexSettings();
        createIndex(remoteStoreEnabledIndexName, remoteStoreEnabledIndexSettings);
        indexRandomDocs(remoteStoreEnabledIndexName, 5);

        String indexUUID = client().admin()
            .indices()
            .prepareGetSettings(remoteStoreEnabledIndexName)
            .get()
            .getSetting(remoteStoreEnabledIndexName, IndexMetadata.SETTING_INDEX_UUID);

        Path indexPath = Path.of(String.valueOf(remoteStoreRepoPath), indexUUID);
        Path shardPath = Path.of(String.valueOf(indexPath), "0");

        Path segmentsPath = Path.of(String.valueOf(shardPath), "segments", "data");
        Path translogPath = Path.of(String.valueOf(shardPath), "translog", "data", "1");

        logger.info("--> create two remote index shallow snapshots");
        CreateSnapshotResponse createSnapshotResponse = client().admin()
            .cluster()
            .prepareCreateSnapshot(snapshotRepoName, "snap1")
            .setWaitForCompletion(true)
            .get();
        SnapshotInfo snapshotInfo1 = createSnapshotResponse.getSnapshotInfo();

        List<Path> segmentsPostSnapshot1 = Files.list(segmentsPath).collect(Collectors.toList());
        List<Path> translogPostSnapshot1 = Files.list(translogPath).collect(Collectors.toList());

        forceMerge(1);
        refresh(remoteStoreEnabledIndexName);
        indexRandomDocs(remoteStoreEnabledIndexName, 25);

        CreateSnapshotResponse createSnapshotResponse2 = client().admin()
            .cluster()
            .prepareCreateSnapshot(snapshotRepoName, "snap2")
            .setWaitForCompletion(true)
            .get();
        SnapshotInfo snapshotInfo2 = createSnapshotResponse2.getSnapshotInfo();

        List<Path> segmentsPostSnapshot2 = Files.list(segmentsPath).collect(Collectors.toList());
        List<Path> translogPostSnapshot2 = Files.list(translogPath).collect(Collectors.toList());

        assertThat(snapshotInfo2.state(), equalTo(SnapshotState.SUCCESS));
        assertThat(snapshotInfo2.successfulShards(), greaterThan(0));
        assertThat(snapshotInfo2.successfulShards(), equalTo(snapshotInfo2.totalShards()));
        assertThat(snapshotInfo2.snapshotId().getName(), equalTo("snap2"));

        assertBusy(() -> assertTrue(translogPostSnapshot2.size() > translogPostSnapshot1.size()), 60, TimeUnit.SECONDS);
        assertBusy(() -> assertTrue(segmentsPostSnapshot2.size() > segmentsPostSnapshot1.size()), 60, TimeUnit.SECONDS);

        keepPinnedTimestampSchedulerUpdated();

        // delete remote store index
        assertAcked(client().admin().indices().prepareDelete(remoteStoreEnabledIndexName));

        logger.info("--> delete snapshot 1");
        RemoteStoreSettings.setPinnedTimestampsLookbackInterval(TimeValue.ZERO);
        keepPinnedTimestampSchedulerUpdated();
        // on snapshot deletion, remote store segment files should get cleaned up for deleted index - `remote-index-1`
        AcknowledgedResponse deleteSnapshotResponse = clusterManagerClient.admin()
            .cluster()
            .prepareDeleteSnapshot(snapshotRepoName, snapshotInfo1.snapshotId().getName())
            .get();
        assertAcked(deleteSnapshotResponse);

        // Delete is async. Give time for it
        assertBusy(() -> {
            List<Path> segmentsPostDeletionOfSnapshot1 = Files.list(segmentsPath).collect(Collectors.toList());
            assertTrue(segmentsPostDeletionOfSnapshot1.size() < segmentsPostSnapshot2.size());
        }, 60, TimeUnit.SECONDS);
        // To uncomment following, we need to handle deletion of generations in translog cleanup flow
        // List<Path> translogPostDeletionOfSnapshot1 = Files.list(translogPath).collect(Collectors.toList());
        // Delete is async. Give time for it
        // assertBusy(() -> assertEquals(translogPostSnapshot2.size() - translogPostSnapshot1.size(),
        // translogPostDeletionOfSnapshot1.size()), 60, TimeUnit.SECONDS);
    }

    public void testRemoteStoreCleanupMultiplePrimaryOnSnapshotDeletion() throws Exception {
        disableRepoConsistencyCheck("Remote store repository is being used in the test");
        final Path remoteStoreRepoPath = randomRepoPath();
        Settings settings = remoteStoreClusterSettings(REMOTE_REPO_NAME, remoteStoreRepoPath);
        settings = Settings.builder()
            .put(settings)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING.getKey(), RemoteStoreEnums.PathType.FIXED.toString())
            .build();
        String clusterManagerName = internalCluster().startClusterManagerOnlyNode(settings);
        internalCluster().startDataAndWarmNodes(3, settings);
        final Client clusterManagerClient = internalCluster().clusterManagerClient();
        ensureStableCluster(4);

        RemoteStorePinnedTimestampService remoteStorePinnedTimestampService = internalCluster().getInstance(
            RemoteStorePinnedTimestampService.class,
            clusterManagerName
        );
        remoteStorePinnedTimestampService.rescheduleAsyncUpdatePinnedTimestampTask(TimeValue.timeValueSeconds(1));
        RemoteStoreSettings.setPinnedTimestampsLookbackInterval(TimeValue.ZERO);

        final String snapshotRepoName = "snapshot-repo-name";
        final Path snapshotRepoPath = randomRepoPath();
        createRepository(snapshotRepoName, "mock", snapshotRepoSettingsForShallowV2(snapshotRepoPath));

        final String remoteStoreEnabledIndexName = "remote-index-1";
        final Settings remoteStoreEnabledIndexSettings = Settings.builder()
            .put(getRemoteStoreBackedIndexSettings())
            .put(INDEX_DELAYED_NODE_LEFT_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(0))
            .put(INDEX_REMOTE_TRANSLOG_KEEP_EXTRA_GEN_SETTING.getKey(), 2)
            .build();
        createIndex(remoteStoreEnabledIndexName, remoteStoreEnabledIndexSettings);
        ensureGreen(remoteStoreEnabledIndexName);

        // Create 2 snapshots for primary term 1
        keepPinnedTimestampSchedulerUpdated();
        indexRandomDocs(remoteStoreEnabledIndexName, 5);
        createSnapshot(snapshotRepoName, "snap1");
        keepPinnedTimestampSchedulerUpdated();
        indexRandomDocs(remoteStoreEnabledIndexName, 5);
        createSnapshot(snapshotRepoName, "snap2");

        // Restart current primary to change the primary term
        internalCluster().restartNode(primaryNodeName(remoteStoreEnabledIndexName));
        ensureGreen(remoteStoreEnabledIndexName);

        // Create 2 snapshots for primary term 2
        keepPinnedTimestampSchedulerUpdated();
        indexRandomDocs(remoteStoreEnabledIndexName, 5);
        createSnapshot(snapshotRepoName, "snap3");
        keepPinnedTimestampSchedulerUpdated();
        indexRandomDocs(remoteStoreEnabledIndexName, 5);
        createSnapshot(snapshotRepoName, "snap4");

        String indexUUID = client().admin()
            .indices()
            .prepareGetSettings(remoteStoreEnabledIndexName)
            .get()
            .getSetting(remoteStoreEnabledIndexName, IndexMetadata.SETTING_INDEX_UUID);

        Path indexPath = Path.of(String.valueOf(remoteStoreRepoPath), indexUUID);
        Path shardPath = Path.of(String.valueOf(indexPath), "0");
        Path translogPath = Path.of(String.valueOf(shardPath), "translog", "data", "1");

        // Deleting snap1 will still keep files in primary term 1 due to snap2
        deleteSnapshot(clusterManagerClient, snapshotRepoName, "snap1");
        assertTrue(RemoteStoreBaseIntegTestCase.getFileCount(translogPath) > 0);

        // Deleting snap2 will not remove primary term 1 as we need to trigger trimUnreferencedReaders once
        deleteSnapshot(clusterManagerClient, snapshotRepoName, "snap2");
        assertTrue(RemoteStoreBaseIntegTestCase.getFileCount(translogPath) > 0);

        // Index a doc to trigger trimUnreferencedReaders
        RemoteStoreSettings.setPinnedTimestampsLookbackInterval(TimeValue.ZERO);
        keepPinnedTimestampSchedulerUpdated();
        indexRandomDocs(remoteStoreEnabledIndexName, 5);

        assertBusy(() -> assertFalse(Files.exists(translogPath)), 30, TimeUnit.SECONDS);
    }

    /**
     * Deleting one of two snapshots of a deleted index runs the remote directory cleanup without force clean. It must
     * delete the metadata files that no remaining snapshot needs and keep everything the remaining snapshot needs.
     * Live segment GC is off, so the shard leaves a backlog of metadata files behind for the cleanup to delete.
     */
    public void testRemoteStoreCleanupForDeletedIndexKeepsDataOfRemainingSnapshot() throws Exception {
        disableRepoConsistencyCheck("Remote store repository is being used in the test");
        final Path remoteStoreRepoPath = randomRepoPath();
        final Settings settings = Settings.builder()
            .put(remoteStoreClusterSettings(REMOTE_REPO_NAME, remoteStoreRepoPath))
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PATH_TYPE_SETTING.getKey(), RemoteStoreEnums.PathType.FIXED.toString())
            .put(RemoteStoreSettings.CLUSTER_REMOTE_INDEX_SEGMENT_METADATA_RETENTION_MAX_COUNT_SETTING.getKey(), -1)
            .build();
        final String clusterManagerName = internalCluster().startClusterManagerOnlyNode(settings);
        internalCluster().startDataAndWarmNodes(1, settings);
        final Client clusterManagerClient = internalCluster().clusterManagerClient();
        ensureStableCluster(2);

        internalCluster().getInstance(RemoteStorePinnedTimestampService.class, clusterManagerName)
            .rescheduleAsyncUpdatePinnedTimestampTask(TimeValue.timeValueSeconds(1));

        final String snapshotRepoName = "snapshot-repo-name";
        createRepository(snapshotRepoName, "mock", snapshotRepoSettingsForShallowV2(randomRepoPath()));

        final String indexName = "remote-index-1";
        createIndex(
            indexName,
            Settings.builder().put(getRemoteStoreBackedIndexSettings()).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0).build()
        );
        ensureGreen(indexName);
        // Each round overwrites the earlier ids, adds new ones and flushes, so it uploads new segments and metadata files.
        for (int round = 1; round <= 3; round++) {
            indexRandomDocs(indexName, 5 * round);
        }
        keepPinnedTimestampSchedulerUpdated();
        createSnapshot(snapshotRepoName, "snap1");
        for (int round = 4; round <= 6; round++) {
            indexRandomDocs(indexName, 5 * round);
        }
        final long docCount = getCountForIndex(indexName);
        keepPinnedTimestampSchedulerUpdated();
        createSnapshot(snapshotRepoName, "snap2");

        final String indexUUID = client().admin()
            .indices()
            .prepareGetSettings(indexName)
            .get()
            .getSetting(indexName, IndexMetadata.SETTING_INDEX_UUID);
        final Path metadataPath = Path.of(String.valueOf(remoteStoreRepoPath), indexUUID, "0", "segments", "metadata");
        final long metadataFilesBefore = countFiles(metadataPath);
        assertThat("live segment GC is off, so every flush leaves a metadata file", metadataFilesBefore, greaterThan(2L));

        assertAcked(client().admin().indices().prepareDelete(indexName));
        RemoteStoreSettings.setPinnedTimestampsLookbackInterval(TimeValue.ZERO);
        keepPinnedTimestampSchedulerUpdated();
        // snap2 still references the deleted index, so this delete starts the cleanup without force clean.
        deleteSnapshot(clusterManagerClient, snapshotRepoName, "snap1");

        assertBusy(() -> assertThat(countFiles(metadataPath), lessThan(metadataFilesBefore)), 60, TimeUnit.SECONDS);
        // Wait for the cleanup to finish before restoring, so the restore cannot race with it.
        assertBusy(() -> {
            final ThreadPoolStats.Stats purge = remotePurgeStats(clusterManagerName);
            assertEquals(0, purge.getActive());
            assertEquals(0, purge.getQueue());
        }, 60, TimeUnit.SECONDS);

        final RestoreSnapshotResponse restoreResponse = client().admin()
            .cluster()
            .prepareRestoreSnapshot(snapshotRepoName, "snap2")
            .setIndices(indexName)
            .setWaitForCompletion(true)
            .get();
        assertEquals(0, restoreResponse.getRestoreInfo().failedShards());
        ensureGreen(indexName);
        assertDocCount(indexName, docCount);
    }

    /**
     * Counts the files in a directory without reading their attributes, so files deleted while it lists do not fail it.
     */
    private static long countFiles(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.count();
        }
    }

    private ThreadPoolStats.Stats remotePurgeStats(String nodeName) {
        final ThreadPoolStats stats = client().admin()
            .cluster()
            .prepareNodesStats(nodeName)
            .clear()
            .addMetric(NodesStatsRequest.Metric.THREAD_POOL.metricName())
            .get()
            .getNodes()
            .get(0)
            .getThreadPool();
        for (ThreadPoolStats.Stats poolStats : stats) {
            if (ThreadPool.Names.REMOTE_PURGE.equals(poolStats.getName())) {
                return poolStats;
            }
        }
        throw new AssertionError("no " + ThreadPool.Names.REMOTE_PURGE + " thread pool on " + nodeName);
    }

    private void createSnapshot(String repoName, String snapshotName) {
        CreateSnapshotResponse createSnapshotResponse = client().admin()
            .cluster()
            .prepareCreateSnapshot(repoName, snapshotName)
            .setWaitForCompletion(true)
            .get();
        SnapshotInfo snapshotInfo = createSnapshotResponse.getSnapshotInfo();

        assertThat(snapshotInfo.state(), equalTo(SnapshotState.SUCCESS));
        assertThat(snapshotInfo.successfulShards(), greaterThan(0));
        assertThat(snapshotInfo.successfulShards(), equalTo(snapshotInfo.totalShards()));
        assertThat(snapshotInfo.snapshotId().getName(), equalTo(snapshotName));
    }

    private void deleteSnapshot(Client clusterManagerClient, String repoName, String snapshotName) {
        AcknowledgedResponse deleteSnapshotResponse = clusterManagerClient.admin()
            .cluster()
            .prepareDeleteSnapshot(repoName, snapshotName)
            .get();
        assertAcked(deleteSnapshotResponse);
    }

    private Settings snapshotV2Settings(Path remoteStoreRepoPath) {
        Settings settings = Settings.builder()
            .put(remoteStoreClusterSettings(REMOTE_REPO_NAME, remoteStoreRepoPath))
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), true)
            .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_TRANSLOG_METADATA.getKey(), false)
            .build();
        return settings;
    }

    protected Settings.Builder snapshotRepoSettingsForShallowV2(Path path) {
        final Settings.Builder settings = Settings.builder();
        settings.put("location", path);
        settings.put(BlobStoreRepository.REMOTE_STORE_INDEX_SHALLOW_COPY.getKey(), Boolean.TRUE);
        settings.put(BlobStoreRepository.SHALLOW_SNAPSHOT_V2.getKey(), true);
        return settings;
    }
}
