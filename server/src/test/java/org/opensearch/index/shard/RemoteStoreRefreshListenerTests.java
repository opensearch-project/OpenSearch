/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.shard;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.concurrent.GatedCloseable;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineBackedIndexer;
import org.opensearch.index.engine.InternalEngineFactory;
import org.opensearch.index.engine.NRTReplicationEngineFactory;
import org.opensearch.index.engine.exec.EngineBackedIndexerFactory;
import org.opensearch.index.engine.exec.Indexer;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.index.remote.RemoteSegmentTransferTracker;
import org.opensearch.index.remote.RemoteStoreStatsTrackerFactory;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.RemoteDirectory;
import org.opensearch.index.store.RemoteSegmentStoreDirectory;
import org.opensearch.index.store.Store;
import org.opensearch.index.store.lockmanager.RemoteStoreLockManager;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadata;
import org.opensearch.indices.DefaultRemoteStoreSettings;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.indices.recovery.RecoveryState;
import org.opensearch.indices.replication.checkpoint.SegmentReplicationCheckpointPublisher;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.stubbing.Answer;

import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_REPLICATION_TYPE;
import static org.opensearch.index.store.RemoteSegmentStoreDirectory.METADATA_FILES_TO_FETCH;
import static org.opensearch.test.RemoteStoreTestUtils.createMetadataFileBytes;
import static org.opensearch.test.RemoteStoreTestUtils.getDummyMetadata;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoteStoreRefreshListenerTests extends IndexShardTestCase {
    private IndexShard indexShard;
    private ClusterService clusterService;
    private RemoteStoreRefreshListener remoteStoreRefreshListener;
    private RemoteStoreStatsTrackerFactory remoteStoreStatsTrackerFactory;

    public void setup(boolean primary, int numberOfDocs) throws IOException {
        indexShard = newStartedShard(
            primary,
            Settings.builder()
                .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "temp-fs")
                .put(IndexMetadata.SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY, "temp-fs")
                .put(SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .build(),
            new EngineBackedIndexerFactory(new InternalEngineFactory())
        );

        if (primary) {
            indexDocs(1, numberOfDocs);
            indexShard.refresh("test");
        }

        clusterService = ClusterServiceUtils.createClusterService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool
        );
        remoteStoreStatsTrackerFactory = new RemoteStoreStatsTrackerFactory(clusterService, Settings.EMPTY);
        remoteStoreStatsTrackerFactory.afterIndexShardCreated(indexShard);
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        remoteStoreRefreshListener = new RemoteStoreRefreshListener(
            indexShard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            tracker,
            DefaultRemoteStoreSettings.INSTANCE
        );
    }

    /**
     * The segment-flow gate has to have teeth in code, not only in the model: a superseded copy must not publish
     * segment metadata or collect garbage, because an unfenced publish moves the reference set collection prunes to and
     * the legitimate owner's own collection then deletes files it is still hydrating. See FenceSegmentFlow.tla.
     * <p>
     * Asserted on the code path rather than on side effects: reaching the catalog snapshot is the first thing
     * {@code syncSegments} does past the gate, so it is a precise and deterministic signal, independent of whatever the
     * shard's own internal refresh listeners do.
     */
    public void testSegmentSyncIsSkippedWhenSupersededByAHigherTerm() throws Exception {
        setup(true, 3);
        IndexShard supersededShard = spy(indexShard);
        doReturn(true).when(supersededShard).isRemoteStoreFenceSuperseded();
        doReturn(fencedIndexSettings()).when(supersededShard).indexSettings();

        newRefreshListenerFor(supersededShard).afterRefresh(true);

        // The gate was consulted, and nothing past it ran: syncSegments reads the shard's remote store settings for
        // the stale-segment cleanup just past the gate, and never gets there.
        verify(supersededShard, atLeastOnce()).isRemoteStoreFenceSuperseded();
        verify(supersededShard, never()).getRemoteStoreSettings();
    }

    /** With fencing disabled there is no fence to consult: both failure directions answer "not superseded". */
    public void testFenceOwnershipQueriesWithoutFencingEnabled() throws Exception {
        setup(true, 1);
        assertFalse(indexShard.isRemoteStoreFenceSuperseded());
        assertFalse(indexShard.isRemoteStoreFenceSupersededFailingClosed());
    }

    /** The positive control: with the fence still ours, the same path proceeds past the gate. */
    public void testSegmentSyncProceedsWhenNotSuperseded() throws Exception {
        setup(true, 3);
        IndexShard owningShard = spy(indexShard);
        doReturn(false).when(owningShard).isRemoteStoreFenceSuperseded();
        doReturn(false).when(owningShard).isRemoteStoreFenceSupersededFailingClosed();
        doReturn(fencedIndexSettings()).when(owningShard).indexSettings();

        newRefreshListenerFor(owningShard).afterRefresh(true);

        verify(owningShard, atLeastOnce()).isRemoteStoreFenceSuperseded();
        verify(owningShard, atLeastOnce()).getRemoteStoreSettings();
    }

    /**
     * The two gates must fail in OPPOSITE directions, independently: an unreadable fence lets the publication proceed
     * (fail open - the worst case is an orphan) but must skip the stale-segment collection (fail closed - a wrongly
     * permitted delete is unrecoverable). A single shared fail-open check would relax both at once, which is the
     * combination {@code FenceSegmentFlow.tla} proves violates HydrationIntegrity.
     */
    public void testStaleSegmentCleanupFailsClosedWhileThePublishGateFailsOpen() throws Exception {
        setup(true, 3);
        IndexShard shard = spy(indexShard);
        // An unreadable fence: the publish gate reports "not superseded" (fail open), the collection gate reports
        // "superseded" (fail closed).
        doReturn(false).when(shard).isRemoteStoreFenceSuperseded();
        doReturn(true).when(shard).isRemoteStoreFenceSupersededFailingClosed();
        doReturn(fencedIndexSettings()).when(shard).indexSettings();
        RemoteStoreSettings settingsSpy = spy(indexShard.getRemoteStoreSettings());
        // Force the collection decision to be reached once anything has been uploaded.
        doReturn(0).when(settingsSpy).getUploadedSegmentsCleanupThreshold();
        doReturn(settingsSpy).when(shard).getRemoteStoreSettings();

        RemoteStoreRefreshListener listener = newRefreshListenerFor(shard);
        listener.afterRefresh(true); // first sync populates the uploaded-segments map
        listener.afterRefresh(true); // second sync reaches the collection decision

        // The sync proceeded past the publish gate and reached the collection decision...
        verify(shard, atLeastOnce()).isRemoteStoreFenceSuperseded();
        verify(shard, atLeastOnce()).isRemoteStoreFenceSupersededFailingClosed();
        // ...but the collection itself did not run: its retention argument is read only at the deletion call site.
        verify(settingsSpy, never()).getMinRemoteSegmentMetadataFiles();
    }

    /** Index settings identical to the shard's, except that remote store fencing is on. */
    private IndexSettings fencedIndexSettings() {
        IndexMetadata fenced = IndexMetadata.builder(indexShard.indexSettings().getIndexMetadata())
            .settings(
                Settings.builder()
                    .put(indexShard.indexSettings().getIndexMetadata().getSettings())
                    .put(IndexMetadata.SETTING_REMOTE_STORE_FENCING_ENABLED, true)
            )
            .build();
        return new IndexSettings(fenced, indexShard.indexSettings().getNodeSettings());
    }

    private RemoteStoreRefreshListener newRefreshListenerFor(IndexShard shard) {
        return new RemoteStoreRefreshListener(
            shard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId()),
            DefaultRemoteStoreSettings.INSTANCE
        );
    }

    private void indexDocs(int startDocId, int numberOfDocs) throws IOException {
        for (int i = startDocId; i < startDocId + numberOfDocs; i++) {
            indexDoc(indexShard, "_doc", Integer.toString(i));
        }
    }

    @After
    public void tearDown() throws Exception {
        Directory storeDirectory = ((FilterDirectory) ((FilterDirectory) indexShard.store().directory()).getDelegate()).getDelegate();
        ((BaseDirectoryWrapper) storeDirectory).setCheckIndexOnClose(false);

        for (ReferenceManager.RefreshListener refreshListener : indexShard.getIndexer().config().getInternalRefreshListener()) {
            if (refreshListener instanceof ReleasableRetryableRefreshListener) {
                ((ReleasableRetryableRefreshListener) refreshListener).drainRefreshes();
            }
        }
        if (remoteStoreRefreshListener != null) {
            remoteStoreRefreshListener.drainRefreshes();
        }

        closeShards(indexShard);
        super.tearDown();
    }

    public void testIsLowPriorityUpload() throws IOException {
        setup(true, 3);

        // Mocking the IndexShard methods and dependent classes.
        IndexShard shard = mock(IndexShard.class);
        Store store = mock(Store.class);
        ShardId shardId = new ShardId("index1", "_na_", 1);
        ShardRouting shardRouting = mock(ShardRouting.class);
        shard.shardRouting = shardRouting;
        when(shard.shouldSeedRemoteStore()).thenReturn(true);
        when(shard.state()).thenReturn(IndexShardState.RECOVERING);
        when(shardRouting.primary()).thenReturn(true);
        when(shard.shardId()).thenReturn(shardId);
        when(shard.store()).thenReturn(store);
        when(shard.routingEntry()).thenReturn(shardRouting);
        when(shard.getThreadPool()).thenReturn(mock(ThreadPool.class));
        RecoveryState recoveryState = mock(RecoveryState.class);
        when(recoveryState.getRecoverySource()).thenReturn(RecoverySource.PeerRecoverySource.INSTANCE);
        when(shard.recoveryState()).thenReturn(recoveryState);

        // Mock the Store, Directory and RemoteSegmentStoreDirectory classes
        Store remoteStore = mock(Store.class);
        when(shard.remoteStore()).thenReturn(remoteStore);
        RemoteDirectory remoteMetadataDirectory = mock(RemoteDirectory.class);
        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory = new RemoteSegmentStoreDirectory(
            mock(RemoteDirectory.class),
            remoteMetadataDirectory,
            mock(RemoteStoreLockManager.class),
            mock(ThreadPool.class),
            shardId,
            new HashMap<>()
        );
        FilterDirectory remoteStoreFilterDirectory = new RemoteStoreRefreshListenerTests.TestFilterDirectory(
            new RemoteStoreRefreshListenerTests.TestFilterDirectory(remoteSegmentStoreDirectory)
        );
        when(remoteStore.directory()).thenReturn(remoteStoreFilterDirectory);

        RemoteStoreRefreshListener remoteStoreRefreshListener = new RemoteStoreRefreshListener(
            shard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            mock(RemoteSegmentTransferTracker.class),
            DefaultRemoteStoreSettings.INSTANCE
        );
        assertTrue(remoteStoreRefreshListener.isLocalOrSnapshotRecoveryOrSeeding());
        assertTrue(remoteStoreRefreshListener.isLowPriorityUpload());
    }

    public void testRemoteDirectoryInitThrowsException() throws IOException {
        // Methods used in the constructor of RemoteSegmentTrackerListener have been mocked to reproduce specific exceptions
        // to test the failure modes possible during construction of RemoteSegmentTrackerListener object.
        Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT)
            .put(SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .build();
        indexShard = newStartedShard(false, indexSettings, new EngineBackedIndexerFactory(new NRTReplicationEngineFactory()));

        // Mocking the IndexShard methods and dependent classes.
        ShardId shardId = new ShardId("index1", "_na_", 1);
        IndexShard shard = mock(IndexShard.class);
        Store store = mock(Store.class);
        Directory directory = mock(Directory.class);
        ShardRouting shardRouting = mock(ShardRouting.class);
        when(shard.store()).thenReturn(store);
        when(store.directory()).thenReturn(directory);
        when(shard.shardId()).thenReturn(shardId);
        when(shard.routingEntry()).thenReturn(shardRouting);
        when(shardRouting.primary()).thenReturn(true);
        when(shard.getThreadPool()).thenReturn(mock(ThreadPool.class));

        // Mock the Store, Directory and RemoteSegmentStoreDirectory classes
        Store remoteStore = mock(Store.class);
        when(shard.remoteStore()).thenReturn(remoteStore);
        RemoteDirectory remoteMetadataDirectory = mock(RemoteDirectory.class);
        AtomicLong listFilesCounter = new AtomicLong();

        // Below we are trying to get the IOException thrown in the constructor of the RemoteSegmentStoreDirectory.
        doAnswer(invocation -> {
            if (listFilesCounter.incrementAndGet() <= 1) {
                return Collections.singletonList("dummy string");
            }
            throw new IOException();
        }).when(remoteMetadataDirectory)
            .listFilesByPrefixInLexicographicOrder(
                RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
                METADATA_FILES_TO_FETCH
            );

        SegmentInfos segmentInfos;
        try (Store indexShardStore = indexShard.store()) {
            segmentInfos = indexShardStore.readLastCommittedSegmentsInfo();
        }

        when(remoteMetadataDirectory.getBlobStream(any())).thenAnswer(
            I -> createMetadataFileBytes(getDummyMetadata("_0", 1), indexShard.getLatestReplicationCheckpoint(), segmentInfos)
        );
        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory = new RemoteSegmentStoreDirectory(
            mock(RemoteDirectory.class),
            remoteMetadataDirectory,
            mock(RemoteStoreLockManager.class),
            mock(ThreadPool.class),
            shardId,
            new HashMap<>()
        );
        FilterDirectory remoteStoreFilterDirectory = new RemoteStoreRefreshListenerTests.TestFilterDirectory(
            new RemoteStoreRefreshListenerTests.TestFilterDirectory(remoteSegmentStoreDirectory)
        );
        when(remoteStore.directory()).thenReturn(remoteStoreFilterDirectory);

        // Since the thrown IOException is caught in the constructor, ctor should be invoked successfully.
        new RemoteStoreRefreshListener(
            shard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            mock(RemoteSegmentTransferTracker.class),
            DefaultRemoteStoreSettings.INSTANCE
        );

        // Validate that the stream of metadata file of remoteMetadataDirectory has been opened only once and the
        // listFilesByPrefixInLexicographicOrder has been called twice.
        verify(remoteMetadataDirectory, times(1)).getBlobStream(any());
        verify(remoteMetadataDirectory, times(2)).listFilesByPrefixInLexicographicOrder(
            RemoteSegmentStoreDirectory.MetadataFilenameUtils.METADATA_PREFIX,
            METADATA_FILES_TO_FETCH
        );
    }

    public void testAfterRefresh() throws IOException {
        setup(true, 3);
        assertDocs(indexShard, "1", "2", "3");

        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();

            verifyUploadedSegments(remoteSegmentStoreDirectory);

            // This is to check if reading data from remote segment store works as well.
            remoteSegmentStoreDirectory.init();

            verifyUploadedSegments(remoteSegmentStoreDirectory);
        }
    }

    public void testAfterCommit() throws IOException {
        setup(true, 3);
        assertDocs(indexShard, "1", "2", "3");
        flushShard(indexShard);

        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();

            verifyUploadedSegments(remoteSegmentStoreDirectory);

            // This is to check if reading data from remote segment store works as well.
            remoteSegmentStoreDirectory.init();

            verifyUploadedSegments(remoteSegmentStoreDirectory);
        }
    }

    public void testRefreshAfterCommit() throws IOException {
        setup(true, 3);
        assertDocs(indexShard, "1", "2", "3");
        flushShard(indexShard);

        indexDocs(4, 4);
        indexShard.refresh("test");

        indexDocs(8, 4);
        indexShard.refresh("test");

        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();

            verifyUploadedSegments(remoteSegmentStoreDirectory);

            // This is to check if reading data from remote segment store works as well.
            remoteSegmentStoreDirectory.init();

            verifyUploadedSegments(remoteSegmentStoreDirectory);
        }
    }

    public void testAfterMultipleCommits() throws IOException {
        setup(true, 3);
        assertDocs(indexShard, "1", "2", "3");

        for (int i = 0; i < indexShard.getRemoteStoreSettings().getMinRemoteSegmentMetadataFiles() + 3; i++) {
            indexDocs(4 * (i + 1), 4);
            flushShard(indexShard);
        }

        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();

            verifyUploadedSegments(remoteSegmentStoreDirectory);

            // This is to check if reading data from remote segment store works as well.
            remoteSegmentStoreDirectory.init();

            verifyUploadedSegments(remoteSegmentStoreDirectory);
        }
    }

    public void testReplica() throws IOException {
        setup(false, 3);
        remoteStoreRefreshListener.afterRefresh(true);

        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();

            assertEquals(0, remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().size());
        }
    }

    @AwaitsFix(bugUrl = "https://github.com/opensearch-project/OpenSearch/issues/9773")
    public void testReplicaPromotion() throws IOException, InterruptedException {
        setup(false, 3);
        remoteStoreRefreshListener.afterRefresh(true);

        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
            (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) indexShard.remoteStore().directory()).getDelegate())
                .getDelegate();

        assertEquals(0, remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStore().size());

        final ShardRouting replicaRouting = indexShard.routingEntry();
        promoteReplica(
            indexShard,
            Collections.singleton(replicaRouting.allocationId().getId()),
            new IndexShardRoutingTable.Builder(replicaRouting.shardId()).addShard(replicaRouting).build()
        );

        // The following logic is referenced from IndexShardTests.testPrimaryFillsSeqNoGapsOnPromotion
        // ToDo: Add wait logic as part of promoteReplica()
        final CountDownLatch latch = new CountDownLatch(1);
        indexShard.acquirePrimaryOperationPermit(new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                releasable.close();
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }
        }, ThreadPool.Names.GENERIC, "");

        latch.await();

        indexDocs(4, 4);
        indexShard.refresh("test");
        remoteStoreRefreshListener.afterRefresh(true);

        verifyUploadedSegments(remoteSegmentStoreDirectory);

        // This is to check if reading data from remote segment store works as well.
        remoteSegmentStoreDirectory.init();

        verifyUploadedSegments(remoteSegmentStoreDirectory);
    }

    public void testRefreshSuccessOnFirstAttempt() throws Exception {
        // This is the case of isRetry=false, shouldRetry=false
        // Succeed on 1st attempt
        int succeedOnAttempt = 1;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(succeedOnAttempt);
        // We spy on IndexShard.getEngine() to validate that we have successfully hit the terminal code for ascertaining successful upload.
        // Value has been set as 3 as during a successful upload IndexShard.getEngine() is hit thrice and with mockito we are counting down
        CountDownLatch successLatch = new CountDownLatch(3);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch
        );
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertBusy(() -> assertEquals(0, successLatch.getCount()));
        RemoteStoreStatsTrackerFactory trackerFactory = tuple.v2();
        RemoteSegmentTransferTracker segmentTracker = trackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        assertNoLagAndTotalUploadsFailed(segmentTracker, 0);
        assertTrue("remote store in sync", tuple.v1().isRemoteSegmentStoreInSync());
    }

    public void testRefreshSuccessOnSecondAttempt() throws Exception {
        // This covers 2 cases - 1) isRetry=false, shouldRetry=true 2) isRetry=true, shouldRetry=false
        // Succeed on 2nd attempt
        int succeedOnAttempt = 2;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(succeedOnAttempt);
        // We spy on IndexShard.getEngine() to validate that we have successfully hit the terminal code for ascertaining successful upload.
        // Value has been set as 3 as during a successful upload IndexShard.getEngine() is hit thrice and with mockito we are counting down
        CountDownLatch successLatch = new CountDownLatch(3);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch
        );
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertBusy(() -> assertEquals(0, successLatch.getCount()));
        RemoteStoreStatsTrackerFactory trackerFactory = tuple.v2();
        RemoteSegmentTransferTracker segmentTracker = trackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        assertNoLagAndTotalUploadsFailed(segmentTracker, 1);
    }

    public void testSegmentUploadTimeout() throws Exception {
        // This covers the case where segment upload fails due to timeout
        int succeedOnAttempt = 1;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(succeedOnAttempt);
        CountDownLatch successLatch = new CountDownLatch(2);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch,
            1,
            new CountDownLatch(0),
            true,
            true
        );
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertBusy(() -> assertEquals(1, successLatch.getCount()));
        RemoteStoreStatsTrackerFactory trackerFactory = tuple.v2();
        RemoteSegmentTransferTracker segmentTracker = trackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        assertBusy(() -> {
            assertTrue(segmentTracker.getTotalUploadsFailed() > 1);
            assertTrue(segmentTracker.getTotalUploadsSucceeded() < 2);
        });
        // shutdown threadpool for avoid leaking threads
        indexShard.getThreadPool().shutdownNow();
    }

    /**
     * Tests retry flow after snapshot and metadata files have been uploaded to remote store in the failed attempt.
     * Snapshot and metadata files created in failed attempt should not break retry.
     */
    public void testRefreshSuccessAfterFailureInFirstAttemptAfterSnapshotAndMetadataUpload() throws Exception {
        int succeedOnAttempt = 1;
        int checkpointPublishSucceedOnAttempt = 2;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(succeedOnAttempt);
        // We spy on IndexShard.getEngine() to validate that we have successfully hit the terminal code for ascertaining successful upload.
        // Value has been set as 6 as during a successful upload IndexShard.getEngine() is hit thrice and here we are running the flow twice
        CountDownLatch successLatch = new CountDownLatch(3);
        CountDownLatch reachedCheckpointPublishLatch = new CountDownLatch(0);
        mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch,
            checkpointPublishSucceedOnAttempt,
            reachedCheckpointPublishLatch
        );
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertBusy(() -> assertEquals(0, successLatch.getCount()));
        assertBusy(() -> assertEquals(0, reachedCheckpointPublishLatch.getCount()));
    }

    public void testRefreshSuccessOnThirdAttempt() throws Exception {
        // This covers 3 cases - 1) isRetry=false, shouldRetry=true 2) isRetry=true, shouldRetry=false 3) isRetry=True, shouldRetry=true
        // Succeed on 3rd attempt
        int succeedOnAttempt = 3;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(succeedOnAttempt);
        // We spy on IndexShard.getEngine() to validate that we have successfully hit the terminal code for ascertaining successful upload.
        // Value has been set as 3 as during a successful upload IndexShard.getEngine() is hit thrice and with mockito we are counting down
        CountDownLatch successLatch = new CountDownLatch(3);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch
        );
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertBusy(() -> assertEquals(0, successLatch.getCount()));
        RemoteStoreStatsTrackerFactory trackerFactory = tuple.v2();
        RemoteSegmentTransferTracker segmentTracker = trackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        assertNoLagAndTotalUploadsFailed(segmentTracker, 2);
    }

    public void testRefreshPersistentFailure() throws Exception {
        int succeedOnAttempt = 10;
        CountDownLatch refreshCountLatch = new CountDownLatch(1);
        CountDownLatch successLatch = new CountDownLatch(10);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch
        );
        // Giving 10ms for some iterations of remote refresh upload
        Thread.sleep(10);
        assertFalse("remote store should not in sync", tuple.v1().isRemoteSegmentStoreInSync());
    }

    public void testRefreshPersistentFailureAndIndexShardClosed() throws Exception {
        int succeedOnAttempt = 3;
        int closeShardOnAttempt = 1;
        CountDownLatch refreshCountLatch = new CountDownLatch(1);
        CountDownLatch successLatch = new CountDownLatch(10);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch,
            true,
            closeShardOnAttempt
        );
        // Giving 10ms for some iterations of remote refresh upload
        Thread.sleep(TimeUnit.SECONDS.toMillis(2));
        RemoteStoreRefreshListener listener = tuple.v1();
        assertFalse("remote store should not in sync", listener.isRemoteSegmentStoreInSync());
        assertFalse(listener.getRetryScheduledStatus());
    }

    private void assertNoLagAndTotalUploadsFailed(RemoteSegmentTransferTracker segmentTracker, long totalUploadsFailed) throws Exception {
        assertBusy(() -> {
            assertEquals(0, segmentTracker.getBytesLag());
            assertEquals(0, segmentTracker.getRefreshSeqNoLag());
            assertEquals(0, segmentTracker.getTimeMsLag());
            assertEquals(totalUploadsFailed, segmentTracker.getTotalUploadsFailed());
        });
    }

    public void testTrackerData() throws Exception {
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(1);
        RemoteStoreRefreshListener listener = tuple.v1();
        RemoteStoreStatsTrackerFactory trackerFactory = tuple.v2();
        RemoteSegmentTransferTracker tracker = trackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        assertBusy(() -> assertNoLag(tracker));
        indexDocs(100, randomIntBetween(100, 200));
        indexShard.refresh("test");
        listener.afterRefresh(true);
        assertBusy(() -> assertNoLag(tracker));
    }

    /**
     * Tests segments upload fails with replication checkpoint and replication tracker primary term mismatch
     */
    public void testRefreshFailedDueToPrimaryTermMisMatch() throws Exception {
        int totalAttempt = 1;
        int checkpointPublishSucceedOnAttempt = 0;
        // We spy on IndexShard.isPrimaryStarted() to validate that we have tried running remote time as per the expectation.
        CountDownLatch refreshCountLatch = new CountDownLatch(totalAttempt);

        // Primary term mismatch aborts before uploading segments or publishing checkpoint.
        CountDownLatch successLatch = new CountDownLatch(0);
        CountDownLatch reachedCheckpointPublishLatch = new CountDownLatch(1);
        Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> tuple = mockIndexShardWithRetryAndScheduleRefresh(
            totalAttempt,
            refreshCountLatch,
            successLatch,
            checkpointPublishSucceedOnAttempt,
            reachedCheckpointPublishLatch,
            false,
            false
        );

        assertBusy(() -> assertTrue(tuple.v2().getRemoteSegmentTransferTracker(indexShard.shardId()).getTotalUploadsFailed() >= 1));
        assertBusy(() -> assertEquals(0, refreshCountLatch.getCount()));
        assertEquals(1, reachedCheckpointPublishLatch.getCount());
    }

    private void assertNoLag(RemoteSegmentTransferTracker tracker) {
        assertEquals(0, tracker.getRefreshSeqNoLag());
        assertEquals(0, tracker.getBytesLag());
        assertEquals(0, tracker.getTimeMsLag());
        assertEquals(0, tracker.getRejectionCount());
        assertEquals(tracker.getUploadBytesStarted(), tracker.getUploadBytesSucceeded());
        assertTrue(tracker.getUploadBytesStarted() > 0);
        assertEquals(0, tracker.getUploadBytesFailed());
        assertEquals(0, tracker.getInflightUploads());
        assertEquals(tracker.getTotalUploadsStarted(), tracker.getTotalUploadsSucceeded());
        assertTrue(tracker.getTotalUploadsStarted() > 0);
        assertEquals(0, tracker.getTotalUploadsFailed());
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int succeedOnAttempt
    ) throws IOException {
        return mockIndexShardWithRetryAndScheduleRefresh(succeedOnAttempt, null, null);
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int succeedOnAttempt,
        CountDownLatch refreshCountLatch,
        CountDownLatch successLatch
    ) throws IOException {
        CountDownLatch noOpLatch = new CountDownLatch(0);
        return mockIndexShardWithRetryAndScheduleRefresh(succeedOnAttempt, refreshCountLatch, successLatch, 1, noOpLatch);
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int totalAttempt,
        CountDownLatch refreshCountLatch,
        CountDownLatch successLatch,
        int checkpointPublishSucceedOnAttempt,
        CountDownLatch reachedCheckpointPublishLatch,
        boolean mockPrimaryTerm,
        boolean testUploadTimeout
    ) throws IOException {
        return mockIndexShardWithRetryAndScheduleRefresh(
            totalAttempt,
            refreshCountLatch,
            successLatch,
            checkpointPublishSucceedOnAttempt,
            reachedCheckpointPublishLatch,
            mockPrimaryTerm,
            testUploadTimeout,
            false,
            0
        );
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int succeedOnAttempt,
        CountDownLatch refreshCountLatch,
        CountDownLatch successLatch,
        boolean closedShard,
        int closeShardAfterAttempt
    ) throws IOException {
        CountDownLatch noOpLatch = new CountDownLatch(0);
        return mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch,
            1,
            noOpLatch,
            true,
            false,
            closedShard,
            closeShardAfterAttempt
        );
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int succeedOnAttempt,
        CountDownLatch refreshCountLatch,
        CountDownLatch successLatch,
        int succeedCheckpointPublishOnAttempt,
        CountDownLatch reachedCheckpointPublishLatch
    ) throws IOException {
        return mockIndexShardWithRetryAndScheduleRefresh(
            succeedOnAttempt,
            refreshCountLatch,
            successLatch,
            succeedCheckpointPublishOnAttempt,
            reachedCheckpointPublishLatch,
            true,
            false,
            false,
            0
        );
    }

    private Tuple<RemoteStoreRefreshListener, RemoteStoreStatsTrackerFactory> mockIndexShardWithRetryAndScheduleRefresh(
        int succeedOnAttempt,
        CountDownLatch refreshCountLatch,
        CountDownLatch successLatch,
        int succeedCheckpointPublishOnAttempt,
        CountDownLatch reachedCheckpointPublishLatch,
        boolean mockPrimaryTerm,
        boolean testUploadTimeout,
        boolean closeShard,
        int closeShardAfterAttempt
    ) throws IOException {
        // Create index shard that we will be using to mock different methods in IndexShard for the unit test
        indexShard = newStartedShard(
            true,
            Settings.builder()
                .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "temp-fs")
                .put(IndexMetadata.SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY, "temp-fs")
                .put(SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .build(),
            new EngineBackedIndexerFactory(new InternalEngineFactory())
        );

        RemoteSegmentTransferTracker tracker = indexShard.getRemoteStoreStatsTrackerFactory()
            .getRemoteSegmentTransferTracker(indexShard.shardId());
        try {
            assertBusy(() -> assertTrue(tracker.getTotalUploadsSucceeded() > 0));
        } catch (Exception e) {
            assert false;
        }

        indexDocs(1, randomIntBetween(1, 100));

        // Mock indexShard.store().directory()
        IndexShard shard = mock(IndexShard.class);
        Store store = mock(Store.class);
        when(shard.store()).thenReturn(store);
        when(store.directory()).thenReturn(indexShard.store().directory());

        // Mock (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) indexShard.remoteStore().directory())
        Store remoteStore = mock(Store.class);
        when(shard.remoteStore()).thenReturn(remoteStore);
        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory;
        RemoteDirectory remoteDirectory = mock(RemoteDirectory.class);

        if (testUploadTimeout) {
            remoteSegmentStoreDirectory = new RemoteSegmentStoreDirectory(
                remoteDirectory,
                mock(RemoteDirectory.class),
                mock(RemoteStoreLockManager.class),
                indexShard.getThreadPool(),
                indexShard.shardId,
                new HashMap<>()
            );
        } else {
            remoteSegmentStoreDirectory = (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) indexShard.remoteStore()
                .directory()).getDelegate()).getDelegate();
        }

        FilterDirectory remoteStoreFilterDirectory = new TestFilterDirectory(new TestFilterDirectory(remoteSegmentStoreDirectory));
        when(remoteStore.directory()).thenReturn(remoteStoreFilterDirectory);

        // Mock indexShard.getOperationPrimaryTerm()
        if (mockPrimaryTerm) {
            when(shard.getOperationPrimaryTerm()).thenReturn(indexShard.getOperationPrimaryTerm());
        }
        when(shard.getLatestReplicationCheckpoint()).thenReturn(indexShard.getLatestReplicationCheckpoint());

        // Mock indexShard.routingEntry().primary()
        when(shard.routingEntry()).thenReturn(indexShard.routingEntry());

        // Mock threadpool
        when(shard.getThreadPool()).thenReturn(threadPool);

        // Mock indexShard.getReplicationTracker().isPrimaryMode()
        doAnswer(invocation -> {
            if (Objects.nonNull(refreshCountLatch)) {
                refreshCountLatch.countDown();
            }
            return true;
        }).when(shard).isStartedPrimary();

        AtomicLong counter = new AtomicLong();
        // Mock indexShard.getCatalogSnapshot()
        doAnswer(invocation -> {
            if (counter.incrementAndGet() <= succeedOnAttempt) {
                logger.error("Failing in get catalog snapshot {}", counter.get());
                throw new RuntimeException("Inducing failure in upload");
            }
            return indexShard.getCatalogSnapshot();
        }).when(shard).getCatalogSnapshot();

        doAnswer((invocation -> {
            if (counter.incrementAndGet() <= succeedOnAttempt) {
                throw new RuntimeException("Inducing failure in upload");
            }
            return indexShard.getLatestReplicationCheckpoint();
        })).when(shard).computeReplicationCheckpoint(any(CatalogSnapshot.class));

        doAnswer((invocationOnMock -> {
            if (closeShard && counter.get() == closeShardAfterAttempt) {
                logger.info("Closing shard...");
                return IndexShardState.CLOSED;
            }
            return IndexShardState.STARTED;
        })).when(shard).state();

        doAnswer(invocation -> {
            if (Objects.nonNull(successLatch)) {
                successLatch.countDown();
                logger.info("Value fo latch {}", successLatch.getCount());
            }
            return indexShard.getIndexer();
        }).when(shard).getIndexer();

        SegmentReplicationCheckpointPublisher emptyCheckpointPublisher = spy(SegmentReplicationCheckpointPublisher.EMPTY);
        AtomicLong checkpointPublisherCounter = new AtomicLong();
        doAnswer(invocation -> {
            if (checkpointPublisherCounter.incrementAndGet() <= succeedCheckpointPublishOnAttempt - 1) {
                throw new RuntimeException("Inducing failure after snapshot info snapshot to test if snapshot info file is deleted");
            }
            if (Objects.nonNull(reachedCheckpointPublishLatch)) {
                reachedCheckpointPublishLatch.countDown();
            }
            return null;
        }).when(emptyCheckpointPublisher).publish(any(), any());

        clusterService = ClusterServiceUtils.createClusterService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool
        );
        RemoteStoreStatsTrackerFactory remoteStoreStatsTrackerFactory = indexShard.getRemoteStoreStatsTrackerFactory();
        when(shard.indexSettings()).thenReturn(indexShard.indexSettings());
        when(shard.shardId()).thenReturn(indexShard.shardId());
        RemoteStoreSettings remoteStoreSettings = mock(RemoteStoreSettings.class);
        when(remoteStoreSettings.getMinRemoteSegmentMetadataFiles()).thenReturn(10);
        when(remoteStoreSettings.getClusterRemoteSegmentTransferTimeout()).thenReturn(TimeValue.timeValueMinutes(30));
        when(shard.getRemoteStoreSettings()).thenReturn(remoteStoreSettings);
        when(shard.catalogSnapshotToRemoteMetadataSerializer()).thenReturn(snapshot -> new byte[0]);
        if (testUploadTimeout) {
            when(remoteStoreSettings.getClusterRemoteSegmentTransferTimeout()).thenReturn(TimeValue.timeValueMillis(10));
            Answer<Boolean> answer = invocation -> {
                ActionListener<Void> actionListener = invocation.getArgument(5);
                indexShard.getThreadPool().executor(ThreadPool.Names.GENERIC).execute(() -> {
                    try {
                        Thread.sleep(30000);
                    } catch (InterruptedException e) {
                        logger.warn("copyFrom thread interrupted during sleep");
                    }
                    actionListener.onResponse(null);
                });
                return true;
            };
            doAnswer(answer).when(remoteDirectory)
                .copyFrom(any(), any(), any(), any(), any(), any(ActionListener.class), any(Boolean.class), any());

            doAnswer(answer).when(remoteDirectory).copyFrom(any(), any(), any(), any());
        }

        RemoteStoreRefreshListener refreshListener = new RemoteStoreRefreshListener(
            shard,
            emptyCheckpointPublisher,
            tracker,
            remoteStoreSettings
        );
        refreshListener.afterRefresh(true);
        return Tuple.tuple(refreshListener, remoteStoreStatsTrackerFactory);
    }

    public static class TestFilterDirectory extends FilterDirectory {

        /**
         * Sole constructor, typically called from sub-classes.
         *
         * @param in input directory
         */
        public TestFilterDirectory(Directory in) {
            super(in);
        }
    }

    private void verifyUploadedSegments(RemoteSegmentStoreDirectory remoteSegmentStoreDirectory) throws IOException {
        Map<String, RemoteSegmentStoreDirectory.UploadedSegmentMetadata> uploadedSegments = remoteSegmentStoreDirectory
            .getSegmentsUploadedToRemoteStore();
        String segmentsNFilename = null;
        try (GatedCloseable<SegmentInfos> segmentInfosGatedCloseable = indexShard.getSegmentInfosSnapshot()) {
            SegmentInfos segmentInfos = segmentInfosGatedCloseable.get();
            for (String file : segmentInfos.files(true)) {
                if (!RemoteStoreRefreshListener.EXCLUDE_FILES.contains(file)) {
                    assertTrue(uploadedSegments.containsKey(file));
                }
                if (file.startsWith(IndexFileNames.SEGMENTS)) {
                    segmentsNFilename = file;
                }
            }
        }
        assertTrue(remoteStoreRefreshListener.isRemoteSegmentStoreInSync());
    }

    public void testRemoteSegmentStoreNotInSync() throws IOException {
        setup(true, 3);
        remoteStoreRefreshListener.afterRefresh(true);
        try (Store remoteStore = indexShard.remoteStore()) {
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory =
                (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) remoteStore.directory()).getDelegate()).getDelegate();
            verifyUploadedSegments(remoteSegmentStoreDirectory);
            remoteStoreRefreshListener.isRemoteSegmentStoreInSync();
            boolean oneFileDeleted = false;
            // Delete any one file from remote store
            try (GatedCloseable<SegmentInfos> segmentInfosGatedCloseable = indexShard.getSegmentInfosSnapshot()) {
                SegmentInfos segmentInfos = segmentInfosGatedCloseable.get();
                for (String file : segmentInfos.files(true)) {
                    if (oneFileDeleted == false && RemoteStoreRefreshListener.EXCLUDE_FILES.contains(file) == false) {
                        remoteSegmentStoreDirectory.deleteFile(file);
                        oneFileDeleted = true;
                        break;
                    }
                }
            }
            assertFalse(remoteStoreRefreshListener.isRemoteSegmentStoreInSync());
        }
    }

    public void testCleanupTriggeredWhenMapExceedsThreshold() throws IOException {
        int threshold = 10;
        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory = setupDirectoryWithThreshold(threshold);

        indexAndRefreshWithoutFlush(100);

        int mapSize = remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStoreSize();
        assertTrue("Map size should be bounded by threshold cleanup, but was: " + mapSize, mapSize < 100);
    }

    public void testCleanupNotTriggeredWhenThresholdDisabled() throws IOException {
        RemoteSegmentStoreDirectory remoteSegmentStoreDirectory = setupDirectoryWithThreshold(-1);
        int initialMapSize = remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStoreSize();

        indexAndRefreshWithoutFlush(100);

        int finalMapSize = remoteSegmentStoreDirectory.getSegmentsUploadedToRemoteStoreSize();
        assertTrue(
            "Map size should have grown with threshold disabled, initial=" + initialMapSize + " final=" + finalMapSize,
            finalMapSize > initialMapSize
        );
    }

    /**
     * Verifies that {@code cluster.remote_store.flush_on_uncommitted_segments.enabled=false} stops the listener from
     * publishing the accounting on a successful segments sync, not just the engine from consulting it. The positive
     * control -- that an enabled sync does publish -- is
     * {@link #testNonInternalEngineNoOpUncommittedSegmentBytesPublish()}, which runs the same path with the switch at
     * its enabled default.
     * <p>
     * Asserted on the publication call rather than on {@code shouldPeriodicallyFlush()}: the shard installs its own
     * internal {@link RemoteStoreRefreshListener} carrying the node's real settings, so a flush-decision assertion
     * would not isolate the listener under test.
     */
    public void testDisabledFlushOnUncommittedSegmentsSkipsPublish() throws Exception {
        setup(true, 3);
        Engine mockEngine = mock(Engine.class);
        EngineBackedIndexer delegatingIndexer = mock(EngineBackedIndexer.class, delegatesTo(indexShard.getIndexer()));
        doReturn(mockEngine).when(delegatingIndexer).getEngine();
        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();

        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        RemoteStoreRefreshListener listener = new RemoteStoreRefreshListener(
            spyShard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            tracker,
            flushOnUncommittedSegmentsRemoteStoreSettings(false)
        );
        try {
            indexDocs(10, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            // the sync itself still ran -- it publishes nothing and instead disarms the condition
            verify(mockEngine, never()).updateUncommittedSegmentBytes(any(), anyLong());
            verify(mockEngine, atLeastOnce()).clearUncommittedSegmentBytes();
        } finally {
            listener.drainRefreshes();
        }
    }

    /**
     * Verifies that turning {@code cluster.remote_store.flush_on_uncommitted_segments.enabled} off on a shard that was
     * already publishing stops further publications from the next sync onwards, and that turning it back on resumes
     * them. Covers the enabled -> disabled -> enabled cycle, which the steady-state tests on their own do not.
     */
    public void testFlushOnUncommittedSegmentsPublishFollowsClusterSwitch() throws Exception {
        setup(true, 3);
        Engine mockEngine = mock(Engine.class);
        EngineBackedIndexer delegatingIndexer = mock(EngineBackedIndexer.class, delegatesTo(indexShard.getIndexer()));
        doReturn(mockEngine).when(delegatingIndexer).getEngine();
        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();

        // start from the real default (disabled) and drive every flip through the cluster settings, so that the
        // RemoteStoreSettings value and the ClusterSettings view never disagree about the starting point
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        RemoteStoreSettings remoteStoreSettings = new RemoteStoreSettings(Settings.EMPTY, clusterSettings);
        assertFalse(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        RemoteStoreRefreshListener listener = new RemoteStoreRefreshListener(
            spyShard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            tracker,
            remoteStoreSettings
        );
        final AtomicInteger publishes = new AtomicInteger();
        doAnswer(invocation -> {
            publishes.incrementAndGet();
            return null;
        }).when(mockEngine).updateUncommittedSegmentBytes(any(), anyLong());
        final AtomicInteger disarms = new AtomicInteger();
        doAnswer(invocation -> {
            disarms.incrementAndGet();
            return null;
        }).when(mockEngine).clearUncommittedSegmentBytes();

        final AtomicInteger docId = new AtomicInteger(10);
        try {
            // enabled: a sync publishes
            clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), true)
                    .build()
            );
            assertTrue(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());
            assertBusy(() -> {
                indexDocs(docId.addAndGet(10), 1);
                indexShard.refresh("test");
                listener.afterRefresh(true);
                assertTrue("expected a publication while enabled", publishes.get() > 0);
            });

            // disabled on a live shard: no further publication, however many syncs run
            final int publishesAtDisable = publishes.get();
            final int disarmsAtDisable = disarms.get();
            clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), false)
                    .build()
            );
            assertFalse(remoteStoreSettings.isFlushOnUncommittedSegmentsEnabled());
            for (int i = 0; i < 3; i++) {
                indexDocs(docId.addAndGet(10), 1);
                indexShard.refresh("test");
                listener.afterRefresh(true);
            }
            assertEquals("no publication once the switch is off", publishesAtDisable, publishes.get());
            // the disable path does not merely stay silent, it actively discards the armed accounting
            assertTrue("expected the disabled syncs to disarm the condition", disarms.get() > disarmsAtDisable);

            // re-enabled: publications resume
            clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), true)
                    .build()
            );
            assertBusy(() -> {
                indexDocs(docId.addAndGet(10), 1);
                indexShard.refresh("test");
                listener.afterRefresh(true);
                assertTrue("expected publications to resume", publishes.get() > publishesAtDisable);
            });
        } finally {
            listener.drainRefreshes();
        }
    }

    /**
     * Verifies that a successful segments sync on a shard whose indexer is not an {@link EngineBackedIndexer}
     * (simulated by a delegating mock) skips the uncommitted-segment-bytes publication without breaking the sync:
     * the replication checkpoint is still published.
     */
    public void testNonEngineBackedIndexerSkipsUncommittedSegmentBytesPublish() throws Exception {
        setup(true, 3);
        Indexer delegatingIndexer = mock(Indexer.class, delegatesTo(indexShard.getIndexer()));
        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();

        SegmentReplicationCheckpointPublisher publisher = spy(SegmentReplicationCheckpointPublisher.EMPTY);
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        RemoteStoreRefreshListener listener = new RemoteStoreRefreshListener(
            spyShard,
            publisher,
            tracker,
            DefaultRemoteStoreSettings.INSTANCE
        );
        try {
            indexDocs(10, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            verify(publisher, atLeastOnce()).publish(any(), any());
        } finally {
            listener.drainRefreshes();
        }
    }

    /**
     * Verifies that on a shard whose {@link EngineBackedIndexer} wraps an engine other than {@code InternalEngine}
     * (simulated by a generic {@link Engine} mock), a successful segments sync dispatches the uncommitted-segment-bytes
     * publication uniformly through the {@link Engine} base type -- where it is a no-op -- without breaking the sync:
     * the base method is invoked and the replication checkpoint is still published.
     */
    public void testNonInternalEngineNoOpUncommittedSegmentBytesPublish() throws Exception {
        setup(true, 3);
        Engine mockEngine = mock(Engine.class);
        EngineBackedIndexer delegatingIndexer = mock(EngineBackedIndexer.class, delegatesTo(indexShard.getIndexer()));
        doReturn(mockEngine).when(delegatingIndexer).getEngine();
        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();

        SegmentReplicationCheckpointPublisher publisher = spy(SegmentReplicationCheckpointPublisher.EMPTY);
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        RemoteStoreRefreshListener listener = new RemoteStoreRefreshListener(
            spyShard,
            publisher,
            tracker,
            flushOnUncommittedSegmentsRemoteStoreSettings(true)
        );
        try {
            indexDocs(10, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            verify(mockEngine, atLeastOnce()).updateUncommittedSegmentBytes(any(), anyLong());
            verify(publisher, atLeastOnce()).publish(any(), any());
        } finally {
            listener.drainRefreshes();
        }
    }

    /**
     * Verifies the threshold precedence the listener resolves and stamps into the publication: the per-index
     * {@code index.remote_store.flush_on_uncommitted_segments.threshold_size} when the index sets it explicitly,
     * otherwise the cluster default, picked up live from the cluster settings on each publication.
     */
    public void testFlushOnUncommittedSegmentsThresholdPrecedence() throws Exception {
        setup(true, 3);
        Engine mockEngine = mock(Engine.class);
        EngineBackedIndexer delegatingIndexer = mock(EngineBackedIndexer.class, delegatesTo(indexShard.getIndexer()));
        doReturn(mockEngine).when(delegatingIndexer).getEngine();
        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();

        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        RemoteStoreSettings remoteStoreSettings = new RemoteStoreSettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), true)
                .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.getKey(), "128mb")
                .build(),
            clusterSettings
        );
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());
        RemoteStoreRefreshListener listener = new RemoteStoreRefreshListener(
            spyShard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            tracker,
            remoteStoreSettings
        );
        try {
            // the index sets no threshold, so the cluster value is stamped in
            indexDocs(10, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            verify(mockEngine, atLeastOnce()).updateUncommittedSegmentBytes(any(), eq(new ByteSizeValue(128, ByteSizeUnit.MB).getBytes()));

            // a cluster update is picked up by the next publication
            clusterSettings.applySettings(
                Settings.builder()
                    .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE.getKey(), "256mb")
                    .build()
            );
            indexDocs(20, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            verify(mockEngine, atLeastOnce()).updateUncommittedSegmentBytes(any(), eq(new ByteSizeValue(256, ByteSizeUnit.MB).getBytes()));

            // an explicit per-index threshold wins over the cluster value
            indexShard.indexSettings()
                .updateIndexMetadata(
                    IndexMetadata.builder(indexShard.indexSettings().getIndexMetadata())
                        .settings(
                            Settings.builder()
                                .put(indexShard.indexSettings().getSettings())
                                .put(IndexSettings.INDEX_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_THRESHOLD_SIZE_SETTING.getKey(), "64mb")
                        )
                        .build()
                );
            indexDocs(40, 1);
            indexShard.refresh("test");
            listener.afterRefresh(true);
            verify(mockEngine, atLeastOnce()).updateUncommittedSegmentBytes(any(), eq(new ByteSizeValue(64, ByteSizeUnit.MB).getBytes()));
        } finally {
            listener.drainRefreshes();
        }
    }

    /**
     * Remote store settings carrying only an explicit {@code cluster.remote_store.flush_on_uncommitted_segments.enabled}
     * value, needed because the switch is disabled by default and has no per-index counterpart to set it through.
     */
    private static RemoteStoreSettings flushOnUncommittedSegmentsRemoteStoreSettings(boolean enabled) {
        return new RemoteStoreSettings(
            Settings.builder()
                .put(RemoteStoreSettings.CLUSTER_REMOTE_STORE_FLUSH_ON_UNCOMMITTED_SEGMENTS_ENABLED.getKey(), enabled)
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    private RemoteSegmentStoreDirectory setupDirectoryWithThreshold(int threshold) throws IOException {
        indexShard = newStartedShard(
            true,
            Settings.builder()
                .put(IndexMetadata.SETTING_REMOTE_STORE_ENABLED, true)
                .put(IndexMetadata.SETTING_REMOTE_SEGMENT_STORE_REPOSITORY, "temp-fs")
                .put(IndexMetadata.SETTING_REMOTE_TRANSLOG_STORE_REPOSITORY, "temp-fs")
                .put(SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
                .build(),
            new EngineBackedIndexerFactory(new InternalEngineFactory())
        );

        indexDocs(1, 3);
        indexShard.refresh("test");

        clusterService = ClusterServiceUtils.createClusterService(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            threadPool
        );
        remoteStoreStatsTrackerFactory = new RemoteStoreStatsTrackerFactory(clusterService, Settings.EMPTY);
        remoteStoreStatsTrackerFactory.afterIndexShardCreated(indexShard);
        RemoteSegmentTransferTracker tracker = remoteStoreStatsTrackerFactory.getRemoteSegmentTransferTracker(indexShard.shardId());

        RemoteStoreSettings mockSettings = mock(RemoteStoreSettings.class);
        when(mockSettings.getUploadedSegmentsCleanupThreshold()).thenReturn(threshold);
        when(mockSettings.getMinRemoteSegmentMetadataFiles()).thenReturn(10);
        when(mockSettings.getClusterRemoteSegmentTransferTimeout()).thenReturn(TimeValue.timeValueMinutes(30));

        IndexShard spyShard = spy(indexShard);
        when(spyShard.getRemoteStoreSettings()).thenReturn(mockSettings);

        remoteStoreRefreshListener = new RemoteStoreRefreshListener(
            spyShard,
            SegmentReplicationCheckpointPublisher.EMPTY,
            tracker,
            mockSettings
        );

        return (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) indexShard.remoteStore().directory()).getDelegate())
            .getDelegate();
    }

    public void testFirstRefreshRecordsUpdatedLocalCheckpointInMetadata() throws Exception {
        setup(true, 3);
        RemoteSegmentStoreDirectory remoteDirectory = (RemoteSegmentStoreDirectory) ((FilterDirectory) ((FilterDirectory) indexShard
            .remoteStore()
            .directory()).getDelegate()).getDelegate();
        RemoteSegmentMetadata latestMetadata = remoteDirectory.readLatestMetadataFile();
        assertNotNull(latestMetadata);
        SegmentInfos infos = indexShard.store().buildSegmentInfos(latestMetadata.getSegmentInfosBytes(), latestMetadata.getGeneration());
        assertEquals("2", infos.getUserData().get(SequenceNumbers.LOCAL_CHECKPOINT_KEY));
        assertEquals("2", infos.getUserData().get(SequenceNumbers.MAX_SEQ_NO));
    }

    public void testOverlappingRefreshDuringUploadDoesNotAdvanceMetadataLocalCheckpoint() throws Exception {
        setup(true, 3);
        assertEquals(2L, indexShard.getIndexer().lastRefreshedCheckpoint());

        CountDownLatch uploadPaused = new CountDownLatch(1);
        CountDownLatch allowUploadToFinish = new CountDownLatch(1);
        AtomicReference<Map<String, String>> uploadedUserData = new AtomicReference<>();

        IndexShard spyShard = spy(indexShard);
        // Pause after catalogSnapshot (seqNos 0..2) has been captured and before uploadNewSegments/uploadMetadata run.
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            uploadPaused.countDown();
            assertTrue("Timed out waiting to resume upload", allowUploadToFinish.await(30, TimeUnit.SECONDS));
            return result;
        }).when(spyShard).computeReplicationCheckpoint(any(CatalogSnapshot.class));
        doAnswer(invocation -> {
            org.opensearch.common.CheckedFunction<CatalogSnapshot, byte[], IOException> realSerializer = indexShard
                .catalogSnapshotToRemoteMetadataSerializer();
            return (org.opensearch.common.CheckedFunction<CatalogSnapshot, byte[], IOException>) snapshot -> {
                uploadedUserData.set(new HashMap<>(snapshot.getUserData()));
                return realSerializer.apply(snapshot);
            };
        }).when(spyShard).catalogSnapshotToRemoteMetadataSerializer();

        RemoteStoreRefreshListener listener = newRefreshListenerFor(spyShard);
        Thread uploadThread = new Thread(() -> {
            try {
                listener.afterRefresh(true);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        try {
            uploadThread.start();
            assertTrue("Timed out waiting for upload to reach metadata phase", uploadPaused.await(30, TimeUnit.SECONDS));

            // While the older upload (segments for seqNos 0..2) is in flight, acknowledge doc seqNo=3 and refresh.
            indexDocs(4, 1);
            indexShard.refresh("overlapping_refresh");
            assertEquals(3L, indexShard.getIndexer().lastRefreshedCheckpoint());
            assertEquals(3L, indexShard.getIndexer().currentOngoingRefreshCheckpoint());

            // Resume the older upload and verify its metadata records checkpoint 2 (matching its segments), not 3.
            allowUploadToFinish.countDown();
            uploadThread.join(30_000);
            assertFalse("Upload thread did not finish", uploadThread.isAlive());

            assertNotNull("Expected metadata upload to occur", uploadedUserData.get());
            assertEquals("2", uploadedUserData.get().get(SequenceNumbers.LOCAL_CHECKPOINT_KEY));
            assertEquals("2", uploadedUserData.get().get(SequenceNumbers.MAX_SEQ_NO));
        } finally {
            allowUploadToFinish.countDown();
            uploadThread.join(10_000);
            listener.drainRefreshes();
        }
    }

    public void testRetryUploadIgnoresPendingCheckpointFromOverlappingRefresh() throws Exception {
        setup(true, 3);
        assertEquals(2L, indexShard.getIndexer().lastRefreshedCheckpoint());

        AtomicReference<Map<String, String>> uploadedUserData = new AtomicReference<>();
        // Simulate a newer refresh having entered beforeRefresh() (advancing currentOngoingRefreshCheckpoint to 3)
        // before publishing its segments while a retry of the previous refresh (lastRefreshedCheckpoint=2) runs.
        Indexer delegatingIndexer = mock(Indexer.class, delegatesTo(indexShard.getIndexer()));
        doReturn(2L).when(delegatingIndexer).lastRefreshedCheckpoint();
        doReturn(3L).when(delegatingIndexer).currentOngoingRefreshCheckpoint();

        IndexShard spyShard = spy(indexShard);
        doReturn(delegatingIndexer).when(spyShard).getIndexer();
        doAnswer(invocation -> {
            org.opensearch.common.CheckedFunction<CatalogSnapshot, byte[], IOException> realSerializer = indexShard
                .catalogSnapshotToRemoteMetadataSerializer();
            return (org.opensearch.common.CheckedFunction<CatalogSnapshot, byte[], IOException>) snapshot -> {
                uploadedUserData.set(new HashMap<>(snapshot.getUserData()));
                return realSerializer.apply(snapshot);
            };
        }).when(spyShard).catalogSnapshotToRemoteMetadataSerializer();

        RemoteStoreRefreshListener listener = newRefreshListenerFor(spyShard);
        try {
            assertTrue(listener.performAfterRefreshWithPermit(true, true));
            assertNotNull("Expected metadata upload to occur", uploadedUserData.get());
            assertEquals("2", uploadedUserData.get().get(SequenceNumbers.LOCAL_CHECKPOINT_KEY));
            assertEquals("2", uploadedUserData.get().get(SequenceNumbers.MAX_SEQ_NO));
        } finally {
            listener.drainRefreshes();
        }
    }

    private void indexAndRefreshWithoutFlush(int iterations) throws IOException {
        for (int i = 0; i < iterations; i++) {
            indexDocs(10 + (i * 5), 5);
            indexShard.refresh("test");
            remoteStoreRefreshListener.afterRefresh(true);
        }
    }

}
