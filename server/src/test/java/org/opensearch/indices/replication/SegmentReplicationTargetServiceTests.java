/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.replication;

import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.Version;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.CancellableThreads;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IndexService;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.NRTReplicationEngineFactory;
import org.opensearch.index.engine.exec.EngineBackedIndexerFactory;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.index.replication.TestReplicationSource;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexShardTestCase;
import org.opensearch.index.shard.ShardNotFoundException;
import org.opensearch.index.store.StoreFileMetadata;
import org.opensearch.indices.IndicesService;
import org.opensearch.indices.recovery.ForceSyncRequest;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.replication.checkpoint.MergedSegmentCheckpoint;
import org.opensearch.indices.replication.checkpoint.ReplicationCheckpoint;
import org.opensearch.indices.replication.common.CopyState;
import org.opensearch.indices.replication.common.ReplicationCollection;
import org.opensearch.indices.replication.common.ReplicationFailedException;
import org.opensearch.indices.replication.common.ReplicationLuceneIndex;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.node.remotestore.RemoteStoreNodeAttribute;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.junit.annotations.TestLogging;
import org.opensearch.test.transport.CapturingTransport;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.ActionNotFoundTransportException;
import org.opensearch.transport.ConnectTransportException;
import org.opensearch.transport.EmptyTransportResponseHandler;
import org.opensearch.transport.NodeDisconnectedException;
import org.opensearch.transport.NodeNotConnectedException;
import org.opensearch.transport.ReceiveTimeoutTransportException;
import org.opensearch.transport.RemoteTransportException;
import org.opensearch.transport.SendRequestTransportException;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportService;
import org.junit.Assert;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.opensearch.index.seqno.SequenceNumbers.NO_OPS_PERFORMED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class SegmentReplicationTargetServiceTests extends IndexShardTestCase {

    private IndexShard replicaShard;
    private IndexShard primaryShard;
    private ReplicationCheckpoint checkpoint;
    private SegmentReplicationTargetService sut;
    private ReplicationCheckpoint aheadCheckpoint;

    private ReplicationCheckpoint newPrimaryCheckpoint;

    private TransportService transportService;
    private TestThreadPool testThreadPool;
    private DiscoveryNode localNode;

    private IndicesService indicesService;

    private SegmentReplicationState state;
    private ReplicationCheckpoint initialCheckpoint;

    private static final long TRANSPORT_TIMEOUT = 30000;// 30sec

    @Override
    public void setUp() throws Exception {
        super.setUp();
        final Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put("node.name", SegmentReplicationTargetServiceTests.class.getSimpleName())
            .build();
        primaryShard = newStartedShard(true, settings);
        String primaryCodec = primaryShard.getLatestReplicationCheckpoint().getCodec();
        replicaShard = newShard(false, settings, new EngineBackedIndexerFactory(new NRTReplicationEngineFactory()));
        recoverReplica(replicaShard, primaryShard, true, getReplicationFunc(replicaShard));
        checkpoint = new ReplicationCheckpoint(
            replicaShard.shardId(),
            0L,
            0L,
            0L,
            replicaShard.getLatestReplicationCheckpoint().getCodec()
        );

        testThreadPool = new TestThreadPool("test", Settings.EMPTY);
        localNode = new DiscoveryNode("local", buildNewFakeTransportAddress(), Version.CURRENT);
        CapturingTransport transport = new CapturingTransport();
        transportService = transport.createTransportService(
            Settings.EMPTY,
            testThreadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> localNode,
            null,
            Collections.emptySet(),
            NoopTracer.INSTANCE
        );
        transportService.start();
        transportService.acceptIncomingRequests();

        indicesService = mock(IndicesService.class);
        ClusterService clusterService = mock(ClusterService.class);
        ClusterState clusterState = mock(ClusterState.class);
        RoutingTable mockRoutingTable = mock(RoutingTable.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.routingTable()).thenReturn(mockRoutingTable);
        when(mockRoutingTable.shardRoutingTable(any())).thenReturn(primaryShard.getReplicationGroup().getRoutingTable());

        when(clusterState.nodes()).thenReturn(DiscoveryNodes.builder().add(localNode).build());

        sut = prepareForReplication(primaryShard, replicaShard, transportService, indicesService, clusterService);
        initialCheckpoint = primaryShard.getLatestReplicationCheckpoint();
        aheadCheckpoint = new ReplicationCheckpoint(
            initialCheckpoint.getShardId(),
            initialCheckpoint.getPrimaryTerm(),
            initialCheckpoint.getSegmentsGen(),
            initialCheckpoint.getSegmentInfosVersion() + 1,
            primaryCodec
        );
        newPrimaryCheckpoint = new ReplicationCheckpoint(
            initialCheckpoint.getShardId(),
            initialCheckpoint.getPrimaryTerm() + 1,
            initialCheckpoint.getSegmentsGen(),
            initialCheckpoint.getSegmentInfosVersion() + 1,
            primaryCodec
        );

        state = new SegmentReplicationState(
            replicaShard.routingEntry(),
            new ReplicationLuceneIndex(),
            0L,
            "",
            new DiscoveryNode("local", buildNewFakeTransportAddress(), Version.CURRENT)
        );
    }

    @Override
    public void tearDown() throws Exception {
        closeShards(primaryShard, replicaShard);
        ThreadPool.terminate(testThreadPool, 30, TimeUnit.SECONDS);
        testThreadPool = null;
        super.tearDown();
    }

    public void testsSuccessfulReplication_listenerCompletes() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        sut.startReplication(
            replicaShard,
            primaryShard.getLatestReplicationCheckpoint(),
            new SegmentReplicationTargetService.SegmentReplicationListener() {
                @Override
                public void onReplicationDone(SegmentReplicationState state) {
                    assertEquals(SegmentReplicationState.Stage.DONE, state.getStage());
                    latch.countDown();
                }

                @Override
                public void onReplicationFailure(SegmentReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    logger.error("Unexpected error", e);
                    Assert.fail("Test should succeed");
                }
            }
        );
        latch.await(2, TimeUnit.SECONDS);
        assertEquals(0, latch.getCount());
    }

    public void testsSuccessfulMergeSegmentReplication_listenerCompletes() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        ReplicationCheckpoint replicationCheckpoint = primaryShard.getLatestReplicationCheckpoint();
        sut.startMergedSegmentReplication(
            replicaShard,
            new MergedSegmentCheckpoint(
                replicationCheckpoint.getShardId(),
                replicationCheckpoint.getPrimaryTerm(),
                replicationCheckpoint.getSegmentInfosVersion(),
                replicationCheckpoint.getLength(),
                replicationCheckpoint.getCodec(),
                replicationCheckpoint.getMetadataMap(),
                "mock"
            ),
            new SegmentReplicationTargetService.SegmentReplicationListener() {
                @Override
                public void onReplicationDone(SegmentReplicationState state) {
                    assertEquals(SegmentReplicationState.Stage.DONE, state.getStage());
                    latch.countDown();
                }

                @Override
                public void onReplicationFailure(SegmentReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    logger.error("Unexpected error", e);
                    Assert.fail("Test should succeed");
                }
            }
        );
        latch.await(2, TimeUnit.SECONDS);
        assertEquals(0, latch.getCount());
    }

    public void testReplicationFails() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        final OpenSearchException expectedError = new OpenSearchException("Fail");
        SegmentReplicationSource source = new TestReplicationSource() {

            @Override
            public void getCheckpointMetadata(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                ActionListener<CheckpointInfoResponse> listener
            ) {
                listener.onFailure(expectedError);
            }

            @Override
            public void getSegmentFiles(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                List<StoreFileMetadata> filesToFetch,
                IndexShard indexShard,
                BiConsumer<String, Long> fileProgressTracker,
                ActionListener<GetSegmentFilesResponse> listener
            ) {
                Assert.fail("Should not be called");
            }
        };
        final SegmentReplicationTarget target = new SegmentReplicationTarget(
            replicaShard,
            primaryShard.getLatestReplicationCheckpoint(),
            source,
            new SegmentReplicationTargetService.SegmentReplicationListener() {
                @Override
                public void onReplicationDone(SegmentReplicationState state) {
                    Assert.fail();
                }

                @Override
                public void onReplicationFailure(SegmentReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    // failures leave state object in last entered stage.
                    assertEquals(SegmentReplicationState.Stage.GET_CHECKPOINT_INFO, state.getStage());
                    assertEquals(expectedError, e.getCause());
                    latch.countDown();
                }
            }
        );
        sut.startReplication(target);
        latch.await(2, TimeUnit.SECONDS);
        assertEquals(0, latch.getCount());
    }

    public void testAlreadyOnNewCheckpoint() {
        SegmentReplicationTargetService spy = spy(sut);
        spy.onNewCheckpoint(replicaShard.getLatestReplicationCheckpoint(), replicaShard);
        verify(spy, times(0)).startReplication(any(), any(), any());
        verify(spy, times(1)).updateVisibleCheckpoint(NO_OPS_PERFORMED, replicaShard);
    }

    @TestLogging(reason = "Getting trace logs from replication package", value = "org.opensearch.indices.replication:TRACE")
    public void testShardAlreadyReplicating() throws InterruptedException {
        // in this case shard is already replicating and we receive an ahead checkpoint with same pterm.
        // ongoing replication is not cancelled and new one does not start.
        CountDownLatch blockGetCheckpointMetadata = new CountDownLatch(1);
        CountDownLatch continueGetCheckpointMetadata = new CountDownLatch(1);
        CountDownLatch replicationCompleteLatch = new CountDownLatch(1);
        SegmentReplicationSource source = new TestReplicationSource() {
            @Override
            public void getCheckpointMetadata(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                ActionListener<CheckpointInfoResponse> listener
            ) {
                try {
                    blockGetCheckpointMetadata.countDown();
                    continueGetCheckpointMetadata.await();
                    try (final CopyState copyState = new CopyState(primaryShard)) {
                        listener.onResponse(
                            new CheckpointInfoResponse(copyState.getCheckpoint(), copyState.getMetadataMap(), copyState.getInfosBytes())
                        );
                    }
                } catch (InterruptedException | IOException e) {
                    throw new RuntimeException(e);
                }
            }

            @Override
            public void getSegmentFiles(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                List<StoreFileMetadata> filesToFetch,
                IndexShard indexShard,
                BiConsumer<String, Long> fileProgressTracker,
                ActionListener<GetSegmentFilesResponse> listener
            ) {
                listener.onResponse(new GetSegmentFilesResponse(Collections.emptyList()));
            }
        };
        final SegmentReplicationTarget target = spy(
            new SegmentReplicationTarget(
                replicaShard,
                initialCheckpoint,
                source,
                new SegmentReplicationTargetService.SegmentReplicationListener() {
                    @Override
                    public void onReplicationDone(SegmentReplicationState state) {
                        replicationCompleteLatch.countDown();
                    }

                    @Override
                    public void onReplicationFailure(
                        SegmentReplicationState state,
                        ReplicationFailedException e,
                        boolean sendShardFailure
                    ) {
                        Assert.fail("Replication should not fail");
                    }
                }
            )
        );

        final SegmentReplicationTargetService spy = spy(sut);
        // Start first round of segment replication.
        spy.startReplication(target);
        // wait until we are at getCheckpointMetadata stage
        blockGetCheckpointMetadata.await(5, TimeUnit.MINUTES);

        // try and insert a new target directly - it should fail immediately and alert listener
        spy.startReplication(
            new SegmentReplicationTarget(
                replicaShard,
                aheadCheckpoint,
                source,
                new SegmentReplicationTargetService.SegmentReplicationListener() {
                    @Override
                    public void onReplicationDone(SegmentReplicationState state) {
                        Assert.fail("Should not succeed");
                    }

                    @Override
                    public void onReplicationFailure(
                        SegmentReplicationState state,
                        ReplicationFailedException e,
                        boolean sendShardFailure
                    ) {
                        assertFalse(sendShardFailure);
                        assertEquals("Shard " + replicaShard.shardId() + " is already replicating", e.getMessage());
                    }
                }
            )
        );

        // Start second round of segment replication through onNewCheckpoint, this should fail to start as first round is still in-progress
        // aheadCheckpoint is of same pterm but higher version
        assertTrue(replicaShard.shouldProcessCheckpoint(aheadCheckpoint));
        spy.onNewCheckpoint(aheadCheckpoint, replicaShard);
        verify(spy, times(0)).processLatestReceivedCheckpoint(eq(replicaShard), any());
        // start replication is not invoked with aheadCheckpoint
        verify(spy, times(0)).startReplication(
            eq(replicaShard),
            eq(aheadCheckpoint),
            any(SegmentReplicationTargetService.SegmentReplicationListener.class)
        );
        continueGetCheckpointMetadata.countDown();
        replicationCompleteLatch.await(5, TimeUnit.MINUTES);
    }

    public void testShardAlreadyReplicating_HigherPrimaryTermReceived() throws InterruptedException {
        // Create a spy of Target Service so that we can verify invocation of startReplication call with specific checkpoint on it.
        SegmentReplicationTargetService serviceSpy = spy(sut);
        doNothing().when(serviceSpy).updateVisibleCheckpoint(anyLong(), any());
        // skip post replication actions so we can assert execution counts. This will continue to process bc replica's pterm is not advanced
        // post replication.
        doReturn(true).when(serviceSpy).processLatestReceivedCheckpoint(any(), any());
        doReturn(true).when(serviceSpy).processLatestReceivedCheckpoint(any(), any(), anyBoolean());
        // Create a Mockito spy of target to stub response of few method calls.

        CountDownLatch latch = new CountDownLatch(1);
        SegmentReplicationSource source = new TestReplicationSource() {

            ActionListener<CheckpointInfoResponse> listener;

            @Override
            public void getCheckpointMetadata(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                ActionListener<CheckpointInfoResponse> listener
            ) {
                // set the listener, we will only fail it once we cancel the source.
                this.listener = listener;
                latch.countDown();
                // do not resolve this listener yet, wait for cancel to hit.
            }

            @Override
            public void getSegmentFiles(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                List<StoreFileMetadata> filesToFetch,
                IndexShard indexShard,
                BiConsumer<String, Long> fileProgressTracker,
                ActionListener<GetSegmentFilesResponse> listener
            ) {
                Assert.fail("Unreachable");
            }

            @Override
            public void cancel() {
                // simulate listener resolving, but only after we have issued a cancel from beforeIndexShardClosed .
                final RuntimeException exception = new CancellableThreads.ExecutionCancelledException("retryable action was cancelled");
                listener.onFailure(exception);
            }
        };

        final ReplicationCheckpoint updatedCheckpoint = new ReplicationCheckpoint(
            initialCheckpoint.getShardId(),
            initialCheckpoint.getPrimaryTerm(),
            initialCheckpoint.getSegmentsGen(),
            initialCheckpoint.getSegmentInfosVersion() + 1,
            primaryShard.getDefaultCodecName()
        );

        final SegmentReplicationTarget targetSpy = spy(
            new SegmentReplicationTarget(
                replicaShard,
                updatedCheckpoint,
                source,
                mock(SegmentReplicationTargetService.SegmentReplicationListener.class)
            )
        );

        // start replication. This adds the target to on-ongoing replication collection
        serviceSpy.startReplication(targetSpy);

        // wait until we get to getCheckpoint step.
        latch.await();

        // new checkpoint arrives with higher pterm.
        serviceSpy.onNewCheckpoint(newPrimaryCheckpoint, replicaShard);

        // ensure the old target is cancelled. and new iteration kicks off.
        verify(targetSpy, times(1)).cancel("Cancelling stuck target after new primary");
        verify(serviceSpy, times(1)).startReplication(eq(replicaShard), any(), anyBoolean(), any());
    }

    public void testMergedSegmentReplicating_HigherPrimaryTermReceived() throws IOException {
        SegmentReplicationTargetService serviceSpy = spy(sut);
        SegmentReplicationSource source = new TestReplicationSource() {
            @Override
            public void getCheckpointMetadata(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                ActionListener<CheckpointInfoResponse> listener
            ) {}

            @Override
            public void getSegmentFiles(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                List<StoreFileMetadata> filesToFetch,
                IndexShard indexShard,
                BiConsumer<String, Long> fileProgressTracker,
                ActionListener<GetSegmentFilesResponse> listener
            ) {
                Assert.fail("Unreachable");
            }
        };
        final MergedSegmentReplicationTarget targetSpy = spy(
            new MergedSegmentReplicationTarget(
                replicaShard,
                checkpoint,
                source,
                mock(SegmentReplicationTargetService.SegmentReplicationListener.class)
            )
        );
        doReturn(List.of(targetSpy)).when(serviceSpy).getMergedSegmentReplicationTarget(any());
        serviceSpy.onNewMergedSegmentCheckpoint(mockMergedSegmentCheckpoint(newPrimaryCheckpoint), replicaShard);
        // ensure the old target is cancelled. and new iteration kicks off.
        verify(targetSpy, times(1)).cancel("Cancelling stuck merged segment target after new primary");
        verify(serviceSpy, times(1)).startMergedSegmentReplication(eq(replicaShard), any(), any());
    }

    public void testMergedSegmentReplicating_MergedSegmentAlreadyExist() throws IOException {
        SegmentReplicationTargetService serviceSpy = spy(sut);
        SegmentReplicationSource source = new TestReplicationSource() {
            @Override
            public void getCheckpointMetadata(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                ActionListener<CheckpointInfoResponse> listener
            ) {}

            @Override
            public void getSegmentFiles(
                long replicationId,
                ReplicationCheckpoint checkpoint,
                List<StoreFileMetadata> filesToFetch,
                IndexShard indexShard,
                BiConsumer<String, Long> fileProgressTracker,
                ActionListener<GetSegmentFilesResponse> listener
            ) {
                Assert.fail("Unreachable");
            }
        };
        MergedSegmentCheckpoint mergedSegmentCheckpoint = mockMergedSegmentCheckpoint(checkpoint);
        final MergedSegmentReplicationTarget targetSpy = spy(
            new MergedSegmentReplicationTarget(
                replicaShard,
                mergedSegmentCheckpoint,
                source,
                mock(SegmentReplicationTargetService.SegmentReplicationListener.class)
            )
        );
        doReturn(List.of(targetSpy)).when(serviceSpy).getMergedSegmentReplicationTarget(any());
        // already exist
        serviceSpy.onNewMergedSegmentCheckpoint(mergedSegmentCheckpoint, replicaShard);
        verify(serviceSpy, times(0)).startMergedSegmentReplication(eq(replicaShard), any(), any());

        // new merged segment
        serviceSpy.onNewMergedSegmentCheckpoint(mockMergedSegmentCheckpoint(newPrimaryCheckpoint), replicaShard);
        verify(serviceSpy, times(1)).startMergedSegmentReplication(eq(replicaShard), any(), any());
    }

    public void testNewCheckpointBehindCurrentCheckpoint() {
        SegmentReplicationTargetService spy = spy(sut);
        spy.onNewCheckpoint(checkpoint, replicaShard);
        verify(spy, times(0)).startReplication(any(), any(), any());
    }

    public void testNewMergedSegmentCheckpointBehindCurrentCheckpoint() throws IOException {
        SegmentReplicationTargetService spy = spy(sut);
        ReplicationCheckpoint oldCheckpoint = new ReplicationCheckpoint(
            replicaShard.shardId(),
            replicaShard.getOperationPrimaryTerm() - 1,
            0L,
            0L,
            replicaShard.getLatestReplicationCheckpoint().getCodec()
        );
        spy.onNewMergedSegmentCheckpoint(oldCheckpoint, replicaShard);
        verify(spy, times(0)).startReplication(any(), any(), any());
    }

    public void testShardNotStarted() throws IOException {
        SegmentReplicationTargetService spy = spy(sut);
        IndexShard shard = newShard(false);
        spy.onNewCheckpoint(checkpoint, shard);
        verify(spy, times(0)).startReplication(any(), any(), any());

        spy.onNewMergedSegmentCheckpoint(checkpoint, shard);
        verify(spy, times(0)).startMergedSegmentReplication(any(), any(), any());
        closeShards(shard);
    }

    /**
     * here we are starting a new shard in PrimaryMode and testing that we don't process a checkpoint on shard when it is in PrimaryMode.
     */
    public void testRejectCheckpointOnShardPrimaryMode() throws IOException {
        SegmentReplicationTargetService spy = spy(sut);

        // Starting a new shard in PrimaryMode.
        IndexShard primaryShard = newStartedShard(true);
        IndexShard spyShard = spy(primaryShard);
        spy.onNewCheckpoint(aheadCheckpoint, spyShard);

        // Verify that checkpoint is not processed as shard is in PrimaryMode.
        verify(spy, times(0)).startReplication(any(), any(), any());

        spy.onNewMergedSegmentCheckpoint(aheadCheckpoint, spyShard);
        verify(spy, times(0)).startMergedSegmentReplication(any(), any(), any());

        closeShards(primaryShard);
    }

    public void testAfterIndexShardStartedDoesNothingForDocrepIndex() throws IOException {
        SegmentReplicationTargetService spy = spy(sut);
        final IndexShard indexShard = newStartedShard();
        spy.afterIndexShardStarted(indexShard);
        verify(spy, times(0)).processLatestReceivedCheckpoint(eq(replicaShard), any());
        closeShards(indexShard);
    }

    public void testAfterIndexShardStartedProcessesLatestReceivedCheckpoint() {
        sut.updateLatestReceivedCheckpoint(aheadCheckpoint, replicaShard);
        SegmentReplicationTargetService spy = spy(sut);
        doNothing().when(spy).onNewCheckpoint(any(), any());
        spy.afterIndexShardStarted(replicaShard);
        verify(spy, times(1)).processLatestReceivedCheckpoint(eq(replicaShard), any());
    }

    public void testStartReplicationListenerSuccess() throws InterruptedException {
        sut.updateLatestReceivedCheckpoint(aheadCheckpoint, replicaShard);
        SegmentReplicationTargetService spy = spy(sut);
        // Model the replica's achieved checkpoint. A successful round advances it to the checkpoint it targeted, so
        // the done-handler observes the replica has caught up and does not retrigger another round.
        IndexShard spyReplicaShard = spy(replicaShard);
        AtomicReference<ReplicationCheckpoint> achieved = new AtomicReference<>(replicaShard.getLatestReplicationCheckpoint());
        doAnswer(i -> achieved.get()).when(spyReplicaShard).getLatestReplicationCheckpoint();
        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(i -> {
            achieved.set(i.getArgument(1));
            ((SegmentReplicationTargetService.SegmentReplicationListener) i.getArgument(3)).onReplicationDone(state);
            latch.countDown();
            return null;
        }).when(spy).startReplication(any(), any(), anyBoolean(), any());
        doNothing().when(spy).updateVisibleCheckpoint(eq(0L), any());
        spy.afterIndexShardStarted(spyReplicaShard);

        latch.await(2, TimeUnit.SECONDS);
        verify(spy, (atLeastOnce())).updateVisibleCheckpoint(eq(0L), eq(spyReplicaShard));
        // Only the initial entry from afterIndexShardStarted; the done-handler must not retrigger since the replica
        // caught up to the targeted checkpoint.
        verify(spy, times(1)).processLatestReceivedCheckpoint(any(), any());
    }

    /**
     * Regression test for the scenario described in #20550 / #20551. After a failed round is retried, the retry may
     * finalize against a stale metadata checkpoint returned by the primary, leaving the replica behind the checkpoint
     * it was asked to sync to. The done-handler must detect that the replica is still behind the primary's latest
     * known checkpoint - by comparing against the replica's achieved checkpoint, not the checkpoint the round targeted -
     * and trigger another round so the replica eventually catches up. Here the first round finalizes without advancing
     * the replica's checkpoint (stale sync); the second round advances it, after which no further round is triggered.
     */
    public void testStartReplicationRetriggersWhenReplicaSyncedToStaleCheckpoint() throws InterruptedException {
        sut.updateLatestReceivedCheckpoint(aheadCheckpoint, replicaShard);
        SegmentReplicationTargetService spy = spy(sut);
        IndexShard spyReplicaShard = spy(replicaShard);
        AtomicReference<ReplicationCheckpoint> achieved = new AtomicReference<>(replicaShard.getLatestReplicationCheckpoint());
        doAnswer(i -> achieved.get()).when(spyReplicaShard).getLatestReplicationCheckpoint();
        AtomicInteger rounds = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(2);
        doAnswer(i -> {
            // First round finalizes against a stale checkpoint and does NOT advance the replica. The second
            // (retriggered) round successfully advances the replica to the checkpoint it was asked to sync to.
            if (rounds.incrementAndGet() >= 2) {
                achieved.set(i.getArgument(1));
            }
            ((SegmentReplicationTargetService.SegmentReplicationListener) i.getArgument(3)).onReplicationDone(state);
            latch.countDown();
            return null;
        }).when(spy).startReplication(any(), any(), anyBoolean(), any());
        doNothing().when(spy).updateVisibleCheckpoint(eq(0L), any());
        spy.afterIndexShardStarted(spyReplicaShard);

        assertTrue("expected the replica to be retriggered until it caught up", latch.await(5, TimeUnit.SECONDS));
        // Two rounds: the initial stale round plus the retriggered catch-up round.
        verify(spy, times(2)).startReplication(eq(spyReplicaShard), any(), anyBoolean(), any());
        // processLatestReceivedCheckpoint: once from afterIndexShardStarted and once from the done-handler after the
        // first (stale) round. The second round catches up, so the done-handler does not retrigger again.
        verify(spy, org.mockito.Mockito.atLeast(2)).processLatestReceivedCheckpoint(any(), any());
    }

    public void testStartReplicationListenerFailure() throws InterruptedException {
        sut.updateLatestReceivedCheckpoint(aheadCheckpoint, replicaShard);
        SegmentReplicationTargetService spy = spy(sut);
        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(i -> {
            ((SegmentReplicationTargetService.SegmentReplicationListener) i.getArgument(2)).onReplicationFailure(
                state,
                new ReplicationFailedException(replicaShard, null),
                false
            );
            latch.countDown();
            return null;
        }).when(spy).startReplication(any(), any(), any());
        doNothing().when(spy).updateVisibleCheckpoint(eq(0L), any());
        spy.afterIndexShardStarted(replicaShard);

        latch.await(2, TimeUnit.SECONDS);
        verify(spy, (never())).updateVisibleCheckpoint(eq(0L), eq(replicaShard));
    }

    public void testDoNotProcessLatestCheckpointIfCheckpointIsBehind() {
        SegmentReplicationTargetService service = spy(sut);
        doReturn(mock(SegmentReplicationTarget.class)).when(service).startReplication(any(), any(), any());
        ReplicationCheckpoint checkpoint = replicaShard.getLatestReplicationCheckpoint();
        service.updateLatestReceivedCheckpoint(checkpoint, replicaShard);
        service.processLatestReceivedCheckpoint(replicaShard, null);
        verify(service, times(0)).startReplication(eq(replicaShard), eq(checkpoint), any());
    }

    public void testProcessLatestCheckpointIfCheckpointAhead() {
        SegmentReplicationTargetService service = spy(sut);
        doReturn(mock(SegmentReplicationTarget.class)).when(service).startReplication(any(), any(), any());
        doReturn(mock(SegmentReplicationTarget.class)).when(service).startReplication(any(), any(), anyBoolean(), any());
        service.updateLatestReceivedCheckpoint(aheadCheckpoint, replicaShard);
        service.processLatestReceivedCheckpoint(replicaShard, null);
        verify(service, times(1)).startReplication(eq(replicaShard), eq(aheadCheckpoint), anyBoolean(), any());
    }

    public void testOnNewCheckpointInvokedOnClosedShardDoesNothing() throws IOException {
        closeShards(replicaShard);
        SegmentReplicationTargetService spy = spy(sut);
        spy.onNewCheckpoint(aheadCheckpoint, replicaShard);
        verify(spy, times(0)).updateLatestReceivedCheckpoint(any(), any());

        spy.onNewMergedSegmentCheckpoint(aheadCheckpoint, replicaShard);
        verify(spy, times(0)).updateLatestReceivedCheckpoint(any(), any());
    }

    public void testBeforeIndexShardClosed_DoesNothingForDocRepIndex() throws IOException {
        final SegmentReplicationSourceFactory sourceFactory = mock(SegmentReplicationSourceFactory.class);
        final IndicesService indicesService = mock(IndicesService.class);
        final ClusterService clusterService = mock(ClusterService.class);
        final ReplicationCollection<SegmentReplicationTarget> ongoingReplications = mock(ReplicationCollection.class);
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            threadPool,
            new RecoverySettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)),
            mock(TransportService.class),
            sourceFactory,
            indicesService,
            clusterService,
            ongoingReplications
        );
        final Settings settings = Settings.builder().put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.DOCUMENT).build();
        IndexShard shard = newStartedShard(false, settings);
        targetService.beforeIndexShardClosed(shard.shardId(), shard, shard.indexSettings().getSettings());
        verifyNoInteractions(ongoingReplications);
        closeShards(shard);
    }

    public void testAfterIndexShardClosed_CancelsReplicationStartedWhileClosing() throws Exception {
        final Settings indexSettings = replicaShard.indexSettings().getSettings();
        sut.beforeIndexShardClosed(replicaShard.shardId(), replicaShard, indexSettings);
        // a round registers after the cancel above and before the shard is closed, and its source never answers
        final SegmentReplicationTarget target = new SegmentReplicationTarget(
            replicaShard,
            primaryShard.getLatestReplicationCheckpoint(),
            mock(SegmentReplicationSource.class),
            mock(SegmentReplicationTargetService.SegmentReplicationListener.class)
        );
        sut.startReplication(target);
        assertNotNull(sut.getOngoingEventSegmentReplicationState(replicaShard.shardId()));

        // a shard creation under the same id that failed before it built a shard closes nothing
        sut.afterIndexShardClosed(replicaShard.shardId(), null, indexSettings);
        assertNotNull(sut.getOngoingEventSegmentReplicationState(replicaShard.shardId()));

        sut.afterIndexShardClosed(replicaShard.shardId(), replicaShard, indexSettings);

        assertNull(sut.getOngoingEventSegmentReplicationState(replicaShard.shardId()));
        assertBusy(() -> assertEquals(0, target.refCount()));
    }

    public void testShardRoutingChanged_DoesNothingForDocRepIndex() throws IOException {
        final SegmentReplicationSourceFactory sourceFactory = mock(SegmentReplicationSourceFactory.class);
        final IndicesService indicesService = mock(IndicesService.class);
        final ClusterService clusterService = mock(ClusterService.class);
        final ReplicationCollection<SegmentReplicationTarget> ongoingReplications = mock(ReplicationCollection.class);
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            threadPool,
            new RecoverySettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)),
            mock(TransportService.class),
            sourceFactory,
            indicesService,
            clusterService,
            ongoingReplications
        );
        final Settings settings = Settings.builder().put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.DOCUMENT).build();
        IndexShard shard = newStartedShard(false, settings);

        targetService.shardRoutingChanged(shard, shard.routingEntry(), primaryShard.routingEntry());
        verifyNoInteractions(ongoingReplications);
        closeShards(shard);
    }

    public void testForceSegmentSyncHandler() throws Exception {
        ForceSyncRequest forceSyncRequest = new ForceSyncRequest(1L, 1L, replicaShard.shardId());
        when(indicesService.getShardOrNull(forceSyncRequest.getShardId())).thenReturn(replicaShard);
        TransportResponse response = transportService.submitRequest(
            localNode,
            SegmentReplicationTargetService.Actions.FORCE_SYNC,
            forceSyncRequest,
            TransportRequestOptions.builder().withTimeout(TRANSPORT_TIMEOUT).build(),
            EmptyTransportResponseHandler.INSTANCE_SAME
        ).txGet();
        assertEquals(TransportResponse.Empty.INSTANCE, response);
    }

    public void testForceSegmentSyncHandlerWithFailure() throws Exception {
        allowShardFailures();
        IndexShard spyReplicaShard = spy(replicaShard);
        ForceSyncRequest forceSyncRequest = new ForceSyncRequest(1L, 1L, replicaShard.shardId());
        when(indicesService.getShardOrNull(forceSyncRequest.getShardId())).thenReturn(spyReplicaShard);
        IOException exception = new IOException("dummy failure");
        doThrow(exception).when(spyReplicaShard).finalizeReplication(any(CatalogSnapshot.class));

        // prevent shard failure to avoid test setup assertion
        doNothing().when(spyReplicaShard).failShard(eq("replication failure"), any());
        Exception finalizeException = expectThrows(Exception.class, () -> {
            transportService.submitRequest(
                localNode,
                SegmentReplicationTargetService.Actions.FORCE_SYNC,
                forceSyncRequest,
                TransportRequestOptions.builder().withTimeout(TRANSPORT_TIMEOUT).build(),
                EmptyTransportResponseHandler.INSTANCE_SAME
            ).txGet();
        });
        Throwable nestedException = finalizeException.getCause().getCause();
        assertNotNull(ExceptionsHelper.unwrap(finalizeException, IOException.class));
        assertTrue(nestedException.getMessage().contains("dummy failure"));
    }

    public void testForceSync_ShardDoesNotExist() {
        ForceSyncRequest forceSyncRequest = new ForceSyncRequest(1L, 1L, new ShardId("no", "", 0));
        when(indicesService.getShardOrNull(forceSyncRequest.getShardId())).thenReturn(null);
        transportService.submitRequest(
            localNode,
            SegmentReplicationTargetService.Actions.FORCE_SYNC,
            forceSyncRequest,
            TransportRequestOptions.builder().withTimeout(TRANSPORT_TIMEOUT).build(),
            EmptyTransportResponseHandler.INSTANCE_SAME
        ).txGet();
    }

    public void testForceSegmentSyncHandlerWithFailure_AlreadyClosedException_swallowed() throws Exception {
        IndexShard spyReplicaShard = spy(replicaShard);
        ForceSyncRequest forceSyncRequest = new ForceSyncRequest(1L, 1L, replicaShard.shardId());
        when(indicesService.getShardOrNull(forceSyncRequest.getShardId())).thenReturn(spyReplicaShard);

        AlreadyClosedException exception = new AlreadyClosedException("shard closed");
        doThrow(exception).when(spyReplicaShard).finalizeReplication(any(CatalogSnapshot.class));

        // prevent shard failure to avoid test setup assertion
        doNothing().when(spyReplicaShard).failShard(eq("replication failure"), any());
        transportService.submitRequest(
            localNode,
            SegmentReplicationTargetService.Actions.FORCE_SYNC,
            forceSyncRequest,
            TransportRequestOptions.builder().withTimeout(TRANSPORT_TIMEOUT).build(),
            EmptyTransportResponseHandler.INSTANCE_SAME
        ).txGet();
    }

    public void testTargetCancelledBeforeStartInvoked() {
        final String cancelReason = "test";
        final SegmentReplicationTarget target = new SegmentReplicationTarget(
            replicaShard,
            primaryShard.getLatestReplicationCheckpoint(),
            mock(SegmentReplicationSource.class),
            new SegmentReplicationTargetService.SegmentReplicationListener() {
                @Override
                public void onReplicationDone(SegmentReplicationState state) {
                    Assert.fail();
                }

                @Override
                public void onReplicationFailure(SegmentReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    // failures leave state object in last entered stage.
                    assertEquals(SegmentReplicationState.Stage.INIT, state.getStage());
                    assertEquals(cancelReason, e.getMessage());
                }
            }
        );
        target.cancel(cancelReason);
        sut.startReplication(target);
    }

    public void testProcessCheckpointOnClusterStateUpdate() {
        // set up mocks on indicies & index service to return our replica's index & shard.
        IndexService indexService = mock(IndexService.class);
        when(indexService.iterator()).thenReturn(Set.of(replicaShard).iterator());
        when(indexService.getIndexSettings()).thenReturn(replicaShard.indexSettings());
        when(indexService.index()).thenReturn(replicaShard.routingEntry().index());
        when(indicesService.iterator()).thenReturn(Set.of(indexService).iterator());

        // create old & new cluster states
        final String targetNodeId = "targetNodeId";
        ShardRouting initialRouting = primaryShard.routingEntry().relocate(targetNodeId, 0L);
        assertEquals(ShardRoutingState.RELOCATING, initialRouting.state());

        ShardRouting targetRouting = ShardRouting.newUnassigned(
            primaryShard.shardId(),
            true,
            RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.REINITIALIZED, "test")
        ).initialize(targetNodeId, initialRouting.allocationId().getId(), 0L).moveToStarted();
        assertEquals(targetNodeId, targetRouting.currentNodeId());
        assertEquals(ShardRoutingState.STARTED, targetRouting.state());
        ClusterState oldState = ClusterState.builder(ClusterName.DEFAULT)
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(primaryShard.shardId().getIndex()).addShard(initialRouting).build())
                    .build()
            )
            .build();
        ClusterState newState = ClusterState.builder(ClusterName.DEFAULT)
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(primaryShard.shardId().getIndex()).addShard(targetRouting).build())
                    .build()
            )
            .build();

        // spy so we can verify process is invoked
        SegmentReplicationTargetService spy = spy(sut);
        spy.clusterChanged(new ClusterChangedEvent("ignored", oldState, newState));
        verify(spy, times(1)).processLatestReceivedCheckpoint(eq(replicaShard), any());
    }

    public void testUpdateVisibleCheckpointRetriesAfterCircuitBreakerExhaustion() throws Exception {
        final AtomicBoolean rejectWithBreaker = new AtomicBoolean(true);
        final AtomicInteger rejectedAttempts = new AtomicInteger(0);
        final AtomicReference<ReplicationCheckpoint> reportedCheckpoint = new AtomicReference<>();
        final CountDownLatch acceptedLatch = new CountDownLatch(1);
        final TransportService testTransportService = createFreshTransportService();

        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> {
                if (rejectWithBreaker.get()) {
                    rejectedAttempts.incrementAndGet();
                    channel.sendResponse(
                        new CircuitBreakingException("[parent] Data too large", 100, 50, CircuitBreaker.Durability.TRANSIENT)
                    );
                } else {
                    reportedCheckpoint.set(request.getCheckpoint());
                    channel.sendResponse(TransportResponse.Empty.INSTANCE);
                    acceptedLatch.countDown();
                }
            }
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final ClusterService remoteClusterService = mockClusterServiceWithPrimary(remoteReplica.shardId(), localNode);
        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(250))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            remoteClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            targetService.updateVisibleCheckpoint(1L, remoteReplica);

            // Wait until initial RetryableTransportClient window has been exhausted and rescheduling kicks in.
            assertBusy(() -> assertTrue(rejectedAttempts.get() >= 3), 10, TimeUnit.SECONDS);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());

            // Clear circuit breaker without issuing any new write or checkpoint notification.
            rejectWithBreaker.set(false);

            assertTrue("Expected visible checkpoint retry to succeed after breaker cleared", acceptedLatch.await(10, TimeUnit.SECONDS));
            assertEquals(remoteReplica.getLatestReplicationCheckpoint(), reportedCheckpoint.get());
            assertBusy(() -> assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount()));
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testUpdateVisibleCheckpointCoalescesPendingRetriesPerShard() throws Exception {
        final AtomicBoolean rejectWithBreaker = new AtomicBoolean(true);
        final CountDownLatch acceptedLatch = new CountDownLatch(1);
        final AtomicReference<ReplicationCheckpoint> reportedCheckpoint = new AtomicReference<>();
        final TransportService testTransportService = createFreshTransportService();

        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> {
                if (rejectWithBreaker.get()) {
                    channel.sendResponse(
                        new CircuitBreakingException("[parent] Data too large", 100, 50, CircuitBreaker.Durability.TRANSIENT)
                    );
                } else {
                    reportedCheckpoint.set(request.getCheckpoint());
                    channel.sendResponse(TransportResponse.Empty.INSTANCE);
                    acceptedLatch.countDown();
                }
            }
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final AtomicReference<ReplicationCheckpoint> currentCheckpoint = new AtomicReference<>(
            remoteReplica.getLatestReplicationCheckpoint()
        );
        doAnswer(i -> currentCheckpoint.get()).when(remoteReplica).getLatestReplicationCheckpoint();
        final ClusterService remoteClusterService = mockClusterServiceWithPrimary(remoteReplica.shardId(), localNode);
        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(250))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            remoteClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            targetService.updateVisibleCheckpoint(2L, remoteReplica);
            currentCheckpoint.set(aheadCheckpoint);
            targetService.updateVisibleCheckpoint(3L, remoteReplica);

            // Strictly bounded to a single pending entry per shard.
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());

            rejectWithBreaker.set(false);
            assertTrue(acceptedLatch.await(10, TimeUnit.SECONDS));
            assertEquals(aheadCheckpoint, reportedCheckpoint.get());
            assertBusy(() -> assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount()));
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testUpdateVisibleCheckpointCancelledOnShardClosePromotionAndStop() throws Exception {
        final TransportService testTransportService = createFreshTransportService();
        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> channel.sendResponse(
                new CircuitBreakingException("[parent] Data too large", 100, 50, CircuitBreaker.Durability.TRANSIENT)
            )
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final ClusterService remoteClusterService = mockClusterServiceWithPrimary(remoteReplica.shardId(), localNode);
        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(250))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            remoteClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());
            targetService.beforeIndexShardClosed(remoteReplica.shardId(), remoteReplica, remoteReplica.indexSettings().getSettings());
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());

            targetService.updateVisibleCheckpoint(2L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());
            targetService.shardRoutingChanged(remoteReplica, remoteReplica.routingEntry(), primaryShard.routingEntry());
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());

            targetService.updateVisibleCheckpoint(3L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());
            targetService.doStop();
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testUpdateVisibleCheckpointRetriesWhenPrimaryNodeTemporarilyUnavailable() throws Exception {
        final CountDownLatch acceptedLatch = new CountDownLatch(1);
        final TransportService testTransportService = createFreshTransportService();
        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> {
                channel.sendResponse(TransportResponse.Empty.INSTANCE);
                acceptedLatch.countDown();
            }
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final AtomicReference<DiscoveryNode> primaryNodeRef = new AtomicReference<>(null);
        final ClusterService dynamicClusterService = mock(ClusterService.class);
        when(dynamicClusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(dynamicClusterService.state()).thenAnswer(invocation -> {
            final DiscoveryNode node = primaryNodeRef.get();
            final ShardRouting primaryRouting;
            final DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder();
            if (node == null) {
                primaryRouting = ShardRouting.newUnassigned(
                    remoteReplica.shardId(),
                    true,
                    RecoverySource.PeerRecoverySource.INSTANCE,
                    new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "unassigned")
                );
            } else {
                nodesBuilder.add(node);
                primaryRouting = ShardRouting.newUnassigned(
                    remoteReplica.shardId(),
                    true,
                    RecoverySource.PeerRecoverySource.INSTANCE,
                    new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "started")
                ).initialize(node.getId(), "primary-alloc", 0L).moveToStarted();
            }
            return ClusterState.builder(ClusterName.DEFAULT)
                .nodes(nodesBuilder)
                .routingTable(
                    RoutingTable.builder()
                        .add(IndexRoutingTable.builder(remoteReplica.shardId().getIndex()).addShard(primaryRouting).build())
                        .build()
                )
                .build();
        });

        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(200))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            dynamicClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());

            primaryNodeRef.set(localNode);
            assertTrue(acceptedLatch.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount()));
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testUpdateVisibleCheckpointDoesNotRetryNonRetryableFailure() throws Exception {
        final AtomicInteger attempts = new AtomicInteger(0);
        final TransportService testTransportService = createFreshTransportService();
        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> {
                attempts.incrementAndGet();
                channel.sendResponse(new IllegalArgumentException("non-retryable"));
            }
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final ClusterService remoteClusterService = mockClusterServiceWithPrimary(remoteReplica.shardId(), localNode);
        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(200))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            remoteClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            assertBusy(() -> assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount()));
            assertEquals(1, attempts.get());
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testIsRetryableVisibleCheckpointFailure() {
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(
                new RemoteTransportException(
                    "remote",
                    new CircuitBreakingException("breaker", 100, 50, CircuitBreaker.Durability.TRANSIENT)
                )
            )
        );
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new OpenSearchRejectedExecutionException("rejected"))
        );
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new ConnectTransportException(localNode, "connect failed"))
        );
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(
                new ReceiveTimeoutTransportException(localNode, "action", "timeout")
            )
        );
        assertTrue(SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new NodeDisconnectedException(localNode, "action")));
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new NodeNotConnectedException(localNode, "not conn"))
        );
        assertTrue(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(
                new SendRequestTransportException(localNode, "action", new IOException("io"))
            )
        );
        assertTrue(SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new IndexNotFoundException("missing")));
        assertTrue(SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new ShardNotFoundException(replicaShard.shardId())));

        assertFalse(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new ActionNotFoundTransportException("unknown_action"))
        );
        assertFalse(
            SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(
                new CancellableThreads.ExecutionCancelledException("cancelled")
            )
        );
        assertFalse(SegmentReplicationTargetService.isRetryableVisibleCheckpointFailure(new IllegalArgumentException("bad arg")));
    }

    public void testUpdateVisibleCheckpointStopsOnMissingRoutingClosedShardAndStoppedService() throws Exception {
        final TransportService testTransportService = createFreshTransportService();
        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final ClusterService emptyRoutingClusterService = mock(ClusterService.class);
        when(emptyRoutingClusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(emptyRoutingClusterService.state()).thenReturn(ClusterState.builder(ClusterName.DEFAULT).build());

        final RecoverySettings shortRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMillis(200))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            shortRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            indicesService,
            emptyRoutingClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            // Routing entry missing (index deleted) -> cleans up immediately without scheduling retries.
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());

            // AlreadyClosedException when reading latest checkpoint -> cleans up immediately.
            final ClusterState validState = mockClusterServiceWithPrimary(remoteReplica.shardId(), localNode).state();
            when(emptyRoutingClusterService.state()).thenReturn(validState);
            doThrow(new AlreadyClosedException("shard closed")).when(remoteReplica).getLatestReplicationCheckpoint();
            targetService.updateVisibleCheckpoint(2L, remoteReplica);
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());

            // Stopped service ignores updates cleanly.
            targetService.doStop();
            targetService.updateVisibleCheckpoint(3L, remoteReplica);
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());

            // Restartable via doStart(), and afterIndexShardClosed cancels pending retry.
            targetService.doStart();
            doReturn(replicaShard.getLatestReplicationCheckpoint()).when(remoteReplica).getLatestReplicationCheckpoint();
            testTransportService.registerRequestHandler(
                SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
                ThreadPool.Names.GENERIC,
                UpdateVisibleCheckpointRequest::new,
                (request, channel, task) -> channel.sendResponse(
                    new CircuitBreakingException("[parent] Data too large", 100, 50, CircuitBreaker.Durability.TRANSIENT)
                )
            );
            targetService.updateVisibleCheckpoint(4L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());
            targetService.afterIndexShardClosed(remoteReplica.shardId(), remoteReplica, remoteReplica.indexSettings().getSettings());
            assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount());
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    public void testClusterChangedRetriggersPendingVisibleCheckpointOnPrimaryRelocation() throws Exception {
        final CountDownLatch acceptedLatch = new CountDownLatch(1);
        final TransportService testTransportService = createFreshTransportService();
        testTransportService.registerRequestHandler(
            SegmentReplicationSourceService.Actions.UPDATE_VISIBLE_CHECKPOINT,
            ThreadPool.Names.GENERIC,
            UpdateVisibleCheckpointRequest::new,
            (request, channel, task) -> {
                channel.sendResponse(TransportResponse.Empty.INSTANCE);
                acceptedLatch.countDown();
            }
        );

        final IndexShard remoteReplica = spyRemoteReplicaShard();
        final IndexSettings remoteIndexSettings = remoteReplica.indexSettings();
        final org.opensearch.core.index.Index remoteIndex = remoteReplica.routingEntry().index();
        final IndexService mockIndexService = mock(IndexService.class);
        when(mockIndexService.iterator()).thenReturn(Set.of(remoteReplica).iterator());
        when(mockIndexService.getIndexSettings()).thenReturn(remoteIndexSettings);
        when(mockIndexService.index()).thenReturn(remoteIndex);
        final IndicesService localIndicesService = mock(IndicesService.class);
        when(localIndicesService.iterator()).thenReturn(Set.of(mockIndexService).iterator());

        final ClusterService dynamicClusterService = mock(ClusterService.class);
        when(dynamicClusterService.getSettings()).thenReturn(Settings.EMPTY);
        final ShardRouting unassignedPrimary = ShardRouting.newUnassigned(
            remoteReplica.shardId(),
            true,
            RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "unassigned")
        );
        final ShardRouting startedPrimary = unassignedPrimary.initialize(localNode.getId(), "primary-alloc", 0L).moveToStarted();
        final ClusterState oldState = ClusterState.builder(ClusterName.DEFAULT)
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(remoteReplica.shardId().getIndex()).addShard(unassignedPrimary).build())
                    .build()
            )
            .build();
        final ClusterState newState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(localNode))
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(remoteReplica.shardId().getIndex()).addShard(startedPrimary).build())
                    .build()
            )
            .build();
        final AtomicReference<ClusterState> stateRef = new AtomicReference<>(oldState);
        when(dynamicClusterService.state()).thenAnswer(i -> stateRef.get());

        final RecoverySettings longRetryRecoverySettings = new RecoverySettings(
            Settings.builder()
                .put(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_RETRY_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(30))
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final SegmentReplicationTargetService targetService = new SegmentReplicationTargetService(
            testThreadPool,
            longRetryRecoverySettings,
            testTransportService,
            mock(SegmentReplicationSourceFactory.class),
            localIndicesService,
            dynamicClusterService,
            new SegmentReplicator(testThreadPool)
        );

        try {
            // Primary is unassigned, so a pending retry is scheduled.
            targetService.updateVisibleCheckpoint(1L, remoteReplica);
            assertEquals(1, targetService.pendingVisibleCheckpointUpdateCount());

            // Primary becomes assigned on localNode; clusterChanged should re-trigger immediately even without a cached checkpoint.
            stateRef.set(newState);
            targetService.clusterChanged(new ClusterChangedEvent("primary assigned", oldState, newState));

            assertTrue(acceptedLatch.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(0, targetService.pendingVisibleCheckpointUpdateCount()));
        } finally {
            targetService.doStop();
            testTransportService.close();
        }
    }

    private TransportService createFreshTransportService() {
        CapturingTransport transport = new CapturingTransport();
        TransportService service = transport.createTransportService(
            Settings.EMPTY,
            testThreadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> localNode,
            null,
            Collections.emptySet(),
            NoopTracer.INSTANCE
        );
        service.start();
        service.acceptIncomingRequests();
        return service;
    }

    private IndexShard spyRemoteReplicaShard() {
        final IndexShard remoteReplica = spy(replicaShard);
        final IndexSettings remoteIndexSettings = new IndexSettings(
            replicaShard.indexSettings().getIndexMetadata(),
            Settings.builder()
                .put("node.attr." + RemoteStoreNodeAttribute.REMOTE_STORE_SEGMENT_REPOSITORY_NAME_ATTRIBUTE_KEY, "remote-repo")
                .build()
        );
        assertTrue(remoteIndexSettings.isAssignedOnRemoteNode());
        doReturn(remoteIndexSettings).when(remoteReplica).indexSettings();
        return remoteReplica;
    }

    private ClusterService mockClusterServiceWithPrimary(ShardId shardId, DiscoveryNode primaryNode) {
        final ClusterService mockClusterService = mock(ClusterService.class);
        when(mockClusterService.getSettings()).thenReturn(Settings.EMPTY);
        final ShardRouting primaryRouting = ShardRouting.newUnassigned(
            shardId,
            true,
            RecoverySource.PeerRecoverySource.INSTANCE,
            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "started")
        ).initialize(primaryNode.getId(), "primary-alloc", 0L).moveToStarted();
        final IndexShardRoutingTable shardRoutingTable = IndexRoutingTable.builder(shardId.getIndex())
            .addShard(primaryRouting)
            .build()
            .shard(shardId.id());
        final ClusterState mockClusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(primaryNode))
            .routingTable(
                RoutingTable.builder().add(IndexRoutingTable.builder(shardId.getIndex()).addShard(primaryRouting).build()).build()
            )
            .build();
        assertNotNull(shardRoutingTable);
        when(mockClusterService.state()).thenReturn(mockClusterState);
        return mockClusterService;
    }

    private MergedSegmentCheckpoint mockMergedSegmentCheckpoint(ReplicationCheckpoint checkpoint) {
        return new MergedSegmentCheckpoint(
            checkpoint.getShardId(),
            checkpoint.getPrimaryTerm(),
            checkpoint.getSegmentInfosVersion(),
            1,
            checkpoint.getCodec(),
            checkpoint.getMetadataMap(),
            UUID.randomUUID().toString()
        );
    }
}
