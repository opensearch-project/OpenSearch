/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.opensearch.Version;
import org.opensearch.action.LatchedActionListener;
import org.opensearch.action.StepListener;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.tasks.Task;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.NodeNotConnectedException;
import org.opensearch.transport.RemoteClusterConnectionTests;
import org.opensearch.transport.RemoteClusterService;
import org.opensearch.transport.Transport;
import org.junit.Before;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.opensearch.action.search.PitTestsUtil.getPitId;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Functional tests for various methods in create pit controller. Covers update pit phase specifically since
 * integration tests don't cover it.
 */
public class CreatePitControllerTests extends OpenSearchTestCase {

    DiscoveryNode node1 = null;
    DiscoveryNode node2 = null;
    DiscoveryNode node3 = null;
    String pitId = null;
    TransportSearchAction transportSearchAction = null;
    Task task = null;
    DiscoveryNodes nodes = null;
    NamedWriteableRegistry namedWriteableRegistry = null;
    SearchResponse searchResponse = null;
    ActionListener<CreatePitResponse> createPitListener = null;
    ClusterService clusterServiceMock = null;

    private final ThreadPool threadPool = new TestThreadPool(getClass().getName());

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    private MockTransportService startTransport(String id, List<DiscoveryNode> knownNodes, Version version) {
        return startTransport(id, knownNodes, version, Settings.EMPTY);
    }

    private MockTransportService startTransport(
        final String id,
        final List<DiscoveryNode> knownNodes,
        final Version version,
        final Settings settings
    ) {
        return RemoteClusterConnectionTests.startTransport(id, knownNodes, version, threadPool, settings);
    }

    @Before
    public void setupData() {
        node1 = new DiscoveryNode("node_1", buildNewFakeTransportAddress(), Version.CURRENT);
        node2 = new DiscoveryNode("node_2", buildNewFakeTransportAddress(), Version.CURRENT);
        node3 = new DiscoveryNode("node_3", buildNewFakeTransportAddress(), Version.CURRENT);
        pitId = getPitId();
        namedWriteableRegistry = new NamedWriteableRegistry(
            Arrays.asList(
                new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new),
                new NamedWriteableRegistry.Entry(QueryBuilder.class, MatchAllQueryBuilder.NAME, MatchAllQueryBuilder::new),
                new NamedWriteableRegistry.Entry(QueryBuilder.class, IdsQueryBuilder.NAME, IdsQueryBuilder::new)
            )
        );
        nodes = DiscoveryNodes.builder().add(node1).add(node2).add(node3).build();
        transportSearchAction = mock(TransportSearchAction.class);
        task = new Task(
            randomLong(),
            "transport",
            SearchAction.NAME,
            "description",
            new TaskId(randomLong() + ":" + randomLong()),
            Collections.emptyMap()
        );
        InternalSearchResponse response = new InternalSearchResponse(
            new SearchHits(new SearchHit[0], new TotalHits(0, TotalHits.Relation.EQUAL_TO), Float.NaN),
            InternalAggregations.EMPTY,
            null,
            null,
            false,
            null,
            1
        );
        searchResponse = new SearchResponse(
            response,
            null,
            3,
            3,
            0,
            100,
            ShardSearchFailure.EMPTY_ARRAY,
            SearchResponse.Clusters.EMPTY,
            pitId
        );
        createPitListener = new ActionListener<CreatePitResponse>() {
            @Override
            public void onResponse(CreatePitResponse createPITResponse) {
                assertEquals(3, createPITResponse.getTotalShards());
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError(e);
            }
        };

        clusterServiceMock = mock(ClusterService.class);
        ClusterState state = mock(ClusterState.class);

        final Settings keepAliveSettings = Settings.builder().put(CreatePitController.PIT_INIT_KEEP_ALIVE.getKey(), 30000).build();
        when(clusterServiceMock.getSettings()).thenReturn(keepAliveSettings);

        when(state.getMetadata()).thenReturn(Metadata.EMPTY_METADATA);
        when(state.metadata()).thenReturn(Metadata.EMPTY_METADATA);
        when(clusterServiceMock.state()).thenReturn(state);
        when(state.getNodes()).thenReturn(nodes);
    }

    /**
     * Test if transport call for update pit is made to all nodes present as part of PIT ID returned from phase one of create pit
     */
    public void testUpdatePitAfterCreatePitSuccess() throws InterruptedException {
        List<DiscoveryNode> updateNodesInvoked = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> deleteNodesInvoked = new CopyOnWriteArrayList<>();
        List<ShardSearchContextId> freedContexts = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
        try (
            MockTransportService cluster1Transport = startTransport("cluster_1_node", knownNodes, Version.CURRENT);
            MockTransportService cluster2Transport = startTransport("cluster_2_node", knownNodes, Version.CURRENT)
        ) {
            knownNodes.add(cluster1Transport.getLocalDiscoNode());
            knownNodes.add(cluster2Transport.getLocalDiscoNode());
            Collections.shuffle(knownNodes, random());

            try (
                MockTransportService transportService = MockTransportService.createNewService(
                    Settings.EMPTY,
                    Version.CURRENT,
                    threadPool,
                    NoopTracer.INSTANCE
                )
            ) {
                transportService.start();
                transportService.acceptIncomingRequests();
                SearchTransportService searchTransportService = new SearchTransportService(transportService, null) {
                    @Override
                    public void updatePitContext(
                        Transport.Connection connection,
                        UpdatePitContextRequest request,
                        ActionListener<UpdatePitContextResponse> listener
                    ) {
                        updateNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new UpdatePitContextResponse("pitid", 500000, 500000)));
                        t.start();
                    }

                    /**
                     * Test if cleanup request is called
                     */
                    @Override
                    public void sendFreePITContexts(
                        Transport.Connection connection,
                        List<PitSearchContextIdForNode> contextIds,
                        ActionListener<DeletePitResponse> listener
                    ) {
                        deleteNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new DeletePitResponse(new ArrayList<>())));
                        t.start();
                    }

                    @Override
                    public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                        return new SearchAsyncActionTests.MockConnection(node);
                    }

                    @Override
                    public void sendFreeContext(
                        Transport.Connection connection,
                        ShardSearchContextId contextId,
                        ActionListener<SearchFreeContextResponse> listener
                    ) {
                        freedContexts.add(contextId);
                        listener.onResponse(new SearchFreeContextResponse(true));
                    }
                };

                CountDownLatch latch = new CountDownLatch(1);

                CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
                request.setIndices(new String[] { "index" });

                CreatePitController controller = new CreatePitController(
                    searchTransportService,
                    clusterServiceMock,
                    transportSearchAction,
                    namedWriteableRegistry,
                    threadPool
                );

                ActionListener<CreatePitResponse> updatelistener = new LatchedActionListener<>(new ActionListener<CreatePitResponse>() {
                    @Override
                    public void onResponse(CreatePitResponse createPITResponse) {
                        assertEquals(3, createPITResponse.getTotalShards());
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new AssertionError(e);
                    }
                }, latch);

                StepListener<SearchResponse> createListener = new StepListener<>();
                controller.executeCreatePit(request, task, createListener, updatelistener);
                createListener.onResponse(searchResponse);
                latch.await();
                assertEquals(3, updateNodesInvoked.size());
                assertEquals(0, deleteNodesInvoked.size());
                assertEquals(0, freedContexts.size());
            }
        }
    }

    /**
     * If create phase results in failure, update pit phase should not proceed and propagate the exception
     */
    public void testUpdatePitAfterCreatePitFailure() throws InterruptedException {
        List<DiscoveryNode> updateNodesInvoked = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> deleteNodesInvoked = new CopyOnWriteArrayList<>();
        List<ShardSearchContextId> freedContexts = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
        try (
            MockTransportService cluster1Transport = startTransport("cluster_1_node", knownNodes, Version.CURRENT);
            MockTransportService cluster2Transport = startTransport("cluster_2_node", knownNodes, Version.CURRENT)
        ) {
            knownNodes.add(cluster1Transport.getLocalDiscoNode());
            knownNodes.add(cluster2Transport.getLocalDiscoNode());
            Collections.shuffle(knownNodes, random());

            try (
                MockTransportService transportService = MockTransportService.createNewService(
                    Settings.EMPTY,
                    Version.CURRENT,
                    threadPool,
                    NoopTracer.INSTANCE
                )
            ) {
                transportService.start();
                transportService.acceptIncomingRequests();
                SearchTransportService searchTransportService = new SearchTransportService(transportService, null) {
                    @Override
                    public void updatePitContext(
                        Transport.Connection connection,
                        UpdatePitContextRequest request,
                        ActionListener<UpdatePitContextResponse> listener
                    ) {
                        updateNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new UpdatePitContextResponse("pitid", 500000, 500000)));
                        t.start();
                    }

                    @Override
                    public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                        return new SearchAsyncActionTests.MockConnection(node);
                    }

                    @Override
                    public void sendFreePITContexts(
                        Transport.Connection connection,
                        List<PitSearchContextIdForNode> contextIds,
                        ActionListener<DeletePitResponse> listener
                    ) {
                        deleteNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new DeletePitResponse(new ArrayList<>())));
                        t.start();
                    }

                    @Override
                    public void sendFreeContext(
                        Transport.Connection connection,
                        ShardSearchContextId contextId,
                        ActionListener<SearchFreeContextResponse> listener
                    ) {
                        freedContexts.add(contextId);
                        listener.onResponse(new SearchFreeContextResponse(true));
                    }
                };

                CountDownLatch latch = new CountDownLatch(1);

                CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
                request.setIndices(new String[] { "index" });
                CreatePitController controller = new CreatePitController(
                    searchTransportService,
                    clusterServiceMock,
                    transportSearchAction,
                    namedWriteableRegistry,
                    threadPool
                );

                ActionListener<CreatePitResponse> updatelistener = new LatchedActionListener<>(new ActionListener<CreatePitResponse>() {
                    @Override
                    public void onResponse(CreatePitResponse createPITResponse) {
                        throw new AssertionError("on response is called");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        assertTrue(e.getCause().getMessage().contains("Exception occurred in phase 1"));
                    }
                }, latch);

                StepListener<SearchResponse> createListener = new StepListener<>();

                controller.executeCreatePit(request, task, createListener, updatelistener);
                createListener.onFailure(new Exception("Exception occurred in phase 1"));
                latch.await();
                assertEquals(0, updateNodesInvoked.size());
                /*
                  cleanup is not called on create pit phase one failure
                 */
                assertEquals(0, deleteNodesInvoked.size());
                assertEquals(0, freedContexts.size());
            }
        }
    }

    /**
     * Testing that any update pit failures fails the request
     */
    public void testUpdatePitFailureForNodeDrop() throws InterruptedException {
        List<DiscoveryNode> updateNodesInvoked = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> deleteNodesInvoked = new CopyOnWriteArrayList<>();
        List<ShardSearchContextId> freedContexts = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
        try (
            MockTransportService cluster1Transport = startTransport("cluster_1_node", knownNodes, Version.CURRENT);
            MockTransportService cluster2Transport = startTransport("cluster_2_node", knownNodes, Version.CURRENT)
        ) {
            knownNodes.add(cluster1Transport.getLocalDiscoNode());
            knownNodes.add(cluster2Transport.getLocalDiscoNode());
            Collections.shuffle(knownNodes, random());

            try (
                MockTransportService transportService = MockTransportService.createNewService(
                    Settings.EMPTY,
                    Version.CURRENT,
                    threadPool,
                    NoopTracer.INSTANCE
                )
            ) {
                transportService.start();
                transportService.acceptIncomingRequests();

                SearchTransportService searchTransportService = new SearchTransportService(transportService, null) {
                    @Override
                    public void updatePitContext(
                        Transport.Connection connection,
                        UpdatePitContextRequest request,
                        ActionListener<UpdatePitContextResponse> listener
                    ) {

                        updateNodesInvoked.add(connection.getNode());
                        if (connection.getNode().getId() == "node_3") {
                            Thread t = new Thread(() -> listener.onFailure(new Exception("node 3 down")));
                            t.start();
                        } else {
                            Thread t = new Thread(() -> listener.onResponse(new UpdatePitContextResponse("pitid", 500000, 500000)));
                            t.start();
                        }
                    }

                    @Override
                    public void sendFreePITContexts(
                        Transport.Connection connection,
                        List<PitSearchContextIdForNode> contextIds,
                        ActionListener<DeletePitResponse> listener
                    ) {
                        deleteNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new DeletePitResponse(new ArrayList<>())));
                        t.start();
                    }

                    @Override
                    public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                        return new SearchAsyncActionTests.MockConnection(node);
                    }

                    @Override
                    public void sendFreeContext(
                        Transport.Connection connection,
                        ShardSearchContextId contextId,
                        ActionListener<SearchFreeContextResponse> listener
                    ) {
                        freedContexts.add(contextId);
                        listener.onResponse(new SearchFreeContextResponse(true));
                    }
                };

                CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
                request.setIndices(new String[] { "index" });
                CreatePitController controller = new CreatePitController(
                    searchTransportService,
                    clusterServiceMock,
                    transportSearchAction,
                    namedWriteableRegistry,
                    threadPool
                );

                CountDownLatch latch = new CountDownLatch(1);

                ActionListener<CreatePitResponse> updatelistener = new LatchedActionListener<>(new ActionListener<CreatePitResponse>() {
                    @Override
                    public void onResponse(CreatePitResponse createPITResponse) {
                        throw new AssertionError("response is called");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        assertTrue(e.getMessage().contains("node 3 down"));
                    }
                }, latch);

                StepListener<SearchResponse> createListener = new StepListener<>();
                controller.executeCreatePit(request, task, createListener, updatelistener);
                createListener.onResponse(searchResponse);
                latch.await();
                // The phase stops sending once an update fails, so whether the shards after node 3 got an update depends on timing
                assertTrue(updateNodesInvoked.contains(node3));
                // Cleanup frees every context by id, without resending the PIT id
                assertEquals(0, deleteNodesInvoked.size());
                assertEquals(3, freedContexts.size());
            }
        }
    }

    public void testUpdatePitFailureWhereAllNodesDown() throws InterruptedException {
        List<DiscoveryNode> updateNodesInvoked = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> deleteNodesInvoked = new CopyOnWriteArrayList<>();
        List<ShardSearchContextId> freedContexts = new CopyOnWriteArrayList<>();
        List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
        try (
            MockTransportService cluster1Transport = startTransport("cluster_1_node", knownNodes, Version.CURRENT);
            MockTransportService cluster2Transport = startTransport("cluster_2_node", knownNodes, Version.CURRENT)
        ) {
            knownNodes.add(cluster1Transport.getLocalDiscoNode());
            knownNodes.add(cluster2Transport.getLocalDiscoNode());
            Collections.shuffle(knownNodes, random());

            try (
                MockTransportService transportService = MockTransportService.createNewService(
                    Settings.EMPTY,
                    Version.CURRENT,
                    threadPool,
                    NoopTracer.INSTANCE
                )
            ) {
                transportService.start();
                transportService.acceptIncomingRequests();
                SearchTransportService searchTransportService = new SearchTransportService(transportService, null) {
                    @Override
                    public void updatePitContext(
                        Transport.Connection connection,
                        UpdatePitContextRequest request,
                        ActionListener<UpdatePitContextResponse> listener
                    ) {
                        updateNodesInvoked.add(connection.getNode());
                        listener.onFailure(new Exception("node down"));
                    }

                    @Override
                    public void sendFreePITContexts(
                        Transport.Connection connection,
                        List<PitSearchContextIdForNode> contextIds,
                        ActionListener<DeletePitResponse> listener
                    ) {
                        deleteNodesInvoked.add(connection.getNode());
                        Thread t = new Thread(() -> listener.onResponse(new DeletePitResponse(new ArrayList<>())));
                        t.start();
                    }

                    @Override
                    public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                        return new SearchAsyncActionTests.MockConnection(node);
                    }

                    @Override
                    public void sendFreeContext(
                        Transport.Connection connection,
                        ShardSearchContextId contextId,
                        ActionListener<SearchFreeContextResponse> listener
                    ) {
                        freedContexts.add(contextId);
                        listener.onResponse(new SearchFreeContextResponse(true));
                    }
                };
                CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
                request.setIndices(new String[] { "index" });
                CreatePitController controller = new CreatePitController(
                    searchTransportService,
                    clusterServiceMock,
                    transportSearchAction,
                    namedWriteableRegistry,
                    threadPool
                );

                CountDownLatch latch = new CountDownLatch(1);

                ActionListener<CreatePitResponse> updatelistener = new LatchedActionListener<>(new ActionListener<CreatePitResponse>() {
                    @Override
                    public void onResponse(CreatePitResponse createPITResponse) {
                        throw new AssertionError("response is called");
                    }

                    @Override
                    public void onFailure(Exception e) {
                        assertTrue(e.getMessage().contains("node down"));
                    }
                }, latch);

                StepListener<SearchResponse> createListener = new StepListener<>();
                controller.executeCreatePit(request, task, createListener, updatelistener);
                createListener.onResponse(searchResponse);
                latch.await();
                // The first failed update fails the request, so the phase sends no further updates
                assertEquals(1, updateNodesInvoked.size());
                // Cleanup frees every context by id, without resending the PIT id
                assertEquals(0, deleteNodesInvoked.size());
                assertEquals(3, freedContexts.size());
            }
        }
    }

    /**
     * A node that left the cluster after phase 1 fails the request instead of leaving it waiting forever, and the
     * contexts on the remaining nodes are freed
     */
    public void testUpdatePitFailsWhenNodeIsMissing() throws InterruptedException {
        // Drop the node of the first shard the update phase visits, so the shards after it are never sent an update
        final String missingNodeId = SearchContextId.decode(namedWriteableRegistry, pitId).shards().values().iterator().next().getNode();
        when(clusterServiceMock.state().getNodes()).thenReturn(DiscoveryNodes.builder(nodes).remove(missingNodeId).build());
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.failures.size());
        String message = outcome.failures.get(0).getMessage();
        assertTrue(message, message.contains(missingNodeId));
        assertFalse("the error must not embed the PIT id", message.contains(pitId));
        assertEquals(0, recorder.updates.size());
        // The two contexts on the remaining nodes are freed by id. The missing node's context can't be reached.
        assertEquals(2, recorder.freedContexts.size());
    }

    /**
     * A one-time connection failure fails the request before any update is sent, and the cleanup then frees every context
     */
    public void testUpdatePitFailsWhenConnectionFails() throws InterruptedException {
        AtomicBoolean failNextConnection = new AtomicBoolean(true);
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                if (failNextConnection.compareAndSet(true, false)) {
                    throw new NodeNotConnectedException(node, "injected connection failure");
                }
                return super.getConnection(clusterAlias, node);
            }

            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.failures.size());
        assertThat(outcome.failures.get(0).getCause(), instanceOf(NodeNotConnectedException.class));
        assertFalse("the error must not embed the PIT id", outcome.failures.get(0).getMessage().contains(pitId));
        assertEquals(0, recorder.updates.size());
        assertEquals(3, recorder.freedContexts.size());
    }

    /**
     * An update whose send throws fails the request like a failed reply does
     */
    public void testUpdatePitFailsWhenSendThrows() throws InterruptedException {
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                throw new IllegalStateException("injected send failure");
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.failures.size());
        assertEquals("injected send failure", outcome.failures.get(0).getMessage());
        assertEquals(1, recorder.updates.size());
        assertEquals(3, recorder.freedContexts.size());
    }

    /**
     * An unexpected exception while the phase is sending fails the request once and frees every context
     */
    public void testUpdatePitFailsWhenNodeLookupThrows() throws InterruptedException {
        IllegalStateException lookupFailure = new IllegalStateException("injected lookup failure");
        // The lookup in the send loop reads the nodes first and throws. The cleanup reads them again and frees every context.
        when(clusterServiceMock.state().getNodes()).thenThrow(lookupFailure).thenReturn(nodes);
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(0, outcome.responses.size());
        assertEquals(1, outcome.failures.size());
        assertSame(lookupFailure, outcome.failures.get(0));
        assertEquals(0, recorder.updates.size());
        assertEquals(3, recorder.freedContexts.size());
    }

    /**
     * When several updates fail, the request fails once with the first failure, and the contexts are freed once
     */
    public void testUpdatePitCompletesOnceWhenSeveralUpdatesFail() throws Exception {
        List<ActionListener<UpdatePitContextResponse>> pending = new CopyOnWriteArrayList<>();
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                pending.add(listener);
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        // No reply arrives while the phase is sending, so it sends an update to every shard
        assertBusy(() -> assertEquals(3, pending.size()));
        Exception firstFailure = new Exception("first update failed");
        pending.get(0).onFailure(firstFailure);
        pending.get(1).onFailure(new Exception("second update failed"));
        pending.get(2).onFailure(new Exception("third update failed"));
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.failures.size());
        assertSame(firstFailure, outcome.failures.get(0));
        assertEquals(0, firstFailure.getSuppressed().length);
        assertEquals(0, outcome.responses.size());
        assertEquals(3, recorder.freedContexts.size());
        assertEquals(3, Set.copyOf(recorder.freedContexts).size());
    }

    /**
     * Replies that arrive while the phase is still sending, as on a node that holds every shard, complete the request once
     */
    public void testUpdatePitCompletesOnceWhenRepliesArriveInline() throws InterruptedException {
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(3, recorder.updates.size());
        assertEquals(1, outcome.responses.size());
        assertEquals(0, outcome.failures.size());
        assertEquals(0, recorder.freedContexts.size());
    }

    /**
     * A failure in the last reply still fails the request and frees all contexts
     */
    public void testUpdatePitFailsWhenLastReplyFails() throws Exception {
        List<ActionListener<UpdatePitContextResponse>> pending = new CopyOnWriteArrayList<>();
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                pending.add(listener);
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertBusy(() -> assertEquals(3, pending.size()));
        pending.get(0).onResponse(new UpdatePitContextResponse("", 500000, 500000));
        pending.get(1).onResponse(new UpdatePitContextResponse("", 500000, 500000));
        pending.get(2).onFailure(new Exception("update failed"));
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(0, outcome.responses.size());
        assertEquals(1, outcome.failures.size());
        assertEquals(3, recorder.freedContexts.size());
    }

    /**
     * A send that notifies the listener and then throws counts its shard once
     */
    public void testUpdatePitCountsShardOnceWhenSendNotifiesAndThrows() throws InterruptedException {
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
                throw new IllegalStateException("injected failure after the reply");
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(3, recorder.updates.size());
        assertEquals(1, outcome.responses.size());
        assertEquals(0, outcome.failures.size());
    }

    /**
     * The phase doesn't keep the replies it has counted, because each one may repeat the PIT id
     */
    public void testUpdatePitDoesNotKeepReplies() throws Exception {
        List<ActionListener<UpdatePitContextResponse>> pending = new CopyOnWriteArrayList<>();
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                pending.add(listener);
            }
        };
        UpdatePhaseOutcome outcome = runUpdatePhase(recorder);
        assertBusy(() -> assertEquals(3, pending.size()));
        List<WeakReference<UpdatePitContextResponse>> replies = new ArrayList<>();
        replies.add(reply(pending.get(0)));
        replies.add(reply(pending.get(1)));
        assertBusy(() -> {
            System.gc();
            for (WeakReference<UpdatePitContextResponse> reply : replies) {
                assertNull("a counted reply is still reachable", reply.get());
            }
        });
        pending.get(2).onResponse(new UpdatePitContextResponse("", 500000, 500000));
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.responses.size());
    }

    private WeakReference<UpdatePitContextResponse> reply(ActionListener<UpdatePitContextResponse> listener) {
        UpdatePitContextResponse response = new UpdatePitContextResponse(pitId, 500000, 500000);
        listener.onResponse(response);
        return new WeakReference<>(response);
    }

    /**
     * The update phase runs on the search pool, not on the thread that completed phase 1, and keeps that thread's context
     */
    public void testUpdatePhaseRunsOnTheSearchPool() throws InterruptedException {
        assertUpdatePhaseRunsOn(ThreadPool.Names.SEARCH);
    }

    /**
     * A PIT over only system indices runs the update phase on the system_read pool, like searches over the PIT
     */
    public void testUpdatePhaseOfSystemIndicesRunsOnTheSystemReadPool() throws InterruptedException {
        // Make every index of the PIT a system index
        Metadata.Builder metadata = Metadata.builder();
        for (ShardId shardId : SearchContextId.decode(namedWriteableRegistry, pitId).shards().keySet()) {
            metadata.put(
                IndexMetadata.builder(shardId.getIndexName())
                    .settings(settings(Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .system(true)
                    .build(),
                false
            );
        }
        when(clusterServiceMock.state().metadata()).thenReturn(metadata.build());
        assertUpdatePhaseRunsOn(ThreadPool.Names.SYSTEM_READ);
    }

    /**
     * Runs the update phase from a thread context with a test header, and checks that every update is sent from the given
     * pool and still sees the header
     */
    private void assertUpdatePhaseRunsOn(String executor) throws InterruptedException {
        List<String> updateThreads = new CopyOnWriteArrayList<>();
        List<String> updateHeaders = new CopyOnWriteArrayList<>();
        UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
            @Override
            void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                updateThreads.add(Thread.currentThread().getName());
                updateHeaders.add(threadPool.getThreadContext().getHeader("test_header"));
                listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
            }
        };
        final UpdatePhaseOutcome outcome;
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader("test_header", "test_value");
            outcome = runUpdatePhase(recorder);
        }
        assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
        assertEquals(1, outcome.responses.size());
        assertEquals(3, updateThreads.size());
        for (String thread : updateThreads) {
            assertThat(thread, containsString("[" + executor + "]"));
        }
        // The forked phase keeps the thread context of the thread that started it
        assertEquals(List.of("test_value", "test_value", "test_value"), updateHeaders);
    }

    /**
     * The update phase picks its executor from the local shards of the PIT, like searches over the PIT do
     */
    public void testUpdatePhaseExecutor() {
        Metadata metadata = Metadata.builder()
            .put(
                IndexMetadata.builder("system")
                    .settings(settings(Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .system(true)
                    .build(),
                false
            )
            .put(IndexMetadata.builder("logs").settings(settings(Version.CURRENT)).numberOfShards(1).numberOfReplicas(0).build(), false)
            .build();
        SearchContextIdForNode local = new SearchContextIdForNode(null, "node_1", new ShardSearchContextId("a", 1));
        SearchContextIdForNode remote = new SearchContextIdForNode("remote", "node_r", new ShardSearchContextId("b", 2));
        ShardId systemShard = new ShardId("system", "uuid1", 0);
        ShardId logsShard = new ShardId("logs", "uuid2", 0);
        ShardId remoteShard = new ShardId("remote_logs", "uuid3", 0);
        ShardId unknownShard = new ShardId("unknown", "uuid4", 0);

        assertEquals(ThreadPool.Names.SYSTEM_READ, CreatePitController.updatePhaseExecutor(Map.of(systemShard, local), metadata));
        assertEquals(ThreadPool.Names.SEARCH, CreatePitController.updatePhaseExecutor(Map.of(logsShard, local), metadata));
        assertEquals(
            ThreadPool.Names.SEARCH,
            CreatePitController.updatePhaseExecutor(Map.of(systemShard, local, logsShard, local), metadata)
        );
        // Shards of remote clusters don't count, so a PIT with no local shard uses system_read like the searches over it
        assertEquals(ThreadPool.Names.SYSTEM_READ, CreatePitController.updatePhaseExecutor(Map.of(remoteShard, remote), metadata));
        assertEquals(
            ThreadPool.Names.SYSTEM_READ,
            CreatePitController.updatePhaseExecutor(Map.of(systemShard, local, remoteShard, remote), metadata)
        );
        assertEquals(ThreadPool.Names.SEARCH, CreatePitController.updatePhaseExecutor(Map.of(unknownShard, local), metadata));
    }

    /**
     * A full search pool rejects the update phase, which fails the request without sending any update and frees all contexts
     */
    public void testRejectedUpdatePhaseFreesAllContexts() throws Exception {
        ThreadPool fullThreadPool = new TestThreadPool(
            getTestName(),
            Settings.builder().put("thread_pool.search.size", 1).put("thread_pool.search.queue_size", 1).build()
        );
        CountDownLatch release = new CountDownLatch(1);
        try {
            // Occupy the only search thread, then the only queue slot
            CountDownLatch running = new CountDownLatch(1);
            fullThreadPool.executor(ThreadPool.Names.SEARCH).execute(() -> {
                running.countDown();
                awaitQuietly(release);
            });
            assertTrue(running.await(10, TimeUnit.SECONDS));
            fullThreadPool.executor(ThreadPool.Names.SEARCH).execute(() -> awaitQuietly(release));
            UpdatePhaseRecorder recorder = new UpdatePhaseRecorder() {
                @Override
                void onUpdate(ActionListener<UpdatePitContextResponse> listener) {
                    listener.onResponse(new UpdatePitContextResponse("", 500000, 500000));
                }
            };
            UpdatePhaseOutcome outcome = runUpdatePhase(recorder, fullThreadPool);
            assertTrue("create PIT did not complete", outcome.latch.await(10, TimeUnit.SECONDS));
            assertEquals(1, outcome.failures.size());
            assertThat(outcome.failures.get(0), instanceOf(OpenSearchRejectedExecutionException.class));
            assertEquals(0, recorder.updates.size());
            assertEquals(3, recorder.freedContexts.size());
        } finally {
            release.countDown();
            ThreadPool.terminate(fullThreadPool, 10, TimeUnit.SECONDS);
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private UpdatePhaseOutcome runUpdatePhase(SearchTransportService searchTransportService) {
        return runUpdatePhase(searchTransportService, threadPool);
    }

    private UpdatePhaseOutcome runUpdatePhase(SearchTransportService searchTransportService, ThreadPool updateThreadPool) {
        CreatePitRequest request = new CreatePitRequest(TimeValue.timeValueDays(1), true);
        request.setIndices(new String[] { "index" });
        CreatePitController controller = new CreatePitController(
            searchTransportService,
            clusterServiceMock,
            transportSearchAction,
            namedWriteableRegistry,
            updateThreadPool
        );
        UpdatePhaseOutcome outcome = new UpdatePhaseOutcome();
        StepListener<SearchResponse> createListener = new StepListener<>();
        controller.executeCreatePit(request, task, createListener, new ActionListener<>() {
            @Override
            public void onResponse(CreatePitResponse response) {
                outcome.responses.add(response);
                outcome.latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                outcome.failures.add(e);
                outcome.latch.countDown();
            }
        });
        createListener.onResponse(searchResponse);
        return outcome;
    }

    private static final class UpdatePhaseOutcome {
        private final List<CreatePitResponse> responses = new CopyOnWriteArrayList<>();
        private final List<Exception> failures = new CopyOnWriteArrayList<>();
        private final CountDownLatch latch = new CountDownLatch(1);
    }

    /**
     * Records the updates and id-only frees that the update phase sends. A free through the PIT id would fail the test.
     */
    private abstract static class UpdatePhaseRecorder extends SearchTransportService {
        private final List<DiscoveryNode> updates = new CopyOnWriteArrayList<>();
        private final List<ShardSearchContextId> freedContexts = new CopyOnWriteArrayList<>();

        UpdatePhaseRecorder() {
            super(null, null);
        }

        abstract void onUpdate(ActionListener<UpdatePitContextResponse> listener);

        @Override
        public void updatePitContext(
            Transport.Connection connection,
            UpdatePitContextRequest request,
            ActionListener<UpdatePitContextResponse> listener
        ) {
            updates.add(connection.getNode());
            onUpdate(listener);
        }

        @Override
        public void sendFreeContext(
            Transport.Connection connection,
            ShardSearchContextId contextId,
            ActionListener<SearchFreeContextResponse> listener
        ) {
            freedContexts.add(contextId);
            listener.onResponse(new SearchFreeContextResponse(true));
        }

        @Override
        public void sendFreePITContexts(
            Transport.Connection connection,
            List<PitSearchContextIdForNode> contextIds,
            ActionListener<DeletePitResponse> listener
        ) {
            throw new AssertionError("contexts must be freed by id");
        }

        @Override
        public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
            return new SearchAsyncActionTests.MockConnection(node);
        }

        @Override
        public RemoteClusterService getRemoteClusterService() {
            return null;
        }
    }
}
