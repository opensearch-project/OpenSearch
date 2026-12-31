/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.ingestion;

import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.Version;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateApplier;
import org.opensearch.cluster.block.ClusterBlockException;
import org.opensearch.cluster.block.ClusterBlocks;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.OperationRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IndexingPressureService;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.index.IngestionWriterFactory;
import org.opensearch.index.VersionType;
import org.opensearch.indices.pollingingest.IngestionWriterService;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.ingest.IngestService;
import org.opensearch.ingest.IngestServiceTests;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.threadpool.ThreadPoolStats;
import org.opensearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportIngestionBulkActionTests extends OpenSearchTestCase {

    private static final String INDEX = "orders";

    private ThreadPool threadPool;
    private TransportService transportService;
    private ClusterService clusterService;
    private IngestService ingestService;
    private IndexingPressureService indexingPressureService;
    private final AtomicInteger pressureReleased = new AtomicInteger();
    private final List<ClusterStateApplier> appliers = new ArrayList<>();
    private final RecordingWriter writer = new RecordingWriter();
    private final AtomicInteger writersCreated = new AtomicInteger();
    // runs before a writer is created, with the index's metadata
    private volatile Consumer<IndexMetadata> beforeCreate = indexMetadata -> {};
    private IngestionWriterService writerService;
    private TransportIngestionBulkAction action;
    private ClusterState state;

    @Before
    public void setUpAction() {
        threadPool = new TestThreadPool(getTestName());
        transportService = mock(TransportService.class);
        clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenAnswer(invocation -> state);
        when(clusterService.localNode()).thenAnswer(invocation -> state.nodes().getLocalNode());
        doAnswer(invocation -> appliers.add(invocation.getArgument(0))).when(clusterService).addStateApplier(any());
        ingestService = spy(IngestServiceTests.createIngestServiceWithProcessors(Collections.emptyMap()));
        indexingPressureService = mock(IndexingPressureService.class);
        when(indexingPressureService.markCoordinatingOperationStarted(any(LongSupplier.class), anyBoolean())).thenReturn(
            (Releasable) pressureReleased::incrementAndGet
        );
        IngestionWriterFactory factory = indexMetadata -> {
            beforeCreate.accept(indexMetadata);
            writersCreated.incrementAndGet();
            return writer;
        };
        // writers are created on another thread, as on a node
        writerService = new IngestionWriterService(Map.of("FILE", factory), () -> state, threadPool.generic());
        action = newAction(threadPool);
        setState(true, true, pullBasedIndex(Settings.EMPTY));
    }

    @After
    public void tearDownAction() {
        writerService.close();
        ThreadPool.terminate(threadPool, 10, java.util.concurrent.TimeUnit.SECONDS);
    }

    public void testWritesEachOperationToItsShardsPartition() throws Exception {
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 20; i++) {
            request.add(new IndexRequest(INDEX).id("doc-" + i).source(Map.of("n", i), XContentType.JSON));
        }
        request.add(new IndexRequest(INDEX).id("routed").routing("r1").source(Map.of("n", 1), XContentType.JSON));
        request.add(new DeleteRequest(INDEX, "doc-3"));

        IngestionBulkResponse response = execute(request);

        assertFalse(response.hasFailures());
        IndexMetadata indexMetadata = state.metadata().index(INDEX);
        assertEquals(request.numberOfActions(), writer.writes.size());
        for (int i = 0; i < request.numberOfActions(); i++) {
            DocWriteRequest<?> item = request.requests().get(i);
            IngestionBulkItemResponse itemResponse = response.getItems().get(i);
            int expected = OperationRouting.generateShardId(indexMetadata, item.id(), item.routing());
            assertEquals(expected, writer.writes.get(i).partition);
            assertEquals(item.id(), writer.writes.get(i).key);
            assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, itemResponse.getResult());
            assertEquals(Integer.valueOf(expected), itemResponse.getPartition());
            assertEquals(writer.writes.get(i).offset, itemResponse.getOffset());
            assertEquals(item.id(), itemResponse.getId());
        }
        assertEquals(1, pressureReleased.get());
    }

    public void testMessagesUseTheDefaultMapperFormat() throws Exception {
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX).add(
            new IndexRequest(INDEX).id("1")
                .routing("r1")
                .version(7)
                .versionType(VersionType.EXTERNAL)
                .source(Map.of("item", "book"), XContentType.JSON)
        )
            .add(new DeleteRequest(INDEX, "2").version(9).versionType(VersionType.EXTERNAL))
            .add(new IndexRequest(INDEX).source(Map.of("msg", "user logged in"), XContentType.JSON));

        IngestionBulkResponse response = execute(request);

        assertEquals(
            Map.of("_id", "1", "_op_type", "index", "_version", "7", "_routing", "r1", "_source", Map.of("item", "book")),
            writer.writes.get(0).messageAsMap()
        );
        assertEquals(Map.of("_id", "2", "_op_type", "delete", "_version", "9"), writer.writes.get(1).messageAsMap());
        assertEquals(Long.valueOf(7), response.getItems().get(0).getVersion());

        // an index operation without an id gets a generated one, as in _bulk; the message carries it
        String generated = response.getItems().get(2).getId();
        assertNotNull(generated);
        assertEquals(generated, writer.writes.get(2).key);
        assertEquals(
            Map.of("_id", generated, "_op_type", "index", "_source", Map.of("msg", "user logged in")),
            writer.writes.get(2).messageAsMap()
        );
    }

    public void testUnsupportedOperationsFailIndividually() throws Exception {
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX).add(
            new IndexRequest(INDEX).id("1").source(Map.of(), XContentType.JSON)
        )
            .add(new IndexRequest(INDEX).id("2").create(true).source(Map.of(), XContentType.JSON))
            .add(new UpdateRequest(INDEX, "3").doc(Map.of("a", 1), XContentType.JSON))
            .add(new IndexRequest("other").id("4").source(Map.of(), XContentType.JSON))
            .add(new IndexRequest(INDEX).id("5").setIfSeqNo(1).setIfPrimaryTerm(1).source(Map.of(), XContentType.JSON))
            .add(new IndexRequest(INDEX).id("6").version(2).versionType(VersionType.EXTERNAL_GTE).source(Map.of(), XContentType.JSON));

        IngestionBulkResponse response = execute(request);

        assertTrue(response.hasFailures());
        List<IngestionBulkItemResponse> items = response.getItems();
        assertFalse(items.get(0).isFailed());
        assertFailure(items.get(1), RestStatus.BAD_REQUEST, "supports only index and delete operations, got [create]");
        assertFailure(items.get(2), RestStatus.BAD_REQUEST, "supports only index and delete operations, got [update]");
        assertFailure(items.get(3), RestStatus.BAD_REQUEST, "writes only to index [orders], got an operation for [other]");
        assertFailure(items.get(4), RestStatus.BAD_REQUEST, "does not support conditional writes");
        assertFailure(items.get(5), RestStatus.BAD_REQUEST, "supports only version_type [external], got [external_gte]");
        assertEquals(1, writer.writes.size());
    }

    public void testRequestsForIndicesThatCannotBeWrittenFail() {
        setState(
            true,
            true,
            pullBasedIndex(Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build())
        );
        Exception e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e), instanceOf(IllegalArgumentException.class));
        assertThat(rootCause(e).getMessage(), containsString("does not accept writes"));

        setState(
            true,
            true,
            pullBasedIndex(Settings.builder().put(IndexMetadata.SETTING_INGESTION_SOURCE_MAPPER_TYPE, "raw_payload").build())
        );
        e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e).getMessage(), containsString("requires [index.ingestion_source.mapper_type] [default]"));

        setState(true, true);
        e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e), instanceOf(IndexNotFoundException.class));

        assertTrue(writer.writes.isEmpty());
        assertEquals(3, pressureReleased.get());
    }

    public void testPipelinesRunLocallyWithoutTheFinalPipeline() throws Exception {
        setState(
            true,
            false,
            pullBasedIndex(
                Settings.builder()
                    .put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default")
                    .put(IndexSettings.FINAL_PIPELINE.getKey(), "final")
                    .build()
            )
        );
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 5; i++) {
            request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("n", i), XContentType.JSON));
        }
        request.add(new DeleteRequest(INDEX, "9"));

        List<DocWriteRequest<?>> processed = new ArrayList<>();
        doAnswer(invocation -> {
            Iterable<DocWriteRequest<?>> items = invocation.getArgument(1);
            items.forEach(processed::add);
            BiConsumer<Integer, Exception> onFailure = invocation.getArgument(2);
            BiConsumer<Thread, Exception> onCompletion = invocation.getArgument(3);
            IntConsumer onDropped = invocation.getArgument(4);
            ((IndexRequest) processed.get(0)).routing("changed-by-pipeline");
            onDropped.accept(1);
            onFailure.accept(2, new IllegalArgumentException("pipeline with id [default] failed"));
            ((IndexRequest) processed.get(3)).index("orders-2026.11.30");
            onCompletion.accept(Thread.currentThread(), null);
            return null;
        }).when(ingestService).executeBulkRequest(anyInt(), any(), any(), any(), any(), anyString());

        IngestionBulkResponse response = execute(request);

        for (DocWriteRequest<?> item : processed) {
            if (item instanceof IndexRequest indexRequest) {
                assertEquals("default", indexRequest.getPipeline());
                assertEquals(IngestService.NOOP_PIPELINE_NAME, indexRequest.getFinalPipeline());
            }
        }
        List<IngestionBulkItemResponse> items = response.getItems();
        IndexMetadata indexMetadata = state.metadata().index(INDEX);
        assertEquals(
            Integer.valueOf(OperationRouting.generateShardId(indexMetadata, "0", "changed-by-pipeline")),
            items.get(0).getPartition()
        );
        assertEquals(IngestionBulkItemResponse.Result.NOOP, items.get(1).getResult());
        assertFailure(items.get(2), RestStatus.BAD_REQUEST, "pipeline with id [default] failed");
        assertFailure(items.get(3), RestStatus.BAD_REQUEST, "a pipeline changed the index from [orders] to [orders-2026.11.30]");
        assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, items.get(4).getResult());
        assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, items.get(5).getResult());
        assertEquals(3, writer.writes.size());
        verify(transportService, never()).sendRequest(any(DiscoveryNode.class), anyString(), any(), any());
    }

    public void testForwardsToAnIngestNodeWhenThisNodeIsNotOne() throws Exception {
        setState(false, true, pullBasedIndex(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default").build()));
        IngestionBulkRequest request = oneDocument();
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        action.doExecute(null, request, future);

        assertBusy(
            () -> verify(transportService).sendRequest(
                eq(state.nodes().get("ingest-node")),
                eq(IngestionBulkAction.NAME),
                eq(request),
                any()
            )
        );
        verify(ingestService, never()).executeBulkRequest(anyInt(), any(), any(), any(), any(), anyString());
        assertTrue(writer.writes.isEmpty());
        assertFalse(future.isDone());
    }

    public void testFailsWithoutIngestNodesWhenAPipelineMustRun() {
        setState(false, false, pullBasedIndex(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default").build()));
        Exception e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e), instanceOf(IllegalStateException.class));
        assertEquals("There are no ingest nodes in this cluster, unable to forward request to an ingest node.", rootCause(e).getMessage());
        assertTrue(writer.writes.isEmpty());
    }

    public void testWritesWithoutPipelinesNeedNoIngestNode() throws Exception {
        // a final pipeline alone runs on the shard, so it needs no ingest node here
        setState(false, false, pullBasedIndex(Settings.builder().put(IndexSettings.FINAL_PIPELINE.getKey(), "final").build()));
        IngestionBulkResponse response = execute(oneDocument());
        assertFalse(response.hasFailures());
        assertEquals(1, writer.writes.size());
        verify(transportService, never()).sendRequest(any(DiscoveryNode.class), anyString(), any(), any());
    }

    public void testWriterFailuresFailTheirItems() throws Exception {
        writer.failWith = new IllegalStateException("stream unavailable");
        IngestionBulkResponse response = execute(oneDocument());
        assertFailure(response.getItems().get(0), RestStatus.INTERNAL_SERVER_ERROR, "stream unavailable");
    }

    public void testUnfinishedWritesTimeOut() throws Exception {
        writer.hold = true;
        IngestionBulkRequest request = oneDocument().timeout(TimeValue.timeValueMillis(50));
        IngestionBulkResponse response = execute(request);

        IngestionBulkItemResponse item = response.getItems().get(0);
        assertEquals(RestStatus.GATEWAY_TIMEOUT, item.status());
        assertThat(item.getFailure(), instanceOf(OpenSearchTimeoutException.class));
        assertThat(item.getFailure().getMessage(), containsString("did not complete within [50ms]; it may still be written"));

        // a late acknowledgement does not change the response that was sent
        writer.releaseAll();
        assertEquals(RestStatus.GATEWAY_TIMEOUT, response.getItems().get(0).status());
    }

    public void testResponseKeepsRequestOrder() throws Exception {
        writer.hold = true;
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 10; i++) {
            request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("n", i), XContentType.JSON));
        }
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        action.doExecute(null, request, future);
        // the writes start on a write thread
        assertBusy(() -> assertEquals(10, writer.writes.size()));
        assertFalse(future.isDone());

        List<Integer> order = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            order.add(i);
        }
        Collections.shuffle(order, random());
        for (int i : order) {
            writer.release(i);
        }

        IngestionBulkResponse response = future.get();
        for (int i = 0; i < 10; i++) {
            assertEquals(Integer.toString(i), response.getItems().get(i).getId());
        }
    }

    public void testTimeoutAnswersEvenWhenOperationsHaveNoIdYet() throws Exception {
        // the first write blocks until the timer has answered, so the second operation has no id when it fires
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX).timeout(TimeValue.timeValueMillis(50))
            .add(new IndexRequest(INDEX).id("1").source(Map.of("n", 1), XContentType.JSON))
            .add(new IndexRequest(INDEX).source(Map.of("n", 2), XContentType.JSON));
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        writer.hold = true;
        writer.beforeWrite = () -> {
            if (writer.writes.isEmpty()) {
                try {
                    assertBusy(() -> assertTrue(future.isDone()), 5, java.util.concurrent.TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }
        };
        action.doExecute(null, request, future);

        IngestionBulkResponse response = future.get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(RestStatus.GATEWAY_TIMEOUT, response.getItems().get(0).status());
        assertThat(response.getItems().get(0).getFailure().getMessage(), containsString("write to partition ["));
        assertEquals(RestStatus.GATEWAY_TIMEOUT, response.getItems().get(1).status());
        assertThat(response.getItems().get(1).getFailure().getMessage(), containsString("write to the stream did not complete"));
    }

    public void testAliasIndexRoutingIsApplied() throws Exception {
        IndexMetadata index = IndexMetadata.builder(pullBasedIndex(Settings.EMPTY))
            .putAlias(AliasMetadata.builder("orders-alias").indexRouting("r1").writeIndex(true).build())
            .build();
        setState(true, true, index);

        IngestionBulkRequest request = new IngestionBulkRequest("orders-alias").add(
            new IndexRequest("orders-alias").id("1").source(Map.of("n", 1), XContentType.JSON)
        ).add(new DeleteRequest("orders-alias", "2"));
        IngestionBulkResponse response = execute(request);

        assertFalse(response.hasFailures());
        assertEquals(Integer.valueOf(OperationRouting.generateShardId(index, "1", "r1")), response.getItems().get(0).getPartition());
        assertEquals(Integer.valueOf(OperationRouting.generateShardId(index, "2", "r1")), response.getItems().get(1).getPartition());
        assertEquals("r1", writer.writes.get(0).messageAsMap().get("_routing"));
        assertEquals("r1", writer.writes.get(1).messageAsMap().get("_routing"));
    }

    public void testRoutingRequiredIndicesNeedRouting() throws Exception {
        IndexMetadata index = IndexMetadata.builder(pullBasedIndex(Settings.EMPTY))
            .putMapping("{\"_routing\":{\"required\":true},\"properties\":{\"n\":{\"type\":\"integer\"}}}")
            .build();
        setState(true, true, index);

        IngestionBulkRequest request = new IngestionBulkRequest(INDEX).add(
            new IndexRequest(INDEX).id("1").source(Map.of("n", 1), XContentType.JSON)
        )
            .add(new DeleteRequest(INDEX, "2"))
            .add(new IndexRequest(INDEX).id("3").routing("r").source(Map.of("n", 3), XContentType.JSON))
            .add(new DeleteRequest(INDEX, "4").routing("r"));
        IngestionBulkResponse response = execute(request);

        assertFailure(response.getItems().get(0), RestStatus.BAD_REQUEST, "routing is required for [orders]/[1]");
        assertFailure(response.getItems().get(1), RestStatus.BAD_REQUEST, "routing is required for [orders]/[2]");
        assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, response.getItems().get(2).getResult());
        assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, response.getItems().get(3).getResult());
        assertEquals(2, writer.writes.size());
    }

    public void testWriteBlocksRejectTheRequest() throws Exception {
        IndexMetadata index = pullBasedIndex(Settings.EMPTY);
        setState(true, true, index);
        state = ClusterState.builder(state).blocks(ClusterBlocks.builder().addGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK)).build();
        Exception e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e), instanceOf(ClusterBlockException.class));
        assertEquals(RestStatus.FORBIDDEN, ((ClusterBlockException) rootCause(e)).status());

        for (Settings blockSettings : List.of(
            Settings.builder().put(IndexMetadata.SETTING_BLOCKS_WRITE, true).build(),
            Settings.builder().put(IndexMetadata.SETTING_READ_ONLY_ALLOW_DELETE, true).build()
        )) {
            IndexMetadata blocked = pullBasedIndex(blockSettings);
            setState(true, true, blocked);
            state = ClusterState.builder(state).blocks(ClusterBlocks.builder().addBlocks(blocked)).build();
            e = expectThrows(Exception.class, () -> execute(oneDocument()));
            assertThat(rootCause(e), instanceOf(ClusterBlockException.class));
        }
        // read_only_allow_delete is set when a node's disk is full, and is retryable, as in _bulk
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ((ClusterBlockException) rootCause(e)).status());
        assertTrue(writer.writes.isEmpty());
    }

    public void testSystemIngestPipelinesAreNotRun() throws Exception {
        // pull-based ingestion runs only the final pipeline on the shard; system pipelines are not run for now
        doAnswer(invocation -> {
            IndexRequest indexRequest = invocation.getArgument(1);
            invocation.callRealMethod();
            indexRequest.setSystemIngestPipeline("system");
            return true;
        }).when(ingestService).resolvePipelines(any(), any(), any());

        assertFalse(execute(oneDocument()).hasFailures());
        verify(ingestService, never()).executeBulkRequest(anyInt(), any(), any(), any(), any(), anyString());
        assertEquals(1, writer.writes.size());
    }

    public void testAnUnsupportedDecoderIsRejected() {
        setState(true, true, pullBasedIndex(Settings.builder().put(IndexMetadata.SETTING_INGESTION_SOURCE_DECODER_TYPE, "avro").build()));
        Exception e = expectThrows(Exception.class, () -> execute(oneDocument()));
        assertThat(rootCause(e).getMessage(), containsString("requires [index.ingestion_source.decoder_type] [xcontent]"));
        assertTrue(writer.writes.isEmpty());
    }

    public void testAForwardedRequestCreatesNoWriter() throws Exception {
        setState(false, true, pullBasedIndex(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default").build()));
        action.doExecute(null, oneDocument(), new PlainActionFuture<>());
        assertBusy(() -> verify(transportService).sendRequest(any(DiscoveryNode.class), eq(IngestionBulkAction.NAME), any(), any()));
        // the ingest node that runs the pipelines writes, so this node needs no writer
        assertEquals(0, writersCreated.get());
    }

    @SuppressWarnings("unchecked")
    public void testWriteOptionsSetByPipelinesAreCheckedAgain() throws Exception {
        setState(true, false, pullBasedIndex(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "default").build()));
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 4; i++) {
            request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("n", i), XContentType.JSON));
        }
        doAnswer(invocation -> {
            List<DocWriteRequest<?>> items = new ArrayList<>();
            ((Iterable<DocWriteRequest<?>>) invocation.getArgument(1)).forEach(items::add);
            BiConsumer<Thread, Exception> onCompletion = invocation.getArgument(3);
            // pipelines can set _if_seq_no, _version_type and _version
            ((IndexRequest) items.get(0)).setIfSeqNo(3).setIfPrimaryTerm(1);
            ((IndexRequest) items.get(1)).version(5).versionType(VersionType.EXTERNAL_GTE);
            ((IndexRequest) items.get(2)).version(5).versionType(VersionType.INTERNAL);
            onCompletion.accept(Thread.currentThread(), null);
            return null;
        }).when(ingestService).executeBulkRequest(anyInt(), any(), any(), any(), any(), anyString());

        IngestionBulkResponse response = execute(request);

        assertFailure(response.getItems().get(0), RestStatus.BAD_REQUEST, "does not support conditional writes");
        assertFailure(response.getItems().get(1), RestStatus.BAD_REQUEST, "supports only version_type [external], got [external_gte]");
        assertTrue(response.getItems().get(2).isFailed());
        assertEquals(RestStatus.BAD_REQUEST, response.getItems().get(2).status());
        assertEquals(IngestionBulkItemResponse.Result.ACCEPTED, response.getItems().get(3).getResult());
        assertEquals(1, writer.writes.size());
    }

    public void testTheResponseIsSentFromThisNodesThreadsInTheRequestsContext() throws Exception {
        writer.hold = true;
        ThreadContext threadContext = threadPool.getThreadContext();
        AtomicReference<String> respondingThread = new AtomicReference<>();
        AtomicReference<List<String>> responseHeader = new AtomicReference<>();
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.addResponseHeader("request", "kept");
            action.doExecute(null, oneDocument(), ActionListener.wrap(response -> {
                respondingThread.set(Thread.currentThread().getName());
                responseHeader.set(threadContext.getResponseHeaders().get("request"));
                future.onResponse(response);
            }, future::onFailure));
        }
        assertBusy(() -> assertEquals(1, writer.writes.size()));
        // the stream's client answers on its own thread, as a Kafka producer's I/O thread does
        Thread io = new Thread(writer::releaseAll, "stream-client-io");
        io.start();
        io.join(10_000);

        future.get(10, TimeUnit.SECONDS);
        assertThat(
            "not sent from the client's thread",
            respondingThread.get(),
            containsString("[" + ThreadPool.Names.INGESTION_WRITE + "]")
        );
        assertEquals("the request's response headers are kept", List.of("kept"), responseHeader.get());
    }

    public void testTheResponseIsSentEvenWhenTheHandOffIsRejected() throws Exception {
        // the writer exists, so the request's first task sends right away; handing the response off is then rejected as
        // OpenSearch executors do
        execute(oneDocument());
        ThreadPool rejecting = spy(threadPool);
        AtomicInteger writeTasks = new AtomicInteger();
        ExecutorService writePool = threadPool.executor(ThreadPool.Names.INGESTION_WRITE);
        doAnswer(invocation -> {
            if (writeTasks.incrementAndGet() == 1) {
                return writePool;
            }
            ExecutorService rejectingPool = mock(ExecutorService.class);
            doAnswer(execute -> {
                execute.<AbstractRunnable>getArgument(0).onRejection(new OpenSearchRejectedExecutionException("rejected"));
                return null;
            }).when(rejectingPool).execute(any());
            return rejectingPool;
        }).when(rejecting).executor(ThreadPool.Names.INGESTION_WRITE);
        writer.writes.clear();
        writer.hold = true;
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        newAction(rejecting).doExecute(null, oneDocument(), future);
        assertBusy(() -> assertEquals(1, writer.writes.size()));
        Thread io = new Thread(writer::releaseAll, "stream-client-io");
        io.start();
        io.join(10_000);
        assertFalse("the client gets its response", future.get(10, TimeUnit.SECONDS).hasFailures());
    }

    public void testTheTimeoutAnswersInTheRequestsContext() throws Exception {
        writer.hold = true;
        ThreadContext threadContext = threadPool.getThreadContext();
        AtomicReference<List<String>> responseHeader = new AtomicReference<>();
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.addResponseHeader("request", "kept");
            action.doExecute(null, oneDocument().timeout(TimeValue.timeValueMillis(100)), ActionListener.wrap(response -> {
                responseHeader.set(threadContext.getResponseHeaders().get("request"));
                future.onResponse(response);
            }, future::onFailure));
        }
        assertFailure(future.get(10, TimeUnit.SECONDS).getItems().get(0), RestStatus.GATEWAY_TIMEOUT, "did not complete within");
        assertEquals(List.of("kept"), responseHeader.get());
    }

    public void testNothingIsSentAfterTheRequestTimedOut() throws Exception {
        // the first send blocks past the request's timeout, as a send waiting for buffer space does
        AtomicInteger calls = new AtomicInteger();
        writer.beforeWrite = () -> {
            if (calls.incrementAndGet() == 1) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        };
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX).timeout(TimeValue.timeValueMillis(100));
        for (int i = 0; i < 5; i++) {
            request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("item", "book"), XContentType.JSON));
        }
        IngestionBulkResponse response = execute(request);
        // the request answered at its timeout while the first send still waited; once that send returns, the loop stops
        assertBusy(() -> {
            assertEquals(1, writer.writes.size());
            assertEquals(0, activeTasks(ThreadPool.Names.INGESTION_WRITE));
        });
        assertEquals(1, calls.get());
        for (int i = 1; i < 5; i++) {
            assertFailure(response.getItems().get(i), RestStatus.GATEWAY_TIMEOUT, "did not complete within");
        }
    }

    private int activeTasks(String pool) {
        for (ThreadPoolStats.Stats stats : threadPool.stats()) {
            if (stats.getName().equals(pool)) {
                return stats.getActive();
            }
        }
        throw new AssertionError("no thread pool [" + pool + "]");
    }

    public void testIndexingPressureRejectsTheRequest() {
        when(indexingPressureService.markCoordinatingOperationStarted(any(LongSupplier.class), anyBoolean())).thenThrow(
            new OpenSearchRejectedExecutionException("rejected execution of coordinating operation")
        );
        expectThrows(OpenSearchRejectedExecutionException.class, () -> action.doExecute(null, oneDocument(), new PlainActionFuture<>()));
        assertTrue(writer.writes.isEmpty());
    }

    public void testCreatingAWriterDoesNotHoldAWriteThread() throws Exception {
        // one thread, so a request waiting on it would hold up every other write
        ThreadPool onePool = new TestThreadPool(
            getTestName() + "-one",
            Settings.builder().put("thread_pool.write.size", 1).put("thread_pool.ingestion_write.size", 1).build()
        );
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        beforeCreate = holdCreation("orders", creating, release);
        try {
            setState(true, true, pullBasedIndex(Settings.EMPTY), pullBasedIndex("other", "uuid2"));
            TransportIngestionBulkAction onePoolAction = newAction(onePool);
            PlainActionFuture<IngestionBulkResponse> slow = new PlainActionFuture<>();
            onePoolAction.doExecute(null, oneDocument(), slow);
            assertTrue(creating.await(10, TimeUnit.SECONDS));

            // a write to another index is not held up by the creation of this index's writer
            PlainActionFuture<IngestionBulkResponse> other = new PlainActionFuture<>();
            onePoolAction.doExecute(null, oneDocument("other"), other);
            IngestionBulkResponse response = other.get(5, TimeUnit.SECONDS);
            assertFalse(response.hasFailures());
        } finally {
            release.countDown();
            ThreadPool.terminate(onePool, 10, TimeUnit.SECONDS);
        }
    }

    public void testTheTimeoutCoversWriterCreation() throws Exception {
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        beforeCreate = holdCreation("orders", creating, release);
        try {
            PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
            action.doExecute(null, oneDocument().timeout(TimeValue.timeValueSeconds(1)), future);
            assertTrue(creating.await(10, TimeUnit.SECONDS));
            // answered at the request's deadline, while the writer is still being created
            IngestionBulkResponse response = future.get(5, TimeUnit.SECONDS);
            assertFailure(response.getItems().get(0), RestStatus.GATEWAY_TIMEOUT, "did not complete within [1s]");
        } finally {
            release.countDown();
        }
        assertBusy(() -> assertEquals(1, writersCreated.get()));
        // nothing is sent for a request that already timed out
        assertTrue(writer.writes.isEmpty());
    }

    public void testATimedOutRequestStopsWaitingForTheWriter() throws Exception {
        AtomicInteger stopped = new AtomicInteger();
        IngestionWriterService counting = spy(writerService);
        doAnswer(invocation -> {
            Runnable stop = (Runnable) invocation.callRealMethod();
            return (Runnable) () -> {
                stopped.incrementAndGet();
                stop.run();
            };
        }).when(counting).getWriter(any(), any());
        TransportIngestionBulkAction countingAction = new TransportIngestionBulkAction(
            threadPool,
            transportService,
            clusterService,
            new ActionFilters(Collections.emptySet()),
            new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)),
            ingestService,
            counting,
            indexingPressureService
        );
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        beforeCreate = holdCreation("orders", creating, release);
        try {
            PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
            countingAction.doExecute(null, oneDocument().timeout(TimeValue.timeValueSeconds(1)), future);
            assertTrue(creating.await(10, TimeUnit.SECONDS));
            future.get(5, TimeUnit.SECONDS);
            // at its timeout the request stops waiting, so it no longer holds on to its documents
            assertEquals(1, stopped.get());
        } finally {
            release.countDown();
        }
    }

    public void testAFullBufferStopsTheRemainingWrites() throws Exception {
        writer.failWith = new OpenSearchRejectedExecutionException("the buffer of partition [0] is full");
        IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
        for (int i = 0; i < 10; i++) {
            request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("item", "book"), XContentType.JSON));
        }
        IngestionBulkResponse response = execute(request);
        // each further send would wait for buffer space again, so the rest fail at once with the same error
        assertEquals(1, writer.writes.size());
        for (IngestionBulkItemResponse item : response.getItems()) {
            assertFailure(item, RestStatus.TOO_MANY_REQUESTS, "the buffer of partition [0] is full");
        }
    }

    public void testAWriterThatThrowsStillAnswersEveryItem() throws Exception {
        // the first request creates the writer on another thread; the second finds it ready
        for (boolean writerReady : new boolean[] { false, true }) {
            writer.writes.clear();
            int before = pressureReleased.get();
            AtomicInteger writes = new AtomicInteger();
            writer.beforeWrite = () -> {
                if (writes.incrementAndGet() == 2) {
                    throw new IllegalStateException("writer bug");
                }
            };
            IngestionBulkRequest request = new IngestionBulkRequest(INDEX);
            for (int i = 0; i < 3; i++) {
                request.add(new IndexRequest(INDEX).id(Integer.toString(i)).source(Map.of("item", "book"), XContentType.JSON));
            }
            PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
            action.doExecute(null, request, future);
            IngestionBulkResponse response = future.get(10, TimeUnit.SECONDS);

            assertFalse("writer ready: " + writerReady, response.getItems().get(0).isFailed());
            assertFailure(response.getItems().get(1), RestStatus.INTERNAL_SERVER_ERROR, "writer bug");
            assertFailure(response.getItems().get(2), RestStatus.INTERNAL_SERVER_ERROR, "writer bug");
            assertEquals(before + 1, pressureReleased.get());
            assertEquals(1, writersCreated.get());
        }
    }

    public void testRequestsWaitingForTheWriterKeepTheirOwnContext() throws Exception {
        ThreadContext threadContext = threadPool.getThreadContext();
        writer.threadContext = threadContext;
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        beforeCreate = holdCreation("orders", creating, release);
        PlainActionFuture<IngestionBulkResponse> first = new PlainActionFuture<>();
        PlainActionFuture<IngestionBulkResponse> second = new PlainActionFuture<>();
        try {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("request", "first");
                action.doExecute(null, oneDocumentWithId("first"), first);
            }
            assertTrue(creating.await(10, TimeUnit.SECONDS));
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("request", "second");
                action.doExecute(null, oneDocumentWithId("second"), second);
            }
            // both requests are waiting for the writer once both tasks on this API's pool have run
            assertBusy(() -> assertEquals(2, completedTasks(ThreadPool.Names.INGESTION_WRITE)));
        } finally {
            release.countDown();
        }
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertEquals("first", writer.contexts.get("first"));
        assertEquals("the second request is sent in its own context", "second", writer.contexts.get("second"));
    }

    private long completedTasks(String pool) {
        for (ThreadPoolStats.Stats stats : threadPool.stats()) {
            if (stats.getName().equals(pool)) {
                return stats.getCompleted();
            }
        }
        throw new AssertionError("no thread pool [" + pool + "]");
    }

    private static Consumer<IndexMetadata> holdCreation(String index, CountDownLatch creating, CountDownLatch release) {
        return indexMetadata -> {
            if (indexMetadata.getIndex().getName().equals(index)) {
                creating.countDown();
                try {
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        };
    }

    private TransportIngestionBulkAction newAction(ThreadPool pool) {
        return new TransportIngestionBulkAction(
            pool,
            transportService,
            clusterService,
            new ActionFilters(Collections.emptySet()),
            new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)),
            ingestService,
            writerService,
            indexingPressureService
        );
    }

    private IngestionBulkRequest oneDocument() {
        return oneDocument(INDEX);
    }

    private IngestionBulkRequest oneDocument(String index) {
        return new IngestionBulkRequest(index).add(new IndexRequest(index).id("1").source(Map.of("item", "book"), XContentType.JSON));
    }

    // a document with the given id, in the test's index
    private IngestionBulkRequest oneDocumentWithId(String id) {
        return new IngestionBulkRequest(INDEX).add(new IndexRequest(INDEX).id(id).source(Map.of("item", "book"), XContentType.JSON));
    }

    private IngestionBulkResponse execute(IngestionBulkRequest request) throws Exception {
        PlainActionFuture<IngestionBulkResponse> future = new PlainActionFuture<>();
        action.doExecute(null, request, future);
        return future.get();
    }

    private static void assertFailure(IngestionBulkItemResponse item, RestStatus status, String message) {
        assertTrue(item.isFailed());
        assertEquals(status, item.status());
        assertThat(item.getFailure().getMessage(), containsString(message));
    }

    private static Throwable rootCause(Exception e) {
        return e instanceof ExecutionException ? e.getCause() : e;
    }

    private static IndexMetadata pullBasedIndex(String name, String uuid) {
        IndexMetadata orders = pullBasedIndex(Settings.builder().put(IndexMetadata.SETTING_INDEX_UUID, uuid).build());
        return IndexMetadata.builder(orders).index(name).build();
    }

    private static IndexMetadata pullBasedIndex(Settings extra) {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, "uuid")
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put(IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.getKey(), "file")
            .put("index.ingestion_source.param.stream", "stream")
            .put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), true)
            .put(extra)
            .build();
        return IndexMetadata.builder(INDEX).settings(settings).numberOfShards(3).numberOfReplicas(0).build();
    }

    private void setState(boolean localIngest, boolean otherIngestNode, IndexMetadata... indices) {
        Set<DiscoveryNodeRole> localRoles = localIngest
            ? Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.INGEST_ROLE)
            : Set.of(DiscoveryNodeRole.DATA_ROLE);
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(new DiscoveryNode("local", buildNewFakeTransportAddress(), Map.of(), localRoles, Version.CURRENT))
            .localNodeId("local");
        if (otherIngestNode) {
            nodes.add(
                new DiscoveryNode(
                    "ingest-node",
                    buildNewFakeTransportAddress(),
                    Map.of(),
                    Set.of(DiscoveryNodeRole.INGEST_ROLE),
                    Version.CURRENT
                )
            );
        }
        Metadata.Builder metadata = Metadata.builder();
        for (IndexMetadata index : indices) {
            metadata.put(index, false);
        }
        ClusterState previous = state == null ? ClusterState.EMPTY_STATE : state;
        state = ClusterState.builder(new ClusterName("test")).nodes(nodes).metadata(metadata).build();
        ClusterChangedEvent event = new ClusterChangedEvent("test", state, previous);
        appliers.forEach(applier -> applier.applyClusterState(event));
    }

    private static class Write {
        final int partition;
        final String key;
        final byte[] message;
        final String offset;
        final ActionListener<IngestionShardPointer> listener;

        Write(int partition, String key, byte[] message, String offset, ActionListener<IngestionShardPointer> listener) {
            this.partition = partition;
            this.key = key;
            this.message = message;
            this.offset = offset;
            this.listener = listener;
        }

        Map<String, Object> messageAsMap() {
            return XContentHelper.convertToMap(new BytesArray(message), false, MediaTypeRegistry.JSON).v2();
        }
    }

    private static class RecordingWriter implements IngestionWriter {
        final List<Write> writes = Collections.synchronizedList(new ArrayList<>());
        // the "request" header of the thread context each key was written in
        final Map<String, String> contexts = new ConcurrentHashMap<>();
        volatile ThreadContext threadContext;
        volatile boolean hold;
        volatile Exception failWith;
        volatile Runnable beforeWrite = () -> {};

        @Override
        public void write(int partition, String key, byte[] message, ActionListener<IngestionShardPointer> listener) {
            if (threadContext != null) {
                contexts.put(key, String.valueOf(threadContext.getHeader("request")));
            }
            beforeWrite.run();
            String offset = Integer.toString(writes.size());
            Write write = new Write(partition, key, message, offset, listener);
            writes.add(write);
            if (hold == false) {
                complete(write);
            }
        }

        void release(int index) {
            complete(writes.get(index));
        }

        void releaseAll() {
            new ArrayList<>(writes).forEach(this::complete);
        }

        private void complete(Write write) {
            if (failWith != null) {
                write.listener.onFailure(failWith);
                return;
            }
            IngestionShardPointer pointer = mock(IngestionShardPointer.class);
            when(pointer.asString()).thenReturn(write.offset);
            write.listener.onResponse(pointer);
        }

        @Override
        public void close() {}
    }
}
