/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.apache.lucene.search.TotalHits;
import org.opensearch.OpenSearchParseException;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.get.MultiGetItemResponse;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.get.MultiGetResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.get.GetResult;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.pipeline.PipelineProcessingContext;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.Client;
import org.junit.Before;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.ArgumentCaptor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class SourceFromIndexResponseProcessorTests extends OpenSearchTestCase {
    private Client client;

    @Before
    public void setupClient() {
        client = mock(Client.class);
    }

    private SourceFromIndexResponseProcessor processor(boolean ignoreMissing) {
        return new SourceFromIndexResponseProcessor("tag", "desc", false, client, "src", ignoreMissing, null);
    }

    private SourceFromIndexResponseProcessor processorForTarget(String targetIndex) {
        return new SourceFromIndexResponseProcessor("tag", "desc", false, client, "src", true, targetIndex);
    }

    private static SearchResponse responseOf(SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1.0f);
        return new SearchResponse(new InternalSearchResponse(searchHits, null, null, null, false, false, 0), null, 1, 1, 0, 10, null, null);
    }

    private static SearchHit hitOf(int docId, String id, String index) {
        SearchHit hit = new SearchHit(docId, id, Collections.emptyMap(), Collections.emptyMap());
        hit.shard(new SearchShardTarget("node", new ShardId(index, "_na_", 0), null, OriginalIndices.NONE));
        return hit;
    }

    private static SearchResponse response(String... ids) {
        SearchHit[] hits = new SearchHit[ids.length];
        for (int i = 0; i < ids.length; i++) {
            hits[i] = new SearchHit(i, ids[i], Collections.emptyMap(), Collections.emptyMap());
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(ids.length, TotalHits.Relation.EQUAL_TO), 1.0f);
        return new SearchResponse(new InternalSearchResponse(searchHits, null, null, null, false, false, 0), null, 1, 1, 0, 10, null, null);
    }

    private static MultiGetItemResponse found(String id, String json) {
        return new MultiGetItemResponse(
            new GetResponse(new GetResult("src", id, 0, 1, 1, true, new BytesArray(json), Collections.emptyMap(), Collections.emptyMap())),
            null
        );
    }

    private static MultiGetItemResponse missing(String id) {
        return new MultiGetItemResponse(
            new GetResponse(new GetResult("src", id, -2, 0, -1, false, null, Collections.emptyMap(), Collections.emptyMap())),
            null
        );
    }

    private void answerMultiGet(MultiGetItemResponse... items) {
        doAnswer(invocation -> {
            ActionListener<MultiGetResponse> listener = invocation.getArgument(1);
            listener.onResponse(new MultiGetResponse(items));
            return null;
        }).when(client).multiGet(any(MultiGetRequest.class), any());
    }

    private SearchResponse run(SourceFromIndexResponseProcessor processor, SearchRequest request, SearchResponse response) {
        AtomicReference<SearchResponse> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        processor.processResponseAsync(request, response, new PipelineProcessingContext(), ActionListener.wrap(result::set, failure::set));
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        return result.get();
    }

    public void testSourceIsFilledFromSourceIndex() {
        answerMultiGet(found("a", "{\"name\":\"alice\",\"extra\":1}"), found("b", "{\"name\":\"bob\"}"));
        SearchResponse response = run(processor(true), new SearchRequest(), response("a", "b"));
        SearchHit[] hits = response.getHits().getHits();
        assertEquals(Map.of("name", "alice", "extra", 1), hits[0].getSourceAsMap());
        assertEquals(Map.of("name", "bob"), hits[1].getSourceAsMap());

        ArgumentCaptor<MultiGetRequest> captor = ArgumentCaptor.forClass(MultiGetRequest.class);
        verify(client).multiGet(captor.capture(), any());
        assertEquals(2, captor.getValue().getItems().size());
        assertEquals("src", captor.getValue().getItems().get(0).index());
        assertEquals("a", captor.getValue().getItems().get(0).id());
        assertEquals("b", captor.getValue().getItems().get(1).id());
        // realtime, so that each get goes to the primary of the source shard
        assertTrue(captor.getValue().realtime());
    }

    public void testMissingDocumentIsIgnoredByDefault() {
        answerMultiGet(found("a", "{\"n\":1}"), missing("b"));
        SearchHit[] hits = run(processor(true), new SearchRequest(), response("a", "b")).getHits().getHits();
        assertTrue(hits[0].hasSource());
        assertFalse(hits[1].hasSource());
    }

    public void testMissingDocumentFailsWhenNotIgnored() {
        answerMultiGet(missing("a"));
        AtomicReference<Exception> failure = new AtomicReference<>();
        processor(false).processResponseAsync(
            new SearchRequest(),
            response("a"),
            new PipelineProcessingContext(),
            ActionListener.wrap(r -> fail("expected failure"), failure::set)
        );
        assertTrue(failure.get() instanceof IllegalStateException);
        assertTrue(failure.get().getMessage().contains("not found"));
    }

    public void testGetFailureFailsTheResponse() {
        answerMultiGet(new MultiGetItemResponse(null, new MultiGetResponse.Failure("src", "a", new IllegalArgumentException("boom"))));
        AtomicReference<Exception> failure = new AtomicReference<>();
        processor(true).processResponseAsync(
            new SearchRequest(),
            response("a"),
            new PipelineProcessingContext(),
            ActionListener.wrap(r -> fail("expected failure"), failure::set)
        );
        assertTrue(failure.get().getMessage().contains("boom"));
    }

    public void testMultiGetRequestFailureIsPropagated() {
        doAnswer(invocation -> {
            ActionListener<MultiGetResponse> listener = invocation.getArgument(1);
            listener.onFailure(new OpenSearchParseException("down"));
            return null;
        }).when(client).multiGet(any(MultiGetRequest.class), any());
        AtomicReference<Exception> failure = new AtomicReference<>();
        processor(true).processResponseAsync(
            new SearchRequest(),
            response("a"),
            new PipelineProcessingContext(),
            ActionListener.wrap(r -> fail("expected failure"), failure::set)
        );
        assertTrue(failure.get() instanceof OpenSearchParseException);
    }

    public void testNoHitsSkipsTheLookup() {
        SearchResponse response = response();
        assertSame(response, run(processor(true), new SearchRequest(), response));
        verify(client, never()).multiGet(any(MultiGetRequest.class), any());
    }

    public void testSourceDisabledByRequestSkipsTheLookup() {
        SearchRequest request = new SearchRequest().source(new SearchSourceBuilder().fetchSource(false));
        SearchHit[] hits = run(processor(true), request, response("a")).getHits().getHits();
        assertFalse(hits[0].hasSource());
        verify(client, never()).multiGet(any(MultiGetRequest.class), any());
    }

    public void testSourceFilteringOfTheRequestIsForwarded() {
        answerMultiGet(found("a", "{\"keep\":1}"));
        FetchSourceContext context = new FetchSourceContext(true, new String[] { "keep" }, new String[] { "drop" });
        SearchRequest request = new SearchRequest().source(new SearchSourceBuilder().fetchSource(context));
        run(processor(true), request, response("a"));

        ArgumentCaptor<MultiGetRequest> captor = ArgumentCaptor.forClass(MultiGetRequest.class);
        verify(client).multiGet(captor.capture(), any());
        assertEquals(context, captor.getValue().getItems().get(0).fetchSourceContext());
    }

    public void testOnlyHitsOfTheTargetIndexAreFilled() {
        answerMultiGet(found("a", "{\"n\":1}"));
        SearchHit[] hits = run(processorForTarget("dst"), new SearchRequest(), responseOf(hitOf(0, "a", "dst"), hitOf(1, "a", "other")))
            .getHits()
            .getHits();
        assertTrue(hits[0].hasSource());
        assertFalse(hits[1].hasSource());

        ArgumentCaptor<MultiGetRequest> captor = ArgumentCaptor.forClass(MultiGetRequest.class);
        verify(client).multiGet(captor.capture(), any());
        assertEquals(1, captor.getValue().getItems().size());
    }

    public void testTargetIndexPatternCoversRebuiltTargets() {
        answerMultiGet(found("a", "{\"n\":1}"), found("b", "{\"n\":2}"));
        SearchHit[] hits = run(
            processorForTarget("events-*"),
            new SearchRequest(),
            responseOf(hitOf(0, "a", "events-v2"), hitOf(1, "b", "events-v3"), hitOf(2, "c", "other"))
        ).getHits().getHits();
        assertTrue(hits[0].hasSource());
        assertTrue(hits[1].hasSource());
        assertFalse(hits[2].hasSource());
    }

    public void testNoHitOfTheTargetIndexSkipsTheLookup() {
        run(processorForTarget("dst"), new SearchRequest(), responseOf(hitOf(0, "a", "other")));
        verify(client, never()).multiGet(any(MultiGetRequest.class), any());
    }

    public void testHitsWithoutIdAreSkipped() {
        // stored_fields=_none_ returns hits without an _id
        answerMultiGet(found("b", "{\"n\":2}"));
        SearchHit noId = new SearchHit(0, null, Collections.emptyMap(), Collections.emptyMap());
        SearchHit[] hits = run(
            processor(true),
            new SearchRequest(),
            responseOf(noId, new SearchHit(1, "b", Collections.emptyMap(), Collections.emptyMap()))
        ).getHits().getHits();
        assertFalse(hits[0].hasSource());
        assertTrue(hits[1].hasSource());

        run(processor(true), new SearchRequest(), responseOf(new SearchHit(0, null, Collections.emptyMap(), Collections.emptyMap())));
        verify(client).multiGet(any(MultiGetRequest.class), any());
    }

    public void testStoredFieldsWithoutSourceSkipTheLookup() {
        // stored_fields that do not name _source make the fetch phase return no _source
        SearchRequest request = new SearchRequest().source(new SearchSourceBuilder().storedField("name"));
        SearchHit[] hits = run(processor(true), request, response("a")).getHits().getHits();
        assertFalse(hits[0].hasSource());
        verify(client, never()).multiGet(any(MultiGetRequest.class), any());
    }

    public void testScriptFieldsAloneSkipTheLookup() {
        SearchRequest request = new SearchRequest().source(
            new SearchSourceBuilder().scriptField("f", new org.opensearch.script.Script("1"))
        );
        run(processor(true), request, response("a"));
        verify(client, never()).multiGet(any(MultiGetRequest.class), any());
    }

    public void testSourceIsRequestedByRules() {
        assertTrue(SourceFromIndexResponseProcessor.isSourceRequested(null));
        assertTrue(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder()));
        assertTrue(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder().storedField("_source")));
        assertTrue(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder().storedField("name").fetchSource(true)));
        assertTrue(
            SourceFromIndexResponseProcessor.isSourceRequested(
                new SearchSourceBuilder().scriptField("f", new org.opensearch.script.Script("1")).fetchSource(true)
            )
        );
        assertFalse(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder().fetchSource(false)));
        assertFalse(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder().storedField("name")));
        assertFalse(SourceFromIndexResponseProcessor.isSourceRequested(new SearchSourceBuilder().storedField("_none_")));
    }

    public void testHitsOfRemoteClustersAreSkipped() {
        answerMultiGet(found("b", "{\"n\":2}"));
        SearchHit remote = new SearchHit(0, "a", Collections.emptyMap(), Collections.emptyMap());
        remote.shard(new SearchShardTarget("node", new ShardId("dst", "_na_", 0), "remote", OriginalIndices.NONE));
        SearchHit[] hits = run(processor(true), new SearchRequest(), responseOf(remote, hitOf(1, "b", "dst"))).getHits().getHits();
        assertFalse(hits[0].hasSource());
        assertTrue(hits[1].hasSource());

        ArgumentCaptor<MultiGetRequest> captor = ArgumentCaptor.forClass(MultiGetRequest.class);
        verify(client).multiGet(captor.capture(), any());
        assertEquals(1, captor.getValue().getItems().size());
        assertEquals("b", captor.getValue().getItems().get(0).id());
    }

    public void testHitsOfTheLocalPartOfACrossClusterSearchAreFilled() {
        // with ccs_minimize_roundtrips the local part runs as a sub-request whose cluster alias is the empty string
        answerMultiGet(found("a", "{\"n\":1}"));
        SearchHit local = new SearchHit(0, "a", Collections.emptyMap(), Collections.emptyMap());
        local.shard(new SearchShardTarget("node", new ShardId("dst", "_na_", 0), "", OriginalIndices.NONE));
        SearchHit[] hits = run(processor(false), new SearchRequest(), responseOf(local)).getHits().getHits();
        assertTrue(hits[0].hasSource());
        assertEquals(Map.of("n", 1), hits[0].getSourceAsMap());
        verify(client).multiGet(any(MultiGetRequest.class), any());
    }

    public void testRoutingOfTheHitIsForwarded() {
        answerMultiGet(found("a", "{\"n\":1}"), found("b", "{\"n\":2}"));
        SearchHit routed = new SearchHit(
            0,
            "a",
            Collections.emptyMap(),
            Map.of("_routing", new org.opensearch.common.document.DocumentField("_routing", java.util.List.of("user1")))
        );
        SearchHit plain = new SearchHit(1, "b", Collections.emptyMap(), Collections.emptyMap());
        run(processor(true), new SearchRequest(), responseOf(routed, plain));

        ArgumentCaptor<MultiGetRequest> captor = ArgumentCaptor.forClass(MultiGetRequest.class);
        verify(client).multiGet(captor.capture(), any());
        assertEquals("user1", captor.getValue().getItems().get(0).routing());
        assertNull(captor.getValue().getItems().get(1).routing());
    }

    public void testMismatchedNumberOfMultiGetResponsesFails() {
        answerMultiGet(found("a", "{\"n\":1}"));
        AtomicReference<Exception> failure = new AtomicReference<>();
        processor(true).processResponseAsync(
            new SearchRequest(),
            response("a", "b"),
            new PipelineProcessingContext(),
            ActionListener.wrap(r -> fail("expected failure"), failure::set)
        );
        assertTrue(failure.get() instanceof IllegalStateException);
    }

    public void testFactoryRejectsPatternsAndListsAsSourceIndex() {
        SourceFromIndexResponseProcessor.Factory factory = new SourceFromIndexResponseProcessor.Factory(client);
        for (String invalid : new String[] { "src-*", "a,b", " " }) {
            Exception e = expectThrows(
                OpenSearchParseException.class,
                () -> factory.create(
                    Collections.emptyMap(),
                    "tag",
                    "desc",
                    false,
                    new java.util.HashMap<>(Map.of("source_index", invalid)),
                    null
                )
            );
            assertTrue(e.getMessage().contains("source_index"));
        }
        expectThrows(
            OpenSearchParseException.class,
            () -> factory.create(
                Collections.emptyMap(),
                "tag",
                "desc",
                false,
                new java.util.HashMap<>(Map.of("source_index", "src", "target_index", "")),
                null
            )
        );
    }

    public void testSynchronousProcessingIsNotSupported() {
        expectThrows(UnsupportedOperationException.class, () -> processor(true).processResponse(new SearchRequest(), response("a")));
    }

    public void testFactory() throws Exception {
        SourceFromIndexResponseProcessor.Factory factory = new SourceFromIndexResponseProcessor.Factory(client);
        SourceFromIndexResponseProcessor created = factory.create(
            Collections.emptyMap(),
            "tag",
            "desc",
            false,
            new java.util.HashMap<>(Map.of("source_index", "src", "ignore_missing", false, "target_index", "dst")),
            null
        );
        assertEquals(SourceFromIndexResponseProcessor.TYPE, created.getType());
    }

    public void testFactoryRequiresSourceIndex() {
        SourceFromIndexResponseProcessor.Factory factory = new SourceFromIndexResponseProcessor.Factory(client);
        Exception e = expectThrows(
            Exception.class,
            () -> factory.create(Collections.emptyMap(), "tag", "desc", false, new java.util.HashMap<>(), null)
        );
        assertTrue(e.getMessage().contains("source_index"));
    }
}
