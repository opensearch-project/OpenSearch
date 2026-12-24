/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.apache.lucene.search.TotalHits;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.NoShardAvailableActionException;
import org.opensearch.action.admin.indices.refresh.RefreshAction;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.admin.indices.stats.IndicesStatsAction;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.UncategorizedExecutionException;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.action.support.DefaultShardOperationFailedException;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IngestionShardConsumer.ReadResult;
import org.opensearch.indices.pollingingest.IngestionUtils;
import org.opensearch.plugins.Plugin;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.test.OpenSearchSingleNodeTestCase;
import org.opensearch.transport.RemoteTransportException;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.FilterClient;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests the consumer against a real source index.
 */
public class IndexPartitionConsumerTests extends OpenSearchSingleNodeTestCase {
    private static final String SRC = "src";

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Collections.singleton(IndexIngestionPlugin.class);
    }

    private void createSource() {
        // mapping disabled: the documents are only stored, never indexed
        createIndexWithMappingSource(
            SRC,
            Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0).build(),
            "{\"enabled\":false}"
        );
    }

    private void indexDoc(String id, String json) {
        client().prepareIndex(SRC)
            .setId(id)
            .setSource(json, MediaTypeRegistry.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private IndexPartitionConsumer consumer(Map<String, Object> extraParams) {
        java.util.HashMap<String, Object> params = new java.util.HashMap<>(extraParams);
        params.putIfAbsent("source_index", SRC);
        params.putIfAbsent("idle_poll_interval", "0ms");
        return new IndexPartitionConsumer(client(), new IndexSourceConfig(100, params), 0);
    }

    private static Map<String, Object> payload(ReadResult<IndexOffset, IndexMessage> result) {
        return IngestionUtils.getParsedPayloadMap(result.getMessage().getPayload());
    }

    public void testReadsDocumentsInOrderAsIndexOperations() throws Exception {
        createSource();
        indexDoc("a", "{\"name\":\"alice\",\"unmapped\":{\"x\":1}}");
        indexDoc("b", "{\"name\":\"bob\"}");
        indexDoc("c", "{\"name\":\"carol\"}");

        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(new IndexOffset(0), true, 10, 10_000);
            assertEquals(3, results.size());
            assertEquals(List.of(0L, 1L, 2L), results.stream().map(r -> r.getPointer().getSeqNo()).toList());

            Map<String, Object> first = payload(results.get(0));
            assertEquals("a", first.get("_id"));
            assertEquals("index", first.get("_op_type"));
            assertEquals(Map.of("name", "alice", "unmapped", Map.of("x", 1)), first.get("_source"));
            assertEquals("c", payload(results.get(2)).get("_id"));
            assertNotNull(results.get(0).getMessage().getTimestamp());
        }
    }

    public void testReadFailsOnceTheSourceIsNoLongerAllowed() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        java.util.concurrent.atomic.AtomicBoolean allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
        IndexSourceConfig config = new IndexSourceConfig(100, Map.of("source_index", SRC, "idle_poll_interval", "0ms"));
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client(), config, 0, allowed::get)) {
            assertEquals(1, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
            allowed.set(false);
            expectThrows(IllegalStateException.class, () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000));
            expectThrows(IllegalStateException.class, () -> consumer.readNext(10, 10_000));
        }
    }

    public void testDeterministicSearchFailureIsNotSwallowed() throws Exception {
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.max_result_window", 1)
                .build(),
            "{\"enabled\":false}"
        );
        indexDoc("a", "{\"n\":1}");
        indexDoc("b", "{\"n\":2}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            // the batch size (100) exceeds the result window: every retry would fail the same way
            expectThrows(
                org.opensearch.action.search.SearchPhaseExecutionException.class,
                () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000)
            );
        }
    }

    public void testIncludeStart() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        indexDoc("b", "{\"n\":2}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(2, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
            List<ReadResult<IndexOffset, IndexMessage>> excluded = consumer.readNext(new IndexOffset(0), false, 10, 10_000);
            assertEquals(1, excluded.size());
            assertEquals(1L, excluded.get(0).getPointer().getSeqNo());
        }
    }

    public void testPagingWithMaxMessagesAndContinuation() throws Exception {
        createSource();
        for (int i = 0; i < 5; i++) {
            indexDoc("id" + i, "{\"n\":" + i + "}");
        }
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            expectThrows(IllegalStateException.class, () -> consumer.readNext(10, 10_000));

            List<ReadResult<IndexOffset, IndexMessage>> page = consumer.readNext(new IndexOffset(0), true, 2, 10_000);
            assertEquals(List.of("id0", "id1"), page.stream().map(r -> payload(r).get("_id")).toList());
            page = consumer.readNext(2, 10_000);
            assertEquals(List.of("id2", "id3"), page.stream().map(r -> payload(r).get("_id")).toList());
            page = consumer.readNext(2, 10_000);
            assertEquals(List.of("id4"), page.stream().map(r -> payload(r).get("_id")).toList());
            assertTrue(consumer.readNext(2, 10_000).isEmpty());

            // documents appended later are picked up from where the consumer stopped
            indexDoc("id5", "{\"n\":5}");
            page = consumer.readNext(10, 10_000);
            assertEquals(List.of("id5"), page.stream().map(r -> payload(r).get("_id")).toList());
        }
    }

    public void testEmptyReadSetsThePositionForTheNextRead() throws Exception {
        createSource();
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            assertTrue(consumer.readNext(10, 10_000).isEmpty());
            indexDoc("a", "{\"n\":1}");
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(10, 10_000);
            assertEquals(1, results.size());
            assertEquals(0L, results.get(0).getPointer().getSeqNo());
        }
    }

    public void testUpdatedDocumentIsReadAgainWithTheSameId() throws Exception {
        createSource();
        indexDoc("a", "{\"v\":1}");
        indexDoc("a", "{\"v\":2}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(new IndexOffset(0), true, 10, 10_000);
            // the overwritten version no longer exists in the source index; only the latest one is produced
            assertEquals(1, results.size());
            assertEquals(Map.of("v", 2), payload(results.get(0)).get("_source"));
            assertEquals(1L, results.get(0).getPointer().getSeqNo());
        }
    }

    public void testDeletedDocumentsAreNotProduced() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        indexDoc("b", "{\"n\":2}");
        client().prepareDelete(SRC, "a").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(new IndexOffset(0), true, 10, 10_000);
            assertEquals(1, results.size());
            assertEquals("b", payload(results.get(0)).get("_id"));
            assertTrue(results.stream().noneMatch(r -> "delete".equals(payload(r).get("_op_type"))));
        }
    }

    public void testEmptySource() throws Exception {
        createSource();
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            assertEquals(new IndexOffset(0), consumer.latestPointer());
            assertEquals(new IndexOffset(0), consumer.earliestPointer());
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
    }

    public void testLatestPointerAndLag() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        indexDoc("b", "{\"n\":2}");
        indexDoc("c", "{\"n\":3}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(new IndexOffset(3), consumer.latestPointer());
            assertEquals(3, consumer.getPointerBasedLag(new IndexOffset(0)));
            consumer.readNext(new IndexOffset(0), true, 2, 10_000);
            assertEquals(1, consumer.getPointerBasedLag(new IndexOffset(0)));
            consumer.readNext(10, 10_000);
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
    }

    public void testPointerFromOffset() throws Exception {
        createSource();
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(new IndexOffset(17), consumer.pointerFromOffset("17"));
            expectThrows(NumberFormatException.class, () -> consumer.pointerFromOffset("x"));
        }
    }

    public void testTimestampResetIsNotSupported() throws Exception {
        createSource();
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            expectThrows(UnsupportedOperationException.class, () -> consumer.pointerFromTimestampMillis(System.currentTimeMillis()));
        }
    }

    public void testMissingSourceIndex() throws Exception {
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            expectThrows(IndexNotFoundException.class, () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000));
        }
    }

    public void testSourceMustBeStoredInTheSourceIndex() throws Exception {
        createIndexWithMappingSource(
            SRC,
            Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0).build(),
            "{\"_source\":{\"enabled\":false}}"
        );
        indexDoc("a", "{\"n\":1}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000)
            );
            assertTrue(e.getMessage().contains("_source"));
        }
    }

    public void testShardWithoutAPrimaryInTheSourceIndex() throws Exception {
        createSource();
        try (
            IndexPartitionConsumer consumer = new IndexPartitionConsumer(
                client(),
                new IndexSourceConfig(100, Map.of("source_index", SRC)),
                5
            )
        ) {
            // transient: the poller would pause the shard on an exception
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            expectThrows(IllegalStateException.class, consumer::verifyAvailable);
            assertEquals(-1, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
    }

    public void testDocumentsNotYetRefreshedInTheSourceAreRead() throws Exception {
        // the source never refreshes on its own; the consumer must make the documents searchable
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.refresh_interval", "-1")
                .build(),
            "{\"enabled\":false}"
        );
        for (int i = 0; i < 5; i++) {
            client().prepareIndex(SRC).setId("id" + i).setSource("{\"n\":" + i + "}", MediaTypeRegistry.JSON).get();
        }
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(5, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
        }
    }

    private Client countingRefreshes(java.util.concurrent.atomic.AtomicInteger refreshes) {
        return intercepting(client(), (action, request) -> {
            if (action == RefreshAction.INSTANCE) {
                refreshes.incrementAndGet();
            }
            return null;
        });
    }

    public void testScheduledRefreshesOfTheSourceAreAwaitedNotForced() throws Exception {
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.refresh_interval", "100ms")
                .build(),
            "{\"enabled\":false}"
        );
        for (int i = 0; i < 5; i++) {
            client().prepareIndex(SRC).setId("id" + i).setSource("{\"n\":" + i + "}", MediaTypeRegistry.JSON).get();
        }
        java.util.concurrent.atomic.AtomicInteger refreshes = new java.util.concurrent.atomic.AtomicInteger();
        try (
            IndexPartitionConsumer consumer = new IndexPartitionConsumer(
                countingRefreshes(refreshes),
                config(),
                0,
                () -> true,
                null,
                () -> TimeValue.timeValueMillis(100)
            )
        ) {
            List<Long> read = new java.util.ArrayList<>(seqNos(consumer.readNext(new IndexOffset(0), true, 10, 10_000)));
            // under steady ingestion the scheduled refreshes keep coming; a quiet source would need one forced refresh at the tail
            assertBusy(() -> {
                client().prepareIndex(SRC).setSource("{\"n\":0}", MediaTypeRegistry.JSON).get();
                read.addAll(seqNos(consumer.readNext(10, 10_000)));
                assertTrue(read.size() >= 5);
            }, 30, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), read.subList(0, 5));
            assertEquals(0, refreshes.get());
        }
    }

    public void testSourceWithoutScheduledRefreshesIsRefreshedByTheConsumer() throws Exception {
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.refresh_interval", "-1")
                .build(),
            "{\"enabled\":false}"
        );
        client().prepareIndex(SRC).setId("a").setSource("{\"n\":1}", MediaTypeRegistry.JSON).get();
        java.util.concurrent.atomic.AtomicInteger refreshes = new java.util.concurrent.atomic.AtomicInteger();
        try (
            IndexPartitionConsumer consumer = new IndexPartitionConsumer(
                countingRefreshes(refreshes),
                config(),
                0,
                () -> true,
                null,
                () -> TimeValue.MINUS_ONE
            )
        ) {
            assertEquals(List.of(0L), seqNos(consumer.readNext(new IndexOffset(0), true, 10, 10_000)));
            assertEquals(1, refreshes.get());
        }
    }

    public void testRefreshIsForcedWhenAScheduledOneDoesNotComeInTime() throws Exception {
        // the source never refreshes although the consumer is told that it does, like a search-idle shard
        createIndexWithMappingSource(
            SRC,
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.refresh_interval", "-1")
                .build(),
            "{\"enabled\":false}"
        );
        client().prepareIndex(SRC).setId("a").setSource("{\"n\":1}", MediaTypeRegistry.JSON).get();
        java.util.concurrent.atomic.AtomicInteger refreshes = new java.util.concurrent.atomic.AtomicInteger();
        try (
            IndexPartitionConsumer consumer = new IndexPartitionConsumer(
                countingRefreshes(refreshes),
                config(),
                0,
                () -> true,
                null,
                () -> TimeValue.timeValueMillis(10)
            )
        ) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            assertEquals(0, refreshes.get());
            List<Long> read = new java.util.ArrayList<>();
            assertBusy(() -> {
                read.addAll(seqNos(consumer.readNext(10, 10_000)));
                assertEquals(List.of(0L), read);
            }, 30, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, refreshes.get());
        }
    }

    public void testLagCountsLiveDocumentsNotOverwrittenOperations() throws Exception {
        createSource();
        for (int round = 0; round < 3; round++) {
            for (int i = 0; i < 3; i++) {
                indexDoc("id" + i, "{\"n\":" + round + "}");
            }
        }
        // 9 operations, 3 live documents; the consumer has not read yet, so the source is not known to be searchable
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(9, consumer.getPointerBasedLag(new IndexOffset(0)));
            assertEquals(3, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(0)));
            indexDoc("id0", "{\"n\":9}");
            indexDoc("id0", "{\"n\":10}");
            // searchable bound is behind: the two new operations count as operations
            assertEquals(2, consumer.getPointerBasedLag(new IndexOffset(0)));
            assertEquals(1, consumer.readNext(10, 10_000).size());
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
    }

    public void testTrailingDeleteIsSkippedAndStartsTheIdlePeriod() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        indexDoc("b", "{\"n\":2}");
        client().prepareDelete(SRC, "b").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        // _seq_no 0 = a, 1 = b, 2 = the delete of b
        try (IndexPartitionConsumer consumer = consumer(Map.of("idle_poll_interval", "1h"))) {
            // [1, 2] holds no live document: nothing is produced, the position moves past the delete and the consumer idles
            assertTrue(consumer.readNext(new IndexOffset(1), true, 10, 10_000).isEmpty());
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(1)));
            indexDoc("c", "{\"n\":3}");
            assertTrue(consumer.readNext(10, 10_000).isEmpty()); // not sent to the source during the idle period
            // the next write is read from the position after the delete
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(new IndexOffset(3), true, 10, 10_000);
            assertEquals(List.of(3L), results.stream().map(r -> r.getPointer().getSeqNo()).toList());
        }
    }

    public void testIdleIntervalSuppressesRequestsWhileCaughtUp() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        try (IndexPartitionConsumer consumer = consumer(Map.of("idle_poll_interval", "1h"))) {
            assertEquals(1, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
            assertTrue(consumer.readNext(10, 10_000).isEmpty()); // caught up: starts the idle period
            indexDoc("b", "{\"n\":2}");
            assertTrue(consumer.readNext(10, 10_000).isEmpty()); // not sent to the source during the idle period
            // an explicit position is always read
            assertEquals(1, consumer.readNext(new IndexOffset(1), true, 10, 10_000).size());
        }
    }

    public void testLagIsUnknownWhenTheSourceIsMissing() throws Exception {
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(-1, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
    }

    /**
     * A client that answers every search with the given response while it is set, and delegates otherwise.
     */
    private static Client clientAnsweringSearchesWith(Client delegate, AtomicReference<SearchResponse> searchResponse) {
        return new FilterClient(delegate) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                SearchResponse override = searchResponse.get();
                if (action == SearchAction.INSTANCE && override != null) {
                    listener.onResponse((Response) override);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    /**
     * An incomplete response that still carries a hit with a high _seq_no, as a search does when the lower values were not scanned.
     */
    private static SearchResponse incompleteResponse(boolean timedOut, ShardSearchFailure[] failures) {
        SearchHit hit = new SearchHit(0, "late", null, null);
        hit.sourceRef(new BytesArray("{\"n\":2}"));
        hit.setSeqNo(2);
        SearchHits hits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f);
        InternalSearchResponse internal = new InternalSearchResponse(hits, null, null, null, timedOut, null, 1);
        return new SearchResponse(internal, null, 1, failures.length == 0 ? 1 : 0, 0, 1, failures, SearchResponse.Clusters.EMPTY);
    }

    private void assertIncompleteSearchDoesNotAdvance(SearchResponse incomplete) throws Exception {
        createSource();
        for (int i = 0; i < 3; i++) {
            indexDoc("id" + i, "{\"n\":" + i + "}");
        }
        AtomicReference<SearchResponse> searchResponse = new AtomicReference<>(incomplete);
        IndexSourceConfig config = new IndexSourceConfig(100, Map.of("source_index", SRC, "idle_poll_interval", "0ms"));
        try (
            IndexPartitionConsumer consumer = new IndexPartitionConsumer(clientAnsweringSearchesWith(client(), searchResponse), config, 0)
        ) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            // the position did not move past the unscanned values: once the search completes, everything is read from 0
            searchResponse.set(null);
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(10, 10_000);
            assertEquals(List.of(0L, 1L, 2L), results.stream().map(r -> r.getPointer().getSeqNo()).toList());
        }
    }

    public void testTimedOutSearchReturnsNothingAndDoesNotAdvance() throws Exception {
        assertIncompleteSearchDoesNotAdvance(incompleteResponse(true, ShardSearchFailure.EMPTY_ARRAY));
    }

    public void testSearchWithFailedShardsReturnsNothingAndDoesNotAdvance() throws Exception {
        assertIncompleteSearchDoesNotAdvance(
            incompleteResponse(false, new ShardSearchFailure[] { new ShardSearchFailure(new RuntimeException("shard failed")) })
        );
    }

    /**
     * A client that lets {@code interceptor} answer a request: it returns a response, throws to fail the request, or
     * returns {@code null} to send the request to {@code delegate}.
     */
    private static Client intercepting(Client delegate, BiFunction<ActionType<?>, ActionRequest, ActionResponse> interceptor) {
        return new FilterClient(delegate) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                final ActionResponse answer;
                try {
                    answer = interceptor.apply(action, request);
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                if (answer != null) {
                    listener.onResponse((Response) answer);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    private static IndexSourceConfig config() {
        return new IndexSourceConfig(100, Map.of("source_index", SRC, "idle_poll_interval", "0ms"));
    }

    private void indexThree() {
        createSource();
        for (int i = 0; i < 3; i++) {
            indexDoc("id" + i, "{\"n\":" + i + "}");
        }
    }

    private static List<Long> seqNos(List<ReadResult<IndexOffset, IndexMessage>> results) {
        return results.stream().map(r -> r.getPointer().getSeqNo()).toList();
    }

    /** Fails {@code action} with {@code failure} once, then lets it through; the read must neither throw nor advance. */
    private void assertTransientFailureIsRetried(ActionType<?> failing, RuntimeException failure) throws Exception {
        indexThree();
        AtomicReference<RuntimeException> pending = new AtomicReference<>(failure);
        Client client = intercepting(client(), (action, request) -> {
            if (action == failing) {
                RuntimeException e = pending.getAndSet(null);
                if (e != null) {
                    throw e;
                }
            }
            return null;
        });
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client, config(), 0)) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            assertEquals(List.of(0L, 1L, 2L), seqNos(consumer.readNext(10, 10_000)));
        }
    }

    public void testRejectedRefreshIsRetried() throws Exception {
        assertTransientFailureIsRetried(RefreshAction.INSTANCE, new OpenSearchRejectedExecutionException("queue full"));
    }

    public void testCircuitBreakerOnStatsIsRetried() throws Exception {
        assertTransientFailureIsRetried(
            IndicesStatsAction.INSTANCE,
            new CircuitBreakingException("too much", CircuitBreaker.Durability.TRANSIENT)
        );
    }

    public void testUnavailableShardOnSearchIsRetried() throws Exception {
        assertTransientFailureIsRetried(
            SearchAction.INSTANCE,
            new RemoteTransportException("remote", new NoShardAvailableActionException(null, "no shard"))
        );
    }

    public void testDeterministicFailureOfARequestIsThrown() throws Exception {
        indexThree();
        Client client = intercepting(client(), (action, request) -> {
            if (action == RefreshAction.INSTANCE) {
                throw new IllegalArgumentException("bad request");
            }
            return null;
        });
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client, config(), 0)) {
            expectThrows(IllegalArgumentException.class, () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000));
        }
    }

    public void testTransientClassification() {
        assertTrue(IndexPartitionConsumer.isTransient(new OpenSearchTimeoutException("slow")));
        assertTrue(IndexPartitionConsumer.isTransient(new OpenSearchRejectedExecutionException("full")));
        assertTrue(IndexPartitionConsumer.isTransient(new CircuitBreakingException("cb", CircuitBreaker.Durability.TRANSIENT)));
        assertTrue(IndexPartitionConsumer.isTransient(new RemoteTransportException("r", new OpenSearchTimeoutException("slow"))));
        assertTrue(IndexPartitionConsumer.isTransient(new UncategorizedExecutionException("x", new RuntimeException())));
        assertFalse(IndexPartitionConsumer.isTransient(new IndexNotFoundException(SRC)));
        assertFalse(IndexPartitionConsumer.isTransient(new IllegalArgumentException("bad")));
        assertFalse(IndexPartitionConsumer.isTransient(new IllegalStateException("bug")));
        assertFalse(IndexPartitionConsumer.isTransient(new NullPointerException()));
    }

    public void testFailedRefreshOfTheShardDoesNotAdvance() throws Exception {
        indexThree();
        RefreshResponse failed = mock(RefreshResponse.class);
        when(failed.getShardFailures()).thenReturn(
            new DefaultShardOperationFailedException[] { new DefaultShardOperationFailedException(SRC, 0, new RuntimeException("x")) }
        );
        AtomicReference<RefreshResponse> refreshResponse = new AtomicReference<>(failed);
        Client client = intercepting(client(), (action, request) -> action == RefreshAction.INSTANCE ? refreshResponse.get() : null);
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client, config(), 0)) {
            // visibility up to the bound is not guaranteed, so nothing is read
            assertTrue(consumer.readNext(new IndexOffset(0), true, 10, 10_000).isEmpty());
            refreshResponse.set(null);
            assertEquals(List.of(0L, 1L, 2L), seqNos(consumer.readNext(10, 10_000)));
        }
    }

    public void testFailedRefreshOfAnotherShardDoesNotBlock() throws Exception {
        indexThree();
        RefreshResponse otherShardFailed = mock(RefreshResponse.class);
        when(otherShardFailed.getShardFailures()).thenReturn(
            new DefaultShardOperationFailedException[] { new DefaultShardOperationFailedException(SRC, 1, new RuntimeException("x")) }
        );
        Client client = intercepting(client(), (action, request) -> {
            if (action == RefreshAction.INSTANCE) {
                // the real refresh still runs, so that the documents are visible
                client().admin().indices().prepareRefresh(SRC).get();
                return otherShardFailed;
            }
            return null;
        });
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client, config(), 0)) {
            assertEquals(List.of(0L, 1L, 2L), seqNos(consumer.readNext(new IndexOffset(0), true, 10, 10_000)));
        }
    }

    public void testRoutingOfTheSourceDocumentIsKept() throws Exception {
        createSource();
        client().prepareIndex(SRC)
            .setId("a")
            .setRouting("user1")
            .setSource("{\"n\":1}", MediaTypeRegistry.JSON)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        indexDoc("b", "{\"n\":2}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            List<ReadResult<IndexOffset, IndexMessage>> results = consumer.readNext(new IndexOffset(0), true, 10, 10_000);
            assertEquals(2, results.size());
            assertEquals("user1", payload(results.get(0)).get("_routing"));
            assertFalse(payload(results.get(1)).containsKey("_routing"));
        }
    }

    public void testUnreadableTailOfTheRangeIsSkipped() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}"); // 0
        indexDoc("b", "{\"n\":2}"); // 1
        client().prepareDelete(SRC, "b").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get(); // 2
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertEquals(List.of(0L), seqNos(consumer.readNext(new IndexOffset(0), true, 10, 10_000)));
            // the position moved past the deleted document and the delete, so the shard is reported as caught up
            assertEquals(0, consumer.getPointerBasedLag(new IndexOffset(0)));
            assertTrue(consumer.readNext(10, 10_000).isEmpty());
            indexDoc("c", "{\"n\":3}"); // 3
            assertEquals(List.of(3L), seqNos(consumer.readNext(10, 10_000)));
        }
    }

    public void testPointerAtTheMaximumDoesNotOverflow() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            assertTrue(consumer.readNext(new IndexOffset(Long.MAX_VALUE), false, 10, 10_000).isEmpty());
            // the position is still valid, not wrapped around to a negative value
            assertTrue(consumer.readNext(10, 10_000).isEmpty());
        }
    }

    public void testRecreatedSourceIsDetected() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client(), config(), 0, () -> true, "old-uuid")) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> consumer.readNext(new IndexOffset(0), true, 10, 10_000)
            );
            assertTrue(e.getMessage().contains("recreated"));
            expectThrows(IllegalStateException.class, consumer::verifyAvailable);
            assertEquals(-1, consumer.getPointerBasedLag(new IndexOffset(0)));
        }
        String uuid = client().admin().indices().prepareGetSettings(SRC).get().getSetting(SRC, "index.uuid");
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client(), config(), 0, () -> true, uuid)) {
            assertEquals(1, consumer.readNext(new IndexOffset(0), true, 10, 10_000).size());
        }
    }

    public void testPageShrinksAfterATimedOutSearchAndGrowsBack() throws Exception {
        createSource();
        for (int i = 0; i < 8; i++) {
            indexDoc("id" + i, "{\"n\":" + i + "}");
        }
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        AtomicReference<Boolean> timeOut = new AtomicReference<>(true);
        Client client = intercepting(client(), (action, request) -> {
            if (action == SearchAction.INSTANCE) {
                sizes.add(((SearchRequest) request).source().size());
                if (timeOut.get()) {
                    throw new OpenSearchTimeoutException("slow");
                }
            }
            return null;
        });
        IndexSourceConfig config = new IndexSourceConfig(4, Map.of("source_index", SRC, "idle_poll_interval", "0ms"));
        try (IndexPartitionConsumer consumer = new IndexPartitionConsumer(client, config, 0)) {
            assertTrue(consumer.readNext(new IndexOffset(0), true, 100, 10_000).isEmpty());
            assertTrue(consumer.readNext(100, 10_000).isEmpty());
            timeOut.set(false);
            assertEquals(List.of(0L), seqNos(consumer.readNext(100, 10_000)));
            assertEquals(List.of(1L, 2L), seqNos(consumer.readNext(100, 10_000)));
            assertEquals(List.of(3L, 4L, 5L, 6L), seqNos(consumer.readNext(100, 10_000)));
            assertEquals(List.of(7L), seqNos(consumer.readNext(100, 10_000)));
        }
        assertEquals(List.of(4, 2, 1, 2, 4, 4), sizes);
    }

    public void testLatestPointerIsBoundedByTheGlobalCheckpoint() throws Exception {
        createSource();
        indexDoc("a", "{\"n\":1}");
        try (IndexPartitionConsumer consumer = consumer(Map.of())) {
            long globalCheckpoint = client().admin().indices().prepareStats(SRC).get().getShards()[0].getSeqNoStats().getGlobalCheckpoint();
            assertEquals(new IndexOffset(globalCheckpoint + 1), consumer.latestPointer());
        }
    }
}
