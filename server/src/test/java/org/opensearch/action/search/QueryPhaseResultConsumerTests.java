/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.action.search;

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.opensearch.action.OriginalIndices;
import org.opensearch.common.breaker.TestCircuitBreaker;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.OpenSearchThreadPoolExecutor;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.query.QuerySearchResult;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class QueryPhaseResultConsumerTests extends OpenSearchTestCase {

    private SearchPhaseController searchPhaseController;
    private ThreadPool threadPool;
    private OpenSearchThreadPoolExecutor executor;

    @Before
    public void setup() {
        searchPhaseController = new SearchPhaseController(writableRegistry(), s -> new InternalAggregation.ReduceContextBuilder() {
            @Override
            public InternalAggregation.ReduceContext forPartialReduction() {
                return InternalAggregation.ReduceContext.forPartialReduction(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    () -> PipelineAggregator.PipelineTree.EMPTY
                );
            }

            public InternalAggregation.ReduceContext forFinalReduction() {
                return InternalAggregation.ReduceContext.forFinalReduction(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    b -> {},
                    PipelineAggregator.PipelineTree.EMPTY
                );
            };
        });
        threadPool = new TestThreadPool(SearchPhaseControllerTests.class.getName());
        executor = OpenSearchExecutors.newFixed(
            "test",
            1,
            10,
            OpenSearchExecutors.daemonThreadFactory("test"),
            threadPool.getThreadContext()
        );
    }

    @After
    public void cleanup() {
        executor.shutdownNow();
        terminate(threadPool);
    }

    public void testProgressListenerExceptionsAreCaught() throws Exception {

        ThrowingSearchProgressListener searchProgressListener = new ThrowingSearchProgressListener();

        List<SearchShard> searchShards = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            searchShards.add(new SearchShard(null, new ShardId("index", "uuid", i)));
        }
        searchProgressListener.notifyListShards(searchShards, Collections.emptyList(), SearchResponse.Clusters.EMPTY, false);

        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.setBatchedReduceSize(2);
        AtomicReference<Exception> onPartialMergeFailure = new AtomicReference<>();
        QueryPhaseResultConsumer queryPhaseResultConsumer = new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            searchPhaseController,
            searchProgressListener,
            writableRegistry(),
            10,
            e -> onPartialMergeFailure.accumulateAndGet(e, (prev, curr) -> {
                if (prev != null) {
                    curr.addSuppressed(prev);
                }
                return curr;
            })
        );

        CountDownLatch partialReduceLatch = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            QuerySearchResult querySearchResult = getQuerySearchResult(i);
            queryPhaseResultConsumer.consumeResult(querySearchResult, partialReduceLatch::countDown);
        }

        assertEquals(10, searchProgressListener.onQueryResult.get());
        assertTrue(partialReduceLatch.await(10, TimeUnit.SECONDS));
        assertNull(onPartialMergeFailure.get());
        assertEquals(8, searchProgressListener.onPartialReduce.get());

        queryPhaseResultConsumer.reduce();
        assertEquals(1, searchProgressListener.onFinalReduce.get());
    }

    public void testAggregationSerializationFailureCompletesShardCallback() {
        SearchRequest request = new SearchRequest("index");
        request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.max("max").field("test")));
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicInteger callbacks = new AtomicInteger();
        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                request,
                executor,
                new NoopCircuitBreaker(CircuitBreaker.REQUEST),
                searchPhaseController,
                SearchProgressListener.NOOP,
                writableRegistry(),
                2,
                failure::set
            )
        ) {
            QuerySearchResult result = getQuerySearchResult(0);
            IllegalStateException error = new IllegalStateException("cannot serialize aggregation");
            InternalMax max = new InternalMax("max", 23, DocValueFormat.RAW, null) {
                @Override
                protected void doWriteTo(StreamOutput out) {
                    throw error;
                }
            };
            result.aggregations(InternalAggregations.from(List.of(max)));
            consumer.consumeResult(result, callbacks::incrementAndGet);

            assertNull(result.aggregations());
            assertTrue(result.hasConsumedTopDocs());
            assertSame(error, failure.get());
            assertEquals(1, callbacks.get());
            assertSame(error, expectThrows(IllegalStateException.class, consumer::reduce));
        }
    }

    public void testCircuitBreakerTriggersBeforeBatchedReduce() {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(AggregationBuilders.max("max").field("test")).size(1));
        final int BATCH_REDUCED_SIZE = 5;
        searchRequest.setBatchedReduceSize(BATCH_REDUCED_SIZE);
        AtomicReference<Exception> onPartialMergeFailure = new AtomicReference<>();
        TestCircuitBreaker testCircuitBreaker = new TestCircuitBreaker();
        QueryPhaseResultConsumer queryPhaseResultConsumer = new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            testCircuitBreaker,
            searchPhaseController,
            SearchProgressListener.NOOP,
            writableRegistry(),
            10,
            onPartialMergeFailure::set
        );

        for (int i = 0; i < BATCH_REDUCED_SIZE - 2; i++) {
            QuerySearchResult querySearchResult = getQuerySearchResult(i);
            querySearchResult.aggregations(InternalAggregations.from(List.of(new InternalMax("test", 23, DocValueFormat.RAW, null))));
            queryPhaseResultConsumer.consumeResult(querySearchResult, () -> {});
        }

        testCircuitBreaker.startBreaking();
        QuerySearchResult querySearchResult = getQuerySearchResult(7);
        querySearchResult.aggregations(InternalAggregations.from(List.of(new InternalMax("test", 23, DocValueFormat.RAW, null))));
        queryPhaseResultConsumer.consumeResult(querySearchResult, () -> {});
        assertNull(querySearchResult.aggregations());
        assertTrue(querySearchResult.hasConsumedTopDocs());
        assertThrows(CircuitBreakingException.class, queryPhaseResultConsumer::reduce);
    }

    private static QuerySearchResult getQuerySearchResult(int i) {
        SearchShardTarget searchShardTarget = new SearchShardTarget("node", new ShardId("index", "uuid", i), null, OriginalIndices.NONE);

        QuerySearchResult querySearchResult = new QuerySearchResult();
        TopDocs topDocs = new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]);
        querySearchResult.topDocs(new TopDocsAndMaxScore(topDocs, Float.NaN), new DocValueFormat[0]);
        querySearchResult.setSearchShardTarget(searchShardTarget);
        querySearchResult.setShardIndex(i);
        return querySearchResult;
    }

    /**
     * Tests that reduce() does not throw a NullPointerException when the search request has aggregations
     * but all shards failed (no results consumed). This reproduces a bug where hasAggs=true but
     * reducedQueryPhase returns null aggregations due to the empty results and the early-termination path in
     * SearchPhaseController.reducedQueryPhase(). Ensure we do not exit early with a NPE particularly when
     * allow_partial_search_results is enabled.
     */
    public void testReduceWithAggsAndPartialResultsAllowedReturnsEmptyResult() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(AggregationBuilders.max("test").field("value")));
        searchRequest.setBatchedReduceSize(2);
        searchRequest.allowPartialSearchResults(true);

        QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            searchPhaseController,
            SearchProgressListener.NOOP,
            writableRegistry(),
            10,
            e -> {
                throw new AssertionError("unexpected partial merge failure", e);
            }
        );

        // No results consumed — all shards failed.
        SearchPhaseController.ReducedQueryPhase result = consumer.reduce();
        assertTrue("result should be marked as empty", result.isEmptyResult);
        assertNull("aggregations should be null when no shards returned results", result.aggregations);
        assertEquals(0, result.totalHits.value());
        assertEquals(0, result.sortedTopDocs.scoreDocs.length);
    }

    private static class ThrowingSearchProgressListener extends SearchProgressListener {
        private final AtomicInteger onQueryResult = new AtomicInteger(0);
        private final AtomicInteger onPartialReduce = new AtomicInteger(0);
        private final AtomicInteger onFinalReduce = new AtomicInteger(0);

        @Override
        protected void onListShards(
            List<SearchShard> shards,
            List<SearchShard> skippedShards,
            SearchResponse.Clusters clusters,
            boolean fetchPhase
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onQueryResult(int shardIndex) {
            onQueryResult.incrementAndGet();
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onPartialReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
            onPartialReduce.incrementAndGet();
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onFinalReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
            onFinalReduce.incrementAndGet();
            throw new UnsupportedOperationException();
        }
    }
}
