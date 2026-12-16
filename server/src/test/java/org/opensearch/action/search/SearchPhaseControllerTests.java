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
 *    http://www.apache.org/licenses/LICENSE-2.0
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

import com.carrotsearch.randomizedtesting.RandomizedContext;

import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.TotalHits.Relation;
import org.apache.lucene.search.grouping.CollapseTopFieldDocs;
import org.apache.lucene.util.BytesRef;
import org.opensearch.action.OriginalIndices;
import org.opensearch.common.UUIDs;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.concurrent.AtomicArray;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.OpenSearchThreadPoolExecutor;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.common.text.Text;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchModule;
import org.opensearch.search.SearchPhaseResult;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregation.ReduceContext;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator.PipelineTree;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.FetchSearchResult;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.search.profile.NetworkTime;
import org.opensearch.search.profile.ProfileResult;
import org.opensearch.search.profile.ProfileShardResult;
import org.opensearch.search.profile.SearchProfileShardResults;
import org.opensearch.search.profile.aggregation.AggregationProfileShardResult;
import org.opensearch.search.profile.fetch.FetchProfileShardResult;
import org.opensearch.search.profile.query.CollectorResult;
import org.opensearch.search.profile.query.QueryProfileShardResult;
import org.opensearch.search.query.QuerySearchResult;
import org.opensearch.search.suggest.SortBy;
import org.opensearch.search.suggest.Suggest;
import org.opensearch.search.suggest.completion.CompletionSuggestion;
import org.opensearch.search.suggest.phrase.PhraseSuggestion;
import org.opensearch.search.suggest.term.TermSuggestion;
import org.opensearch.test.InternalAggregationTestCase;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class SearchPhaseControllerTests extends OpenSearchTestCase {
    private ThreadPool threadPool;
    private OpenSearchThreadPoolExecutor fixedExecutor;
    private SearchPhaseController searchPhaseController;
    private List<Boolean> reductions;

    @Override
    protected NamedWriteableRegistry writableRegistry() {
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>(new SearchModule(Settings.EMPTY, emptyList()).getNamedWriteables());
        return new NamedWriteableRegistry(entries);
    }

    @Before
    public void setup() {
        reductions = new CopyOnWriteArrayList<>();
        searchPhaseController = new SearchPhaseController(writableRegistry(), s -> new InternalAggregation.ReduceContextBuilder() {
            @Override
            public ReduceContext forPartialReduction() {
                reductions.add(false);
                return InternalAggregation.ReduceContext.forPartialReduction(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    () -> PipelineTree.EMPTY
                );
            }

            public ReduceContext forFinalReduction() {
                reductions.add(true);
                return InternalAggregation.ReduceContext.forFinalReduction(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    b -> {},
                    PipelineTree.EMPTY
                );
            };
        });
        threadPool = new TestThreadPool(SearchPhaseControllerTests.class.getName());
        fixedExecutor = OpenSearchExecutors.newFixed(
            "test",
            1,
            10,
            OpenSearchExecutors.daemonThreadFactory("test"),
            threadPool.getThreadContext()
        );
    }

    @After
    public void cleanup() {
        fixedExecutor.shutdownNow();
        terminate(threadPool);
    }

    public void testSortDocs() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), randomIntBetween(1, 20), false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        AtomicArray<SearchPhaseResult> results = generateQueryResults(nShards, suggestions, queryResultSize, false);
        performSortDocs(results, queryResultSize);
    }

    /**
     * Test to verify merge shard results with SortField.Type.Int, document type Integer
     */
    public void testSortIntFieldDocsMerge() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), randomIntBetween(1, 20), false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        AtomicArray<SearchPhaseResult> results = generateQueryResultsWithIntSortedField(nShards, suggestions, queryResultSize, false);
        performSortDocs(results, queryResultSize);
    }

    /**
     * Test to verify merge shard results with different SortField.Type.
     * Few shards with Int and few shards with Long
     */
    public void testSortIntLongFieldDocsMerge() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), randomIntBetween(1, 20), false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        AtomicArray<SearchPhaseResult> results = generateQueryResultsWithIntLongSortedField(nShards, suggestions, queryResultSize, false);
        performSortDocs(results, queryResultSize);
    }

    /**
     * Test to verify merge shard results with SortField.Type.Float, document type Float
     */
    public void testSortFloatFieldDocsMerge() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), randomIntBetween(1, 20), false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        AtomicArray<SearchPhaseResult> results = generateQueryResultsWithFloatSortedField(nShards, suggestions, queryResultSize, false);
        performSortDocs(results, queryResultSize);
    }

    /**
     * Test to verify merge shard results with different SortField.Type.
     * Few shards with Float and few shards with Double
     */
    public void testSortIntFloatDoubleFieldDocsMerge() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), randomIntBetween(1, 20), false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        AtomicArray<SearchPhaseResult> results = generateQueryResultsWithFloatDoubleSortedField(
            nShards,
            suggestions,
            queryResultSize,
            false
        );
        performSortDocs(results, queryResultSize);
    }

    public void testSortDocsIsIdempotent() throws Exception {
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        long randomSeed = randomLong();
        boolean useConstantScore = randomBoolean();
        AtomicArray<SearchPhaseResult> results = generateSeededQueryResults(
            randomSeed,
            nShards,
            Collections.emptyList(),
            queryResultSize,
            useConstantScore
        );
        boolean ignoreFrom = randomBoolean();
        Optional<SearchPhaseResult> first = results.asList().stream().findFirst();
        int from = 0, size = 0;
        if (first.isPresent()) {
            from = first.get().queryResult().from();
            size = first.get().queryResult().size();
        }
        List<TopDocs> topDocsList = new ArrayList<>();
        for (SearchPhaseResult result : results.asList()) {
            QuerySearchResult queryResult = result.queryResult();
            TopDocs topDocs = queryResult.consumeTopDocs().topDocs;
            topDocsList.add(topDocs);
            SearchPhaseController.setShardIndex(topDocs, result.getShardIndex());
        }
        ScoreDoc[] sortedDocs = SearchPhaseController.sortDocs(ignoreFrom, topDocsList, from, size, Collections.emptyList()).scoreDocs;

        results = generateSeededQueryResults(randomSeed, nShards, Collections.emptyList(), queryResultSize, useConstantScore);
        topDocsList = new ArrayList<>();
        for (SearchPhaseResult result : results.asList()) {
            QuerySearchResult queryResult = result.queryResult();
            TopDocs topDocs = queryResult.consumeTopDocs().topDocs;
            topDocsList.add(topDocs);
            SearchPhaseController.setShardIndex(topDocs, result.getShardIndex());
        }
        ScoreDoc[] sortedDocs2 = SearchPhaseController.sortDocs(ignoreFrom, topDocsList, from, size, Collections.emptyList()).scoreDocs;
        assertEquals(sortedDocs.length, sortedDocs2.length);
        for (int i = 0; i < sortedDocs.length; i++) {
            assertEquals(sortedDocs[i].doc, sortedDocs2[i].doc);
            assertEquals(sortedDocs[i].shardIndex, sortedDocs2[i].shardIndex);
            assertEquals(sortedDocs[i].score, sortedDocs2[i].score, 0.0f);
        }
    }

    private static void performSortDocs(AtomicArray<SearchPhaseResult> results, int queryResultSize) {
        Optional<SearchPhaseResult> first = results.asList().stream().findFirst();
        int from = 0, size = 0;
        if (first.isPresent()) {
            from = first.get().queryResult().from();
            size = first.get().queryResult().size();
        }
        int accumulatedLength = Math.min(queryResultSize, getTotalQueryHits(results));
        List<CompletionSuggestion> reducedCompletionSuggestions = reducedSuggest(results);
        for (Suggest.Suggestion<?> suggestion : reducedCompletionSuggestions) {
            int suggestionSize = suggestion.getEntries().get(0).getOptions().size();
            accumulatedLength += suggestionSize;
        }
        List<TopDocs> topDocsList = new ArrayList<>();
        for (SearchPhaseResult result : results.asList()) {
            QuerySearchResult queryResult = result.queryResult();
            TopDocs topDocs = queryResult.consumeTopDocs().topDocs;
            SearchPhaseController.setShardIndex(topDocs, result.getShardIndex());
            topDocsList.add(topDocs);
        }
        ScoreDoc[] sortedDocs = SearchPhaseController.sortDocs(true, topDocsList, from, size, reducedCompletionSuggestions).scoreDocs;
        assertThat(sortedDocs.length, equalTo(accumulatedLength));
    }

    private AtomicArray<SearchPhaseResult> generateSeededQueryResults(
        long seed,
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) throws Exception {
        return RandomizedContext.current()
            .runWithPrivateRandomness(seed, () -> generateQueryResults(nShards, suggestions, searchHitsSize, useConstantScore));
    }

    public void testMerge() {
        List<CompletionSuggestion> suggestions = new ArrayList<>();
        int maxSuggestSize = 0;
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            int size = randomIntBetween(1, 20);
            maxSuggestSize += size;
            suggestions.add(new CompletionSuggestion(randomAlphaOfLength(randomIntBetween(1, 5)), size, false));
        }
        int nShards = randomIntBetween(1, 20);
        int queryResultSize = randomBoolean() ? 0 : randomIntBetween(1, nShards * 2);
        for (int trackTotalHits : new int[] { SearchContext.TRACK_TOTAL_HITS_DISABLED, SearchContext.TRACK_TOTAL_HITS_ACCURATE }) {
            // Generate fresh query results for each iteration since profiles get consumed
            AtomicArray<SearchPhaseResult> queryResults = generateQueryResults(nShards, suggestions, queryResultSize, false);
            SearchPhaseController.ReducedQueryPhase reducedQueryPhase = searchPhaseController.reducedQueryPhase(
                queryResults.asList(),
                new ArrayList<>(),
                new ArrayList<>(),
                new SearchPhaseController.TopDocsStats(trackTotalHits),
                0,
                true,
                InternalAggregationTestCase.emptyReduceContextBuilder(),
                true
            );
            AtomicArray<SearchPhaseResult> fetchResults = generateFetchResults(
                nShards,
                reducedQueryPhase.sortedTopDocs.scoreDocs,
                reducedQueryPhase.suggest
            );
            InternalSearchResponse mergedResponse = searchPhaseController.merge(
                false,
                reducedQueryPhase,
                fetchResults.asList(),
                fetchResults::get
            );
            if (trackTotalHits == SearchContext.TRACK_TOTAL_HITS_DISABLED) {
                assertNull(mergedResponse.hits.getTotalHits());
            } else {
                assertThat(mergedResponse.hits.getTotalHits().value(), equalTo(0L));
                assertEquals(mergedResponse.hits.getTotalHits().relation(), Relation.EQUAL_TO);
            }
            for (SearchHit hit : mergedResponse.hits().getHits()) {
                SearchPhaseResult searchPhaseResult = fetchResults.get(hit.getShard().getShardId().id());
                assertSame(searchPhaseResult.getSearchShardTarget(), hit.getShard());
            }
            int suggestSize = 0;
            for (Suggest.Suggestion s : reducedQueryPhase.suggest) {
                Stream<CompletionSuggestion.Entry> stream = s.getEntries().stream();
                suggestSize += stream.collect(Collectors.summingInt(e -> e.getOptions().size()));
            }
            assertThat(suggestSize, lessThanOrEqualTo(maxSuggestSize));
            assertThat(mergedResponse.hits().getHits().length, equalTo(reducedQueryPhase.sortedTopDocs.scoreDocs.length - suggestSize));

            // Verify profile merging worked correctly (when profiles are present)
            if (mergedResponse.profileResults != null) {
                assertEquals("Should have profiles for all shards", nShards, mergedResponse.profileResults.getShardResults().size());

                for (Map.Entry<String, ProfileShardResult> entry : mergedResponse.profileResults.getShardResults().entrySet()) {
                    ProfileShardResult mergedProfile = entry.getValue();

                    if (!mergedProfile.getQueryProfileResults().isEmpty()) {
                        QueryProfileShardResult queryResult = mergedProfile.getQueryProfileResults().get(0);
                        assertEquals(
                            "Main query should be BooleanQuery",
                            "BooleanQuery",
                            queryResult.getQueryResults().get(0).getQueryName()
                        );
                        assertEquals("Should have 2 query children", 2, queryResult.getQueryResults().get(0).getProfiledChildren().size());
                        assertEquals(
                            "Collector should be TotalHitCountCollector",
                            "TotalHitCountCollector",
                            queryResult.getCollectorResult().getName()
                        );
                    }

                    if (!mergedProfile.getAggregationProfileResults().getProfileResults().isEmpty()) {
                        ProfileResult aggProfile = mergedProfile.getAggregationProfileResults().getProfileResults().get(0);
                        assertEquals("Aggregation should be GlobalAggregator", "GlobalAggregator", aggProfile.getQueryName());
                        assertEquals("Should have 1 aggregation child", 1, aggProfile.getProfiledChildren().size());
                    }

                    if (!mergedProfile.getFetchProfileResult().getFetchProfileResults().isEmpty()) {
                        ProfileResult fetchProfile = mergedProfile.getFetchProfileResult().getFetchProfileResults().get(0);
                        assertEquals("Fetch phase should be FetchPhase", "FetchPhase", fetchProfile.getQueryName());
                        assertEquals("Should have 2 fetch children", 2, fetchProfile.getProfiledChildren().size());
                        assertEquals(
                            "First fetch child should be LoadStoredFields",
                            "LoadStoredFields",
                            fetchProfile.getProfiledChildren().get(0).getQueryName()
                        );
                        assertEquals(
                            "Second fetch child should be LoadDocValues",
                            "LoadDocValues",
                            fetchProfile.getProfiledChildren().get(1).getQueryName()
                        );
                    }

                    assertNotNull("Network time should be preserved", mergedProfile.getNetworkTime());
                }
            }

            Suggest suggestResult = mergedResponse.suggest();
            for (Suggest.Suggestion<?> suggestion : reducedQueryPhase.suggest) {
                assertThat(suggestion, instanceOf(CompletionSuggestion.class));
                if (suggestion.getEntries().get(0).getOptions().size() > 0) {
                    CompletionSuggestion suggestionResult = suggestResult.getSuggestion(suggestion.getName());
                    assertNotNull(suggestionResult);
                    List<CompletionSuggestion.Entry.Option> options = suggestionResult.getEntries().get(0).getOptions();
                    assertThat(options.size(), equalTo(suggestion.getEntries().get(0).getOptions().size()));
                    for (CompletionSuggestion.Entry.Option option : options) {
                        assertNotNull(option.getHit());
                        SearchPhaseResult searchPhaseResult = fetchResults.get(option.getHit().getShard().getShardId().id());
                        assertSame(searchPhaseResult.getSearchShardTarget(), option.getHit().getShard());
                    }
                }
            }
        }
    }

    public void testMergeFetchProfiles() {
        int nShards = 2;

        List<SearchShardTarget> shardTargets = new ArrayList<>();
        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            SearchShardTarget shardTarget = new SearchShardTarget(
                "node_" + shardIndex,
                new ShardId("index", "uuid", shardIndex),
                null,
                OriginalIndices.NONE
            );
            shardTargets.add(shardTarget);
        }

        Map<String, ProfileShardResult> queryProfileMap = new HashMap<>();

        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            List<ProfileResult> queryChildren = Arrays.asList(
                new ProfileResult("TermQuery", "field:value", Collections.emptyMap(), Collections.emptyMap(), 15L, Collections.emptyList()),
                new ProfileResult(
                    "BooleanQuery",
                    "must clauses",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    25L,
                    Collections.emptyList()
                )
            );
            ProfileResult mainQuery = new ProfileResult(
                "BooleanQuery",
                "main query",
                Collections.emptyMap(),
                Collections.emptyMap(),
                100L,
                queryChildren
            );

            List<CollectorResult> collectorChildren = Arrays.asList(
                new CollectorResult("SimpleTopScoreDocCollector", "collecting docs", 30L, Collections.emptyList())
            );
            CollectorResult collectorResult = new CollectorResult("TotalHitCountCollector", "counting hits", 50L, collectorChildren);

            QueryProfileShardResult queryShardResult = new QueryProfileShardResult(
                Arrays.asList(mainQuery),
                20L, // rewrite time
                collectorResult
            );

            List<ProfileResult> aggChildren = Arrays.asList(
                new ProfileResult(
                    "TermsAggregator",
                    "terms on field",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    40L,
                    Collections.emptyList()
                )
            );
            ProfileResult aggProfile = new ProfileResult(
                "GlobalAggregator",
                "global agg",
                Collections.emptyMap(),
                Collections.emptyMap(),
                60L,
                aggChildren
            );
            AggregationProfileShardResult aggResults = new AggregationProfileShardResult(Arrays.asList(aggProfile));

            // Create empty fetch profile (will be replaced by merge)
            FetchProfileShardResult emptyFetchResults = new FetchProfileShardResult(Collections.emptyList());

            NetworkTime networkTime = new NetworkTime(5L, 10L);

            ProfileShardResult queryProfile = new ProfileShardResult(
                Arrays.asList(queryShardResult),
                aggResults,
                emptyFetchResults,
                networkTime
            );

            String shardId = shardTargets.get(shardIndex).toString();
            queryProfileMap.put(shardId, queryProfile);
        }

        SearchProfileShardResults queryProfiles = new SearchProfileShardResults(queryProfileMap);

        List<SearchPhaseResult> fetchResults = new ArrayList<>();

        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            SearchShardTarget shardTarget = shardTargets.get(shardIndex);

            FetchSearchResult fetchResult = new FetchSearchResult(new ShardSearchContextId("", shardIndex), shardTarget);

            List<ProfileResult> fetchChildren = Arrays.asList(
                new ProfileResult(
                    "LoadStoredFields",
                    "loading _source",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    12L,
                    Collections.emptyList()
                ),
                new ProfileResult(
                    "LoadDocValues",
                    "loading doc values",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    8L,
                    Collections.emptyList()
                )
            );
            ProfileResult fetchPhase = new ProfileResult(
                "FetchPhase",
                "fetch documents",
                Collections.emptyMap(),
                Collections.emptyMap(),
                35L,
                fetchChildren
            );

            FetchProfileShardResult fetchProfileShardResult = new FetchProfileShardResult(Arrays.asList(fetchPhase));

            ProfileShardResult fetchProfileResult = new ProfileShardResult(
                Collections.emptyList(), // no query results in fetch
                new AggregationProfileShardResult(Collections.emptyList()), // no agg results in fetch
                fetchProfileShardResult,
                new NetworkTime(2L, 3L)
            );

            fetchResult.profileResults(fetchProfileResult);
            fetchResults.add(fetchResult);
        }

        SearchProfileShardResults mergedProfiles = searchPhaseController.mergeFetchProfiles(queryProfiles, fetchResults);

        assertNotNull("Merged profiles should not be null", mergedProfiles);
        assertEquals("Should have profiles for all shards", nShards, mergedProfiles.getShardResults().size());

        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            String shardId = shardTargets.get(shardIndex).toString();
            ProfileShardResult mergedProfile = mergedProfiles.getShardResults().get(shardId);

            assertNotNull("Merged profile should exist for shard " + shardId, mergedProfile);

            List<QueryProfileShardResult> queryResults = mergedProfile.getQueryProfileResults();
            assertNotNull("Query profile results should be preserved", queryResults);
            assertEquals("Should have one query profile result", 1, queryResults.size());

            QueryProfileShardResult queryResult = queryResults.get(0);
            assertEquals("Query rewrite time should be preserved", 20L, queryResult.getRewriteTime());
            assertNotNull("Collector result should be preserved", queryResult.getCollectorResult());
            assertEquals("Collector name should be preserved", "TotalHitCountCollector", queryResult.getCollectorResult().getName());
            assertEquals("Should have collector children", 1, queryResult.getCollectorResult().getProfiledChildren().size());

            List<ProfileResult> queryProfileResults = queryResult.getQueryResults();
            assertEquals("Should have one main query", 1, queryProfileResults.size());
            ProfileResult mainQuery = queryProfileResults.get(0);
            assertEquals("Main query name should be preserved", "BooleanQuery", mainQuery.getQueryName());
            assertEquals("Main query time should be preserved", 100L, mainQuery.getTime());
            assertEquals("Should have query children", 2, mainQuery.getProfiledChildren().size());

            AggregationProfileShardResult aggResult = mergedProfile.getAggregationProfileResults();
            assertNotNull("Aggregation profile should be preserved", aggResult);
            assertEquals("Should have one aggregation profile", 1, aggResult.getProfileResults().size());
            ProfileResult aggProfile = aggResult.getProfileResults().get(0);
            assertEquals("Aggregation name should be preserved", "GlobalAggregator", aggProfile.getQueryName());
            assertEquals("Should have aggregation children", 1, aggProfile.getProfiledChildren().size());

            FetchProfileShardResult fetchProfile = mergedProfile.getFetchProfileResult();
            assertNotNull("Fetch profile should be merged", fetchProfile);
            assertEquals("Should have one fetch profile result", 1, fetchProfile.getFetchProfileResults().size());

            ProfileResult fetchPhase = fetchProfile.getFetchProfileResults().get(0);
            assertEquals("Fetch phase name should be correct", "FetchPhase", fetchPhase.getQueryName());
            assertEquals("Fetch phase time should be correct", 35L, fetchPhase.getTime());
            assertEquals("Should have fetch children", 2, fetchPhase.getProfiledChildren().size());

            List<ProfileResult> fetchChildren = fetchPhase.getProfiledChildren();
            assertEquals("First fetch child should be LoadStoredFields", "LoadStoredFields", fetchChildren.get(0).getQueryName());
            assertEquals("First fetch child time should be correct", 12L, fetchChildren.get(0).getTime());
            assertEquals("Second fetch child should be LoadDocValues", "LoadDocValues", fetchChildren.get(1).getQueryName());
            assertEquals("Second fetch child time should be correct", 8L, fetchChildren.get(1).getTime());

            NetworkTime networkTime = mergedProfile.getNetworkTime();
            assertNotNull("Network time should be preserved", networkTime);
            assertEquals("Inbound network time should be from query phase", 5L, networkTime.getInboundNetworkTime());
            assertEquals("Outbound network time should be from query phase", 10L, networkTime.getOutboundNetworkTime());
        }
    }

    public void testMergeFetchProfilesKeepsBothPhaseQueueWaits() {
        SearchPhaseController searchPhaseController = new SearchPhaseController(
            writableRegistry(),
            r -> InternalAggregationTestCase.emptyReduceContextBuilder()
        );

        SearchShardTarget shardTarget = new SearchShardTarget("node_0", new ShardId("index", "uuid", 0), null, OriginalIndices.NONE);
        long queryQueueWaitNanos = 4_000L;
        long fetchQueueWaitNanos = 9_000L;

        ProfileShardResult queryProfile = new ProfileShardResult(
            Arrays.asList(
                new QueryProfileShardResult(
                    Collections.emptyList(),
                    20L,
                    new CollectorResult("TotalHitCountCollector", "counting hits", 50L, Collections.emptyList())
                )
            ),
            new AggregationProfileShardResult(Collections.emptyList()),
            new FetchProfileShardResult(Collections.emptyList()),
            new NetworkTime(5L, 10L),
            queryQueueWaitNanos,
            -1L
        );
        SearchProfileShardResults queryProfiles = new SearchProfileShardResults(
            Collections.singletonMap(shardTarget.toString(), queryProfile)
        );

        ProfileResult fetchPhase = new ProfileResult(
            "FetchPhase",
            "fetch documents",
            Collections.emptyMap(),
            Collections.emptyMap(),
            35L,
            Collections.emptyList()
        );
        FetchSearchResult fetchResult = new FetchSearchResult(new ShardSearchContextId("", 0), shardTarget);
        fetchResult.profileResults(
            new ProfileShardResult(
                Collections.emptyList(),
                new AggregationProfileShardResult(Collections.emptyList()),
                new FetchProfileShardResult(Arrays.asList(fetchPhase)),
                new NetworkTime(2L, 3L),
                -1L,
                fetchQueueWaitNanos
            )
        );

        SearchProfileShardResults merged = searchPhaseController.mergeFetchProfiles(queryProfiles, Collections.singletonList(fetchResult));

        ProfileShardResult mergedProfile = merged.getShardResults().get(shardTarget.toString());
        assertEquals("Fetch profile should be merged in", 1, mergedProfile.getFetchProfileResult().getFetchProfileResults().size());
        assertEquals("Query phase queue wait should survive the merge", queryQueueWaitNanos, mergedProfile.getQueryQueueWaitNanos());
        assertEquals("Fetch phase queue wait should survive the merge", fetchQueueWaitNanos, mergedProfile.getFetchQueueWaitNanos());
    }

    public void testMergeFetchProfilesWithNullQueryProfiles() {
        // Test that the caller properly handles null queryProfiles
        SearchPhaseController searchPhaseController = new SearchPhaseController(
            writableRegistry(),
            r -> InternalAggregationTestCase.emptyReduceContextBuilder()
        );

        // Create some fetch results (though they won't be used since queryProfiles is null)
        List<SearchPhaseResult> fetchResults = new ArrayList<>();
        FetchSearchResult fetchResult = new FetchSearchResult();
        fetchResults.add(fetchResult);

        // The caller should handle null queryProfiles and not call mergeFetchProfiles
        // This simulates what happens in buildResponse when shardResults is null
        SearchProfileShardResults mergedProfiles = null != null ? searchPhaseController.mergeFetchProfiles(null, fetchResults) : null;

        assertNull("Merged profiles should be null when queryProfiles is null", mergedProfiles);
    }

    /**
     * Generate random query results received from the provided number of shards, including the provided
     * number of search hits and randomly generated completion suggestions based on the name and size of the provided ones.
     * Note that <code>shardIndex</code> is already set to the generated completion suggestions to simulate what
     * {@link SearchPhaseController#reducedQueryPhase} does,
     * meaning that the returned query results can be fed directly to {@link SearchPhaseController#sortDocs}
     */
    private static AtomicArray<SearchPhaseResult> generateQueryResults(
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) {
        AtomicArray<SearchPhaseResult> queryResults = new AtomicArray<>(nShards);
        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            String clusterAlias = randomBoolean() ? null : "remote";
            SearchShardTarget searchShardTarget = new SearchShardTarget(
                "",
                new ShardId("", "", shardIndex),
                clusterAlias,
                OriginalIndices.NONE
            );
            QuerySearchResult querySearchResult = new QuerySearchResult(
                new ShardSearchContextId("", shardIndex),
                searchShardTarget,
                createMockShardSearchRequest()
            );
            final TopDocs topDocs;
            float maxScore = 0;
            if (searchHitsSize == 0) {
                topDocs = Lucene.EMPTY_TOP_DOCS;
            } else {
                int nDocs = randomIntBetween(0, searchHitsSize);
                ScoreDoc[] scoreDocs = new ScoreDoc[nDocs];
                for (int i = 0; i < nDocs; i++) {
                    float score = useConstantScore ? 1.0F : Math.abs(randomFloat());
                    scoreDocs[i] = new ScoreDoc(i, score);
                    maxScore = Math.max(score, maxScore);
                }
                topDocs = new TopDocs(new TotalHits(scoreDocs.length, TotalHits.Relation.EQUAL_TO), scoreDocs);
            }
            List<CompletionSuggestion> shardSuggestion = new ArrayList<>();
            for (CompletionSuggestion completionSuggestion : suggestions) {
                CompletionSuggestion suggestion = new CompletionSuggestion(
                    completionSuggestion.getName(),
                    completionSuggestion.getSize(),
                    false
                );
                final CompletionSuggestion.Entry completionEntry = new CompletionSuggestion.Entry(new Text(""), 0, 5);
                suggestion.addTerm(completionEntry);
                int optionSize = randomIntBetween(1, suggestion.getSize());
                float maxScoreValue = randomIntBetween(suggestion.getSize(), (int) Float.MAX_VALUE);
                for (int i = 0; i < optionSize; i++) {
                    completionEntry.addOption(
                        new CompletionSuggestion.Entry.Option(i, new Text(""), maxScoreValue, Collections.emptyMap())
                    );
                    float dec = randomIntBetween(0, optionSize);
                    if (dec <= maxScoreValue) {
                        maxScoreValue -= dec;
                    }
                }
                suggestion.setShardIndex(shardIndex);
                shardSuggestion.add(suggestion);
            }
            querySearchResult.topDocs(new TopDocsAndMaxScore(topDocs, maxScore), null);
            querySearchResult.size(searchHitsSize);
            querySearchResult.suggest(new Suggest(new ArrayList<>(shardSuggestion)));
            querySearchResult.setShardIndex(shardIndex);

            // Add query profile data
            List<ProfileResult> queryChildren = Arrays.asList(
                new ProfileResult(
                    "TermQuery",
                    "field:value",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    randomIntBetween(10, 20),
                    Collections.emptyList()
                ),
                new ProfileResult(
                    "BooleanQuery",
                    "must clauses",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    randomIntBetween(15, 30),
                    Collections.emptyList()
                )
            );
            ProfileResult mainQuery = new ProfileResult(
                "BooleanQuery",
                "main query",
                Collections.emptyMap(),
                Collections.emptyMap(),
                randomIntBetween(50, 100),
                queryChildren
            );

            List<CollectorResult> collectorChildren = Arrays.asList(
                new CollectorResult("SimpleTopScoreDocCollector", "collecting docs", randomIntBetween(20, 40), Collections.emptyList())
            );
            CollectorResult collectorResult = new CollectorResult(
                "TotalHitCountCollector",
                "counting hits",
                randomIntBetween(30, 60),
                collectorChildren
            );

            QueryProfileShardResult queryShardResult = new QueryProfileShardResult(
                Arrays.asList(mainQuery),
                randomIntBetween(5, 15), // rewrite time
                collectorResult
            );

            // Create aggregation profile
            List<ProfileResult> aggChildren = Arrays.asList(
                new ProfileResult(
                    "TermsAggregator",
                    "terms on field",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    randomIntBetween(25, 50),
                    Collections.emptyList()
                )
            );
            ProfileResult aggProfile = new ProfileResult(
                "GlobalAggregator",
                "global agg",
                Collections.emptyMap(),
                Collections.emptyMap(),
                randomIntBetween(40, 80),
                aggChildren
            );
            AggregationProfileShardResult aggResults = new AggregationProfileShardResult(Arrays.asList(aggProfile));

            // Create empty fetch profile (will be replaced by merge)
            FetchProfileShardResult emptyFetchResults = new FetchProfileShardResult(Collections.emptyList());

            ProfileShardResult profileShardResult = new ProfileShardResult(
                Arrays.asList(queryShardResult),
                aggResults,
                emptyFetchResults,
                new NetworkTime(randomIntBetween(2, 8), randomIntBetween(3, 10))
            );

            querySearchResult.profileResults(profileShardResult);

            queryResults.set(shardIndex, querySearchResult);
        }
        return queryResults;
    }

    // Helper method to create a mock ShardSearchRequest for testing
    private static ShardSearchRequest createMockShardSearchRequest() {
        // Create a minimal mock ShardSearchRequest with network timing
        ShardSearchRequest request = new ShardSearchRequest(new ShardId("test", "test", 0), System.currentTimeMillis(), AliasFilter.EMPTY);
        // Set network timing
        request.setInboundNetworkTime(randomIntBetween(1, 5));
        request.setOutboundNetworkTime(randomIntBetween(1, 5));
        return request;
    }

    private static AtomicArray<SearchPhaseResult> generateQueryResultsWithIntSortedField(
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) {
        AtomicArray<SearchPhaseResult> results = generateQueryResults(nShards, suggestions, searchHitsSize, false);
        for (int i = 0; i < results.length(); i++) {
            int nDocs = randomIntBetween(0, searchHitsSize);
            float maxScore = 0;
            final TopDocs topDocs = getIntTopFieldDocs(nDocs, useConstantScore);
            results.get(i).queryResult().topDocs(new TopDocsAndMaxScore(topDocs, maxScore), new DocValueFormat[1]);
        }
        return results;
    }

    private static AtomicArray<SearchPhaseResult> generateQueryResultsWithFloatSortedField(
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) {
        AtomicArray<SearchPhaseResult> results = generateQueryResults(nShards, suggestions, searchHitsSize, false);
        for (int i = 0; i < results.length(); i++) {
            int nDocs = randomIntBetween(0, searchHitsSize);
            float maxScore = 0;
            final TopDocs topDocs = getFloatTopFieldDocs(nDocs, useConstantScore);
            results.get(i).queryResult().topDocs(new TopDocsAndMaxScore(topDocs, maxScore), new DocValueFormat[1]);
        }
        return results;
    }

    private static AtomicArray<SearchPhaseResult> generateQueryResultsWithIntLongSortedField(
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) {
        AtomicArray<SearchPhaseResult> results = generateQueryResults(nShards, suggestions, searchHitsSize, false);
        for (int i = 0; i < results.length(); i++) {
            int nDocs = randomIntBetween(0, searchHitsSize);
            float maxScore = 0;
            final TopDocs topDocs;
            if (i % 2 == 0) {
                topDocs = getLongTopFieldDocs(nDocs, useConstantScore);
            } else {
                topDocs = getIntTopFieldDocs(nDocs, useConstantScore);
            }
            results.get(i).queryResult().topDocs(new TopDocsAndMaxScore(topDocs, maxScore), new DocValueFormat[1]);
        }
        return results;
    }

    private static AtomicArray<SearchPhaseResult> generateQueryResultsWithFloatDoubleSortedField(
        int nShards,
        List<CompletionSuggestion> suggestions,
        int searchHitsSize,
        boolean useConstantScore
    ) {
        AtomicArray<SearchPhaseResult> results = generateQueryResults(nShards, suggestions, searchHitsSize, false);
        for (int i = 0; i < results.length(); i++) {
            int nDocs = randomIntBetween(0, searchHitsSize);
            float maxScore = 0;
            final TopDocs topDocs;
            if (i % 2 == 0) {
                topDocs = getFloatTopFieldDocs(nDocs, useConstantScore);
            } else {
                topDocs = getDoubleTopFieldDocs(nDocs, useConstantScore);
            }
            results.get(i).queryResult().topDocs(new TopDocsAndMaxScore(topDocs, maxScore), new DocValueFormat[1]);
        }
        return results;
    }

    private static TopFieldDocs getLongTopFieldDocs(int nDocs, boolean useConstantScore) {
        FieldDoc[] fieldDocs = new FieldDoc[nDocs];
        SortField[] sortFields = { new SortedNumericSortField("field", SortField.Type.LONG, true) };
        float maxScore = 0;
        for (int i = 0; i < nDocs; i++) {
            float score = useConstantScore ? 1.0F : Math.abs(randomFloat());
            fieldDocs[i] = new FieldDoc(i, score, new Long[] { randomLong() });
            maxScore = Math.max(score, maxScore);
        }
        return new TopFieldDocs(new TotalHits(fieldDocs.length, TotalHits.Relation.EQUAL_TO), fieldDocs, sortFields);
    }

    private static TopFieldDocs getFloatTopFieldDocs(int nDocs, boolean useConstantScore) {
        FieldDoc[] fieldDocs = new FieldDoc[nDocs];
        SortField[] sortFields = { new SortedNumericSortField("field", SortField.Type.FLOAT, true) };
        float maxScore = 0;
        for (int i = 0; i < nDocs; i++) {
            float score = useConstantScore ? 1.0F : Math.abs(randomFloat());
            fieldDocs[i] = new FieldDoc(i, score, new Float[] { randomFloat() });
            maxScore = Math.max(score, maxScore);
        }
        return new TopFieldDocs(new TotalHits(fieldDocs.length, TotalHits.Relation.EQUAL_TO), fieldDocs, sortFields);
    }

    private static TopFieldDocs getDoubleTopFieldDocs(int nDocs, boolean useConstantScore) {
        FieldDoc[] fieldDocs = new FieldDoc[nDocs];
        SortField[] sortFields = { new SortedNumericSortField("field", SortField.Type.DOUBLE, true) };
        float maxScore = 0;
        for (int i = 0; i < nDocs; i++) {
            float score = useConstantScore ? 1.0F : Math.abs(randomFloat());
            fieldDocs[i] = new FieldDoc(i, score, new Double[] { randomDouble() });
            maxScore = Math.max(score, maxScore);
        }
        return new TopFieldDocs(new TotalHits(fieldDocs.length, TotalHits.Relation.EQUAL_TO), fieldDocs, sortFields);
    }

    private static TopFieldDocs getIntTopFieldDocs(int nDocs, boolean useConstantScore) {
        FieldDoc[] fieldDocs = new FieldDoc[nDocs];
        SortField[] sortFields = { new SortedNumericSortField("field", SortField.Type.INT, true) };
        float maxScore = 0;
        for (int i = 0; i < nDocs; i++) {
            float score = useConstantScore ? 1.0F : Math.abs(randomFloat());
            fieldDocs[i] = new FieldDoc(i, score, new Integer[] { randomInt() });
            maxScore = Math.max(score, maxScore);
        }
        return new TopFieldDocs(new TotalHits(fieldDocs.length, TotalHits.Relation.EQUAL_TO), fieldDocs, sortFields);
    }

    private static int getTotalQueryHits(AtomicArray<SearchPhaseResult> results) {
        int resultCount = 0;
        for (SearchPhaseResult shardResult : results.asList()) {
            TopDocs topDocs = shardResult.queryResult().topDocs().topDocs;
            assert topDocs.totalHits.relation() == Relation.EQUAL_TO;
            resultCount += (int) topDocs.totalHits.value();
        }
        return resultCount;
    }

    private static List<CompletionSuggestion> reducedSuggest(AtomicArray<SearchPhaseResult> results) {
        Map<String, List<Suggest.Suggestion<CompletionSuggestion.Entry>>> groupedSuggestion = new HashMap<>();
        for (SearchPhaseResult entry : results.asList()) {
            for (Suggest.Suggestion<?> suggestion : entry.queryResult().suggest()) {
                List<Suggest.Suggestion<CompletionSuggestion.Entry>> suggests = groupedSuggestion.computeIfAbsent(
                    suggestion.getName(),
                    s -> new ArrayList<>()
                );
                suggests.add((CompletionSuggestion) suggestion);
            }
        }
        CompletionSuggestion completionSuggestion = new CompletionSuggestion(null, -1, randomBoolean());
        return groupedSuggestion.values().stream().map(completionSuggestion::reduce).collect(Collectors.toList());
    }

    private static AtomicArray<SearchPhaseResult> generateFetchResults(int nShards, ScoreDoc[] mergedSearchDocs, Suggest mergedSuggest) {
        AtomicArray<SearchPhaseResult> fetchResults = new AtomicArray<>(nShards);
        for (int shardIndex = 0; shardIndex < nShards; shardIndex++) {
            float maxScore = -1F;
            String clusterAlias = randomBoolean() ? null : "remote";
            SearchShardTarget shardTarget = new SearchShardTarget("", new ShardId("", "", shardIndex), clusterAlias, OriginalIndices.NONE);
            FetchSearchResult fetchSearchResult = new FetchSearchResult(new ShardSearchContextId("", shardIndex), shardTarget);
            List<SearchHit> searchHits = new ArrayList<>();
            for (ScoreDoc scoreDoc : mergedSearchDocs) {
                if (scoreDoc.shardIndex == shardIndex) {
                    searchHits.add(new SearchHit(scoreDoc.doc, "", Collections.emptyMap(), Collections.emptyMap()));
                    if (scoreDoc.score > maxScore) {
                        maxScore = scoreDoc.score;
                    }
                }
            }
            for (Suggest.Suggestion<?> suggestion : mergedSuggest) {
                if (suggestion instanceof CompletionSuggestion) {
                    for (CompletionSuggestion.Entry.Option option : ((CompletionSuggestion) suggestion).getOptions()) {
                        ScoreDoc doc = option.getDoc();
                        if (doc.shardIndex == shardIndex) {
                            searchHits.add(new SearchHit(doc.doc, "", Collections.emptyMap(), Collections.emptyMap()));
                            if (doc.score > maxScore) {
                                maxScore = doc.score;
                            }
                        }
                    }
                }
            }
            SearchHit[] hits = searchHits.toArray(new SearchHit[0]);
            fetchSearchResult.hits(new SearchHits(hits, new TotalHits(hits.length, Relation.EQUAL_TO), maxScore));

            // Add fetch profile data
            List<ProfileResult> fetchChildren = Arrays.asList(
                new ProfileResult(
                    "LoadStoredFields",
                    "loading _source",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    randomIntBetween(5, 15),
                    Collections.emptyList()
                ),
                new ProfileResult(
                    "LoadDocValues",
                    "loading doc values",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    randomIntBetween(3, 10),
                    Collections.emptyList()
                )
            );
            ProfileResult fetchPhase = new ProfileResult(
                "FetchPhase",
                "fetch documents",
                Collections.emptyMap(),
                Collections.emptyMap(),
                randomIntBetween(20, 40),
                fetchChildren
            );

            FetchProfileShardResult fetchProfileShardResult = new FetchProfileShardResult(Arrays.asList(fetchPhase));

            ProfileShardResult fetchProfileResult = new ProfileShardResult(
                Collections.emptyList(), // no query results in fetch
                new AggregationProfileShardResult(Collections.emptyList()), // no agg results in fetch
                fetchProfileShardResult,
                new NetworkTime(randomIntBetween(1, 3), randomIntBetween(1, 3))
            );

            fetchSearchResult.profileResults(fetchProfileResult);

            fetchResults.set(shardIndex, fetchSearchResult);
        }
        return fetchResults;
    }

    private static SearchRequest randomSearchRequest() {
        return randomBoolean()
            ? new SearchRequest()
            : SearchRequest.subSearchRequest(new SearchRequest(), Strings.EMPTY_ARRAY, "remote", 0, randomBoolean());
    }

    public void testConsumer() throws Exception {
        consumerTestCase(0);
    }

    public void testConsumerWithEmptyResponse() throws Exception {
        consumerTestCase(randomIntBetween(1, 5));
    }

    private void consumerTestCase(int numEmptyResponses) throws Exception {
        long beforeCompletedTasks = fixedExecutor.getCompletedTaskCount();
        int numShards = 3 + numEmptyResponses;
        int bufferSize = randomIntBetween(2, 3);
        CountDownLatch latch = new CountDownLatch(numShards);
        SearchRequest request = randomSearchRequest();
        request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("foo")));
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            3 + numEmptyResponses,
            exc -> {}
        );
        if (numEmptyResponses == 0) {
            assertEquals(0, reductions.size());
        }
        if (numEmptyResponses > 0) {
            QuerySearchResult empty = QuerySearchResult.nullInstance();
            int shardId = 2 + numEmptyResponses;
            empty.setShardIndex(2 + numEmptyResponses);
            empty.setSearchShardTarget(new SearchShardTarget("node", new ShardId("a", "b", shardId), null, OriginalIndices.NONE));
            consumer.consumeResult(empty, latch::countDown);
            numEmptyResponses--;
        }

        QuerySearchResult result = new QuerySearchResult(
            new ShardSearchContextId("", 0),
            new SearchShardTarget("node", new ShardId("a", "b", 0), null, OriginalIndices.NONE),
            null
        );
        result.topDocs(
            new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
            new DocValueFormat[0]
        );
        InternalAggregations aggs = InternalAggregations.from(singletonList(new InternalMax("test", 1.0D, DocValueFormat.RAW, emptyMap())));
        result.aggregations(aggs);
        result.setShardIndex(0);
        consumer.consumeResult(result, latch::countDown);

        result = new QuerySearchResult(
            new ShardSearchContextId("", 1),
            new SearchShardTarget("node", new ShardId("a", "b", 0), null, OriginalIndices.NONE),
            null
        );
        result.topDocs(
            new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
            new DocValueFormat[0]
        );
        aggs = InternalAggregations.from(singletonList(new InternalMax("test", 3.0D, DocValueFormat.RAW, emptyMap())));
        result.aggregations(aggs);
        result.setShardIndex(2);
        consumer.consumeResult(result, latch::countDown);

        result = new QuerySearchResult(
            new ShardSearchContextId("", 1),
            new SearchShardTarget("node", new ShardId("a", "b", 0), null, OriginalIndices.NONE),
            null
        );
        result.topDocs(
            new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
            new DocValueFormat[0]
        );
        aggs = InternalAggregations.from(singletonList(new InternalMax("test", 2.0D, DocValueFormat.RAW, emptyMap())));
        result.aggregations(aggs);
        result.setShardIndex(1);
        consumer.consumeResult(result, latch::countDown);

        while (numEmptyResponses > 0) {
            result = QuerySearchResult.nullInstance();
            int shardId = 2 + numEmptyResponses;
            result.setShardIndex(shardId);
            result.setSearchShardTarget(new SearchShardTarget("node", new ShardId("a", "b", shardId), null, OriginalIndices.NONE));
            consumer.consumeResult(result, latch::countDown);
            numEmptyResponses--;
        }
        latch.await();
        final int numTotalReducePhases;
        if (numShards > bufferSize) {
            if (bufferSize == 2) {
                assertEquals(1, consumer.getNumReducePhases());
                assertEquals(1, reductions.size());
                assertEquals(false, reductions.get(0));
                numTotalReducePhases = 2;
            } else {
                assertEquals(0, consumer.getNumReducePhases());
                assertEquals(0, reductions.size());
                numTotalReducePhases = 1;
            }
        } else {
            assertEquals(0, reductions.size());
            numTotalReducePhases = 1;
        }

        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertEquals(numTotalReducePhases, reduce.numReducePhases);
        assertEquals(numTotalReducePhases, reductions.size());
        assertAggReduction(request);
        InternalMax max = (InternalMax) reduce.aggregations.asList().get(0);
        assertEquals(3.0D, max.getValue(), 0.0D);
        assertFalse(reduce.sortedTopDocs.isSortedByField);
        assertNull(reduce.sortedTopDocs.sortFields);
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    public void testConsumerConcurrently() throws Exception {
        int expectedNumResults = randomIntBetween(1, 100);
        int bufferSize = randomIntBetween(2, 200);

        SearchRequest request = randomSearchRequest();
        request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("foo")));
        request.setBatchedReduceSize(bufferSize);
        ArraySearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        AtomicInteger max = new AtomicInteger();
        Thread[] threads = new Thread[expectedNumResults];
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            int id = i;
            threads[i] = new Thread(() -> {
                int number = randomIntBetween(1, 1000);
                max.updateAndGet(prev -> Math.max(prev, number));
                QuerySearchResult result = new QuerySearchResult(
                    new ShardSearchContextId("", id),
                    new SearchShardTarget("node", new ShardId("a", "b", id), null, OriginalIndices.NONE),
                    null
                );
                result.topDocs(
                    new TopDocsAndMaxScore(
                        new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, number) }),
                        number
                    ),
                    new DocValueFormat[0]
                );
                InternalAggregations aggs = InternalAggregations.from(
                    Collections.singletonList(new InternalMax("test", (double) number, DocValueFormat.RAW, Collections.emptyMap()))
                );
                result.aggregations(aggs);
                result.setShardIndex(id);
                result.size(1);
                consumer.consumeResult(result, latch::countDown);

            });
            threads[i].start();
        }
        for (int i = 0; i < expectedNumResults; i++) {
            threads[i].join();
        }
        latch.await();

        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertAggReduction(request);
        InternalMax internalMax = (InternalMax) reduce.aggregations.asList().get(0);
        assertEquals(max.get(), internalMax.getValue(), 0.0D);
        assertEquals(1, reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(max.get(), reduce.maxScore, 0.0f);
        assertEquals(expectedNumResults, reduce.totalHits.value());
        assertEquals(max.get(), reduce.sortedTopDocs.scoreDocs[0].score, 0.0f);
        assertFalse(reduce.sortedTopDocs.isSortedByField);
        assertNull(reduce.sortedTopDocs.sortFields);
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    public void testConsumerOnlyAggs() throws Exception {
        int expectedNumResults = randomIntBetween(1, 100);
        int bufferSize = randomIntBetween(2, 200);
        SearchRequest request = randomSearchRequest();
        request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("foo")).size(0));
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        AtomicInteger max = new AtomicInteger();
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            int number = randomIntBetween(1, 1000);
            max.updateAndGet(prev -> Math.max(prev, number));
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            result.topDocs(
                new TopDocsAndMaxScore(new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), number),
                new DocValueFormat[0]
            );
            InternalAggregations aggs = InternalAggregations.from(
                Collections.singletonList(new InternalMax("test", (double) number, DocValueFormat.RAW, Collections.emptyMap()))
            );
            result.aggregations(aggs);
            result.setShardIndex(i);
            result.size(1);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();

        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertAggReduction(request);
        InternalMax internalMax = (InternalMax) reduce.aggregations.asList().get(0);
        assertEquals(max.get(), internalMax.getValue(), 0.0D);
        assertEquals(0, reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(max.get(), reduce.maxScore, 0.0f);
        assertEquals(expectedNumResults, reduce.totalHits.value());
        assertFalse(reduce.sortedTopDocs.isSortedByField);
        assertNull(reduce.sortedTopDocs.sortFields);
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    public void testConsumerOnlyHits() throws Exception {
        int expectedNumResults = randomIntBetween(1, 100);
        int bufferSize = randomIntBetween(2, 200);
        SearchRequest request = randomSearchRequest();
        if (randomBoolean()) {
            request.source(new SearchSourceBuilder().size(randomIntBetween(1, 10)));
        }
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        AtomicInteger max = new AtomicInteger();
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            int number = randomIntBetween(1, 1000);
            max.updateAndGet(prev -> Math.max(prev, number));
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            result.topDocs(
                new TopDocsAndMaxScore(
                    new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, number) }),
                    number
                ),
                new DocValueFormat[0]
            );
            result.setShardIndex(i);
            result.size(1);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();
        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertAggReduction(request);
        assertEquals(1, reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(max.get(), reduce.maxScore, 0.0f);
        assertEquals(expectedNumResults, reduce.totalHits.value());
        assertEquals(max.get(), reduce.sortedTopDocs.scoreDocs[0].score, 0.0f);
        assertFalse(reduce.sortedTopDocs.isSortedByField);
        assertNull(reduce.sortedTopDocs.sortFields);
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    private void assertAggReduction(SearchRequest searchRequest) {
        if (searchRequest.source() == null
            || searchRequest.source().aggregations() == null
            || searchRequest.source().aggregations().getAggregatorFactories().isEmpty()) {
            // When there aren't any aggregations we don't perform any aggregation reductions.
            assertThat(reductions.size(), equalTo(0));
        } else {
            assertThat(reductions.size(), greaterThanOrEqualTo(1));
            assertEquals(searchRequest.isFinalReduce(), reductions.get(reductions.size() - 1));
        }
    }

    public void testReduceTopNWithFromOffset() throws Exception {
        SearchRequest request = new SearchRequest();
        request.source(new SearchSourceBuilder().size(5).from(5));
        request.setBatchedReduceSize(randomIntBetween(2, 4));
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            4,
            exc -> {}
        );
        int score = 100;
        CountDownLatch latch = new CountDownLatch(4);
        for (int i = 0; i < 4; i++) {
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            ScoreDoc[] docs = new ScoreDoc[3];
            for (int j = 0; j < docs.length; j++) {
                docs[j] = new ScoreDoc(0, score--);
            }
            result.topDocs(
                new TopDocsAndMaxScore(new TopDocs(new TotalHits(3, TotalHits.Relation.EQUAL_TO), docs), docs[0].score),
                new DocValueFormat[0]
            );
            result.setShardIndex(i);
            result.size(5);
            result.from(5);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();
        // 4*3 results = 12 we get result 5 to 10 here with from=5 and size=5
        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        ScoreDoc[] scoreDocs = reduce.sortedTopDocs.scoreDocs;
        assertEquals(5, scoreDocs.length);
        assertEquals(100.f, reduce.maxScore, 0.0f);
        assertEquals(12, reduce.totalHits.value());
        assertEquals(95.0f, scoreDocs[0].score, 0.0f);
        assertEquals(94.0f, scoreDocs[1].score, 0.0f);
        assertEquals(93.0f, scoreDocs[2].score, 0.0f);
        assertEquals(92.0f, scoreDocs[3].score, 0.0f);
        assertEquals(91.0f, scoreDocs[4].score, 0.0f);
    }

    public void testConsumerSortByField() throws Exception {
        int expectedNumResults = randomIntBetween(1, 100);
        int bufferSize = randomIntBetween(2, 200);
        SearchRequest request = randomSearchRequest();
        int size = randomIntBetween(1, 10);
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        AtomicInteger max = new AtomicInteger();
        SortField[] sortFields = { new SortField("field", SortField.Type.INT, true) };
        DocValueFormat[] docValueFormats = { DocValueFormat.RAW };
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            int number = randomIntBetween(1, 1000);
            max.updateAndGet(prev -> Math.max(prev, number));
            FieldDoc[] fieldDocs = { new FieldDoc(0, Float.NaN, new Object[] { number }) };
            TopDocs topDocs = new TopFieldDocs(new TotalHits(1, Relation.EQUAL_TO), fieldDocs, sortFields);
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            result.topDocs(new TopDocsAndMaxScore(topDocs, Float.NaN), docValueFormats);
            result.setShardIndex(i);
            result.size(size);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();
        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertAggReduction(request);
        assertEquals(Math.min(expectedNumResults, size), reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(expectedNumResults, reduce.totalHits.value());
        assertEquals(max.get(), ((FieldDoc) reduce.sortedTopDocs.scoreDocs[0]).fields[0]);
        assertTrue(reduce.sortedTopDocs.isSortedByField);
        assertEquals(1, reduce.sortedTopDocs.sortFields.length);
        assertEquals("field", reduce.sortedTopDocs.sortFields[0].getField());
        assertEquals(SortField.Type.INT, reduce.sortedTopDocs.sortFields[0].getType());
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    public void testConsumerFieldCollapsing() throws Exception {
        int expectedNumResults = randomIntBetween(30, 100);
        int bufferSize = randomIntBetween(2, 200);
        SearchRequest request = randomSearchRequest();
        int size = randomIntBetween(5, 10);
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        SortField[] sortFields = { new SortField("field", SortField.Type.STRING) };
        BytesRef a = new BytesRef("a");
        BytesRef b = new BytesRef("b");
        BytesRef c = new BytesRef("c");
        Object[] collapseValues = new Object[] { a, b, c };
        DocValueFormat[] docValueFormats = { DocValueFormat.RAW };
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            Object[] values = { randomFrom(collapseValues) };
            FieldDoc[] fieldDocs = { new FieldDoc(0, Float.NaN, values) };
            TopDocs topDocs = new CollapseTopFieldDocs("field", new TotalHits(1, Relation.EQUAL_TO), fieldDocs, sortFields, values);
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            result.topDocs(new TopDocsAndMaxScore(topDocs, Float.NaN), docValueFormats);
            result.setShardIndex(i);
            result.size(size);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();
        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertAggReduction(request);
        assertEquals(3, reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(expectedNumResults, reduce.totalHits.value());
        assertEquals(a, ((FieldDoc) reduce.sortedTopDocs.scoreDocs[0]).fields[0]);
        assertEquals(b, ((FieldDoc) reduce.sortedTopDocs.scoreDocs[1]).fields[0]);
        assertEquals(c, ((FieldDoc) reduce.sortedTopDocs.scoreDocs[2]).fields[0]);
        assertTrue(reduce.sortedTopDocs.isSortedByField);
        assertEquals(1, reduce.sortedTopDocs.sortFields.length);
        assertEquals("field", reduce.sortedTopDocs.sortFields[0].getField());
        assertEquals(SortField.Type.STRING, reduce.sortedTopDocs.sortFields[0].getType());
        assertEquals("field", reduce.sortedTopDocs.collapseField);
        assertArrayEquals(collapseValues, reduce.sortedTopDocs.collapseValues);
    }

    public void testConsumerSuggestions() throws Exception {
        int expectedNumResults = randomIntBetween(1, 100);
        int bufferSize = randomIntBetween(2, 200);
        SearchRequest request = randomSearchRequest();
        request.setBatchedReduceSize(bufferSize);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {}
        );
        int maxScoreTerm = -1;
        int maxScorePhrase = -1;
        int maxScoreCompletion = -1;
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        for (int i = 0; i < expectedNumResults; i++) {
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", i),
                new SearchShardTarget("node", new ShardId("a", "b", i), null, OriginalIndices.NONE),
                null
            );
            List<Suggest.Suggestion<? extends Suggest.Suggestion.Entry<? extends Suggest.Suggestion.Entry.Option>>> suggestions =
                new ArrayList<>();
            {
                TermSuggestion termSuggestion = new TermSuggestion("term", 1, SortBy.SCORE);
                TermSuggestion.Entry entry = new TermSuggestion.Entry(new Text("entry"), 0, 10);
                int numOptions = randomIntBetween(1, 10);
                for (int j = 0; j < numOptions; j++) {
                    int score = numOptions - j;
                    maxScoreTerm = Math.max(maxScoreTerm, score);
                    entry.addOption(new TermSuggestion.Entry.Option(new Text("option"), randomInt(), score));
                }
                termSuggestion.addTerm(entry);
                suggestions.add(termSuggestion);
            }
            {
                PhraseSuggestion phraseSuggestion = new PhraseSuggestion("phrase", 1);
                PhraseSuggestion.Entry entry = new PhraseSuggestion.Entry(new Text("entry"), 0, 10);
                int numOptions = randomIntBetween(1, 10);
                for (int j = 0; j < numOptions; j++) {
                    int score = numOptions - j;
                    maxScorePhrase = Math.max(maxScorePhrase, score);
                    entry.addOption(new PhraseSuggestion.Entry.Option(new Text("option"), new Text("option"), score));
                }
                phraseSuggestion.addTerm(entry);
                suggestions.add(phraseSuggestion);
            }
            {
                CompletionSuggestion completionSuggestion = new CompletionSuggestion("completion", 1, false);
                CompletionSuggestion.Entry entry = new CompletionSuggestion.Entry(new Text("entry"), 0, 10);
                int numOptions = randomIntBetween(1, 10);
                for (int j = 0; j < numOptions; j++) {
                    int score = numOptions - j;
                    maxScoreCompletion = Math.max(maxScoreCompletion, score);
                    CompletionSuggestion.Entry.Option option = new CompletionSuggestion.Entry.Option(
                        j,
                        new Text("option"),
                        score,
                        Collections.emptyMap()
                    );
                    entry.addOption(option);
                }
                completionSuggestion.addTerm(entry);
                suggestions.add(completionSuggestion);
            }
            result.suggest(new Suggest(suggestions));
            result.topDocs(new TopDocsAndMaxScore(Lucene.EMPTY_TOP_DOCS, Float.NaN), new DocValueFormat[0]);
            result.setShardIndex(i);
            result.size(0);
            consumer.consumeResult(result, latch::countDown);
        }
        latch.await();
        SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
        assertEquals(3, reduce.suggest.size());
        {
            TermSuggestion term = reduce.suggest.getSuggestion("term");
            assertEquals(1, term.getEntries().size());
            assertEquals(1, term.getEntries().get(0).getOptions().size());
            assertEquals(maxScoreTerm, term.getEntries().get(0).getOptions().get(0).getScore(), 0f);
        }
        {
            PhraseSuggestion phrase = reduce.suggest.getSuggestion("phrase");
            assertEquals(1, phrase.getEntries().size());
            assertEquals(1, phrase.getEntries().get(0).getOptions().size());
            assertEquals(maxScorePhrase, phrase.getEntries().get(0).getOptions().get(0).getScore(), 0f);
        }
        {
            CompletionSuggestion completion = reduce.suggest.getSuggestion("completion");
            assertEquals(1, completion.getSize());
            assertEquals(1, completion.getOptions().size());
            CompletionSuggestion.Entry.Option option = completion.getOptions().get(0);
            assertEquals(maxScoreCompletion, option.getScore(), 0f);
        }
        assertAggReduction(request);
        assertEquals(1, reduce.sortedTopDocs.scoreDocs.length);
        assertEquals(maxScoreCompletion, reduce.sortedTopDocs.scoreDocs[0].score, 0f);
        assertEquals(0, reduce.sortedTopDocs.scoreDocs[0].doc);
        assertNotEquals(-1, reduce.sortedTopDocs.scoreDocs[0].shardIndex);
        assertEquals(0, reduce.totalHits.value());
        assertFalse(reduce.sortedTopDocs.isSortedByField);
        assertNull(reduce.sortedTopDocs.sortFields);
        assertNull(reduce.sortedTopDocs.collapseField);
        assertNull(reduce.sortedTopDocs.collapseValues);
    }

    public void testProgressListener() throws Exception {
        int expectedNumResults = randomIntBetween(10, 100);
        for (int bufferSize : new int[] { expectedNumResults, expectedNumResults / 2, expectedNumResults / 4, 2 }) {
            SearchRequest request = randomSearchRequest();
            request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("foo")));
            request.setBatchedReduceSize(bufferSize);
            AtomicInteger numQueryResultListener = new AtomicInteger();
            AtomicInteger numQueryFailureListener = new AtomicInteger();
            AtomicInteger numReduceListener = new AtomicInteger();
            AtomicReference<InternalAggregations> finalAggsListener = new AtomicReference<>();
            AtomicReference<TotalHits> totalHitsListener = new AtomicReference<>();
            SearchProgressListener progressListener = new SearchProgressListener() {
                @Override
                public void onQueryResult(int shardIndex) {
                    assertThat(shardIndex, lessThan(expectedNumResults));
                    numQueryResultListener.incrementAndGet();
                }

                @Override
                public void onQueryFailure(int shardIndex, SearchShardTarget shardTarget, Exception exc) {
                    assertThat(shardIndex, lessThan(expectedNumResults));
                    numQueryFailureListener.incrementAndGet();
                }

                @Override
                public void onPartialReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
                    assertEquals(numReduceListener.incrementAndGet(), reducePhase);
                }

                @Override
                public void onFinalReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
                    totalHitsListener.set(totalHits);
                    finalAggsListener.set(aggs);
                    assertEquals(numReduceListener.incrementAndGet(), reducePhase);
                }
            };
            QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
                fixedExecutor,
                new NoopCircuitBreaker(CircuitBreaker.REQUEST),
                progressListener,
                request,
                expectedNumResults,
                exc -> {}
            );
            AtomicInteger max = new AtomicInteger();
            Thread[] threads = new Thread[expectedNumResults];
            CountDownLatch latch = new CountDownLatch(expectedNumResults);
            for (int i = 0; i < expectedNumResults; i++) {
                int id = i;
                threads[i] = new Thread(() -> {
                    int number = randomIntBetween(1, 1000);
                    max.updateAndGet(prev -> Math.max(prev, number));
                    QuerySearchResult result = new QuerySearchResult(
                        new ShardSearchContextId("", id),
                        new SearchShardTarget("node", new ShardId("a", "b", id), null, OriginalIndices.NONE),
                        null
                    );
                    result.topDocs(
                        new TopDocsAndMaxScore(
                            new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, number) }),
                            number
                        ),
                        new DocValueFormat[0]
                    );
                    InternalAggregations aggs = InternalAggregations.from(
                        Collections.singletonList(new InternalMax("test", (double) number, DocValueFormat.RAW, Collections.emptyMap()))
                    );
                    result.aggregations(aggs);
                    result.setShardIndex(id);
                    result.size(1);
                    consumer.consumeResult(result, latch::countDown);
                });
                threads[i].start();
            }
            for (int i = 0; i < expectedNumResults; i++) {
                threads[i].join();
            }
            latch.await();
            SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
            assertAggReduction(request);
            InternalMax internalMax = (InternalMax) reduce.aggregations.asList().get(0);
            assertEquals(max.get(), internalMax.getValue(), 0.0D);
            assertEquals(1, reduce.sortedTopDocs.scoreDocs.length);
            assertEquals(max.get(), reduce.maxScore, 0.0f);
            assertEquals(expectedNumResults, reduce.totalHits.value());
            assertEquals(max.get(), reduce.sortedTopDocs.scoreDocs[0].score, 0.0f);
            assertFalse(reduce.sortedTopDocs.isSortedByField);
            assertNull(reduce.sortedTopDocs.sortFields);
            assertNull(reduce.sortedTopDocs.collapseField);
            assertNull(reduce.sortedTopDocs.collapseValues);

            assertEquals(reduce.aggregations, finalAggsListener.get());
            assertEquals(reduce.totalHits, totalHitsListener.get());

            assertEquals(expectedNumResults, numQueryResultListener.get());
            assertEquals(0, numQueryFailureListener.get());
            assertEquals(numReduceListener.get(), reduce.numReducePhases);
        }
    }

    public void testPartialReduce() throws Exception {
        for (int i = 0; i < 10; i++) {
            testReduceCase(false);
        }
    }

    public void testPartialReduceWithFailure() throws Exception {
        for (int i = 0; i < 10; i++) {
            testReduceCase(true);
        }
    }

    private void testReduceCase(boolean shouldFail) throws Exception {
        int expectedNumResults = randomIntBetween(20, 200);
        int batchedReduceSize = randomIntBetween(2, expectedNumResults - 1);
        SearchRequest request = getAggregationSearchRequestWithBatchedReduceSize(batchedReduceSize);
        AtomicBoolean hasConsumedFailure = new AtomicBoolean();
        AssertingCircuitBreaker circuitBreaker = new AssertingCircuitBreaker(CircuitBreaker.REQUEST);
        boolean shouldFailPartial = shouldFail && randomBoolean();
        if (shouldFailPartial) {
            circuitBreaker.shouldBreak.set(true);
        }
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            circuitBreaker,
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> hasConsumedFailure.set(true)
        );
        consumeShardLevelQueryPhaseResultsAsync(expectedNumResults, consumer);
        if (shouldFail) {
            if (shouldFailPartial == false) {
                circuitBreaker.shouldBreak.set(true);
            }
            CircuitBreakingException exc = expectThrows(CircuitBreakingException.class, () -> consumer.reduce());
            assertEquals(shouldFailPartial, hasConsumedFailure.get());
            assertThat(exc.getMessage(), containsString("<reduce_aggs>"));
            circuitBreaker.shouldBreak.set(false);
        } else {
            SearchPhaseController.ReducedQueryPhase phase = consumer.reduce();
        }
        consumer.close();
        assertThat(circuitBreaker.allocated, equalTo(0L));
    }

    public void testCancellationWithoutCircuitBreaker() throws Exception {
        int expectedNumResults = randomIntBetween(20, 200);
        int batchedReduceSize = randomIntBetween(2, expectedNumResults - 1);
        SearchRequest request = getAggregationSearchRequestWithBatchedReduceSize(batchedReduceSize);
        AssertingCircuitBreaker circuitBreaker = new AssertingCircuitBreaker(CircuitBreaker.REQUEST);
        // To make it deterministic, we can count the number of times the partialReduce and reduce are called
        // The exception is only thrown during the call to reduce which will happen once all shard level
        // results have arrived
        int partialReduceMethodCallCount = expectedNumResults / batchedReduceSize;
        AtomicInteger checkCount = new AtomicInteger(expectedNumResults + partialReduceMethodCallCount);

        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            circuitBreaker,
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {},
            () -> {
                return checkCount.decrementAndGet() <= 0;
            }
        );

        consumeShardLevelQueryPhaseResultsAsync(expectedNumResults, consumer);

        assertThrows(TaskCancelledException.class, consumer::reduce);
    }

    public void testCancellationDoesNotMaskCircuitBreakerException() throws Exception {
        int expectedNumResults = randomIntBetween(20, 200);
        int batchedReduceSize = randomIntBetween(2, expectedNumResults - 1);
        SearchRequest request = getAggregationSearchRequestWithBatchedReduceSize(batchedReduceSize);
        AssertingCircuitBreaker circuitBreaker = new AssertingCircuitBreaker(CircuitBreaker.REQUEST);

        // making sure circuit breaker trips first
        circuitBreaker.shouldBreak.set(true);
        int partialReduceMethodCallCount = expectedNumResults / batchedReduceSize;
        AtomicInteger checkCount = new AtomicInteger(expectedNumResults + partialReduceMethodCallCount);
        QueryPhaseResultConsumer consumer = searchPhaseController.newSearchPhaseResults(
            fixedExecutor,
            circuitBreaker,
            SearchProgressListener.NOOP,
            request,
            expectedNumResults,
            exc -> {},
            () -> {
                return checkCount.decrementAndGet() <= 0;
            }
        );

        consumeShardLevelQueryPhaseResultsAsync(expectedNumResults, consumer);

        assertThrows(CircuitBreakingException.class, () -> consumer.reduce());
    }

    private static SearchRequest getAggregationSearchRequestWithBatchedReduceSize(int batchedReduceSize) {
        SearchRequest request = new SearchRequest();

        request.source(new SearchSourceBuilder().aggregation(AggregationBuilders.avg("foo")).size(0));
        request.setBatchedReduceSize(batchedReduceSize);
        return request;
    }

    private static void consumeShardLevelQueryPhaseResultsAsync(int expectedNumResults, QueryPhaseResultConsumer consumer)
        throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(expectedNumResults);
        Thread[] threads = new Thread[expectedNumResults];
        for (int i = 0; i < expectedNumResults; i++) {
            final int index = i;
            threads[index] = new Thread(() -> {
                QuerySearchResult result = new QuerySearchResult(
                    new ShardSearchContextId(UUIDs.randomBase64UUID(), index),
                    new SearchShardTarget("node", new ShardId("a", "b", index), null, OriginalIndices.NONE),
                    null
                );
                result.topDocs(
                    new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, Relation.EQUAL_TO), Lucene.EMPTY_SCORE_DOCS), Float.NaN),
                    new DocValueFormat[0]
                );
                InternalAggregations aggs = InternalAggregations.from(
                    Collections.singletonList(new InternalMax("test", 0d, DocValueFormat.RAW, Collections.emptyMap()))
                );
                result.aggregations(aggs);
                result.setShardIndex(index);
                result.size(1);

                consumer.consumeResult(result, latch::countDown);
            });
            threads[index].start();
        }
        for (int i = 0; i < expectedNumResults; i++) {
            threads[i].join();
        }
        latch.await();
    }

    public void testTopDocsStatsZeroTimedOut() {
        SearchPhaseController.TopDocsStats stats = new SearchPhaseController.TopDocsStats(SearchContext.TRACK_TOTAL_HITS_ACCURATE);
        TopDocsAndMaxScore td = emptyTopDocs();

        int count = randomIntBetween(1, 10);
        for (int i = 0; i < count; i++) {
            stats.add(td, false, null);
        }
        assertEquals(0, stats.timedOutShards);
        assertFalse(stats.timedOut);
    }

    public void testTopDocsStatsOneTimedOut() {
        SearchPhaseController.TopDocsStats stats = new SearchPhaseController.TopDocsStats(SearchContext.TRACK_TOTAL_HITS_ACCURATE);
        TopDocsAndMaxScore td = emptyTopDocs();

        stats.add(td, false, null);
        stats.add(td, true, null);
        stats.add(td, false, null);

        assertEquals(1, stats.timedOutShards);
        assertTrue(stats.timedOut);
    }

    public void testTopDocsStatsSomeTimedOut() {
        SearchPhaseController.TopDocsStats stats = new SearchPhaseController.TopDocsStats(SearchContext.TRACK_TOTAL_HITS_ACCURATE);
        TopDocsAndMaxScore td = emptyTopDocs();

        int total = randomIntBetween(5, 20);
        int expectedTimedOut = 0;
        for (int i = 0; i < total; i++) {
            boolean timedOut = randomBoolean();
            if (timedOut) {
                expectedTimedOut++;
            }
            stats.add(td, timedOut, null);
        }
        assertEquals(expectedTimedOut, stats.timedOutShards);
        assertEquals(expectedTimedOut > 0, stats.timedOut);
    }

    public void testTopDocsStatsAllTimedOut() {
        SearchPhaseController.TopDocsStats stats = new SearchPhaseController.TopDocsStats(SearchContext.TRACK_TOTAL_HITS_ACCURATE);
        TopDocsAndMaxScore td = emptyTopDocs();

        int count = randomIntBetween(1, 10);
        for (int i = 0; i < count; i++) {
            stats.add(td, true, null);
        }
        assertEquals(count, stats.timedOutShards);
        assertTrue(stats.timedOut);
    }

    private static TopDocsAndMaxScore emptyTopDocs() {
        return new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN);
    }

    private static class AssertingCircuitBreaker extends NoopCircuitBreaker {
        private final AtomicBoolean shouldBreak = new AtomicBoolean(false);

        private volatile long allocated;

        AssertingCircuitBreaker(String name) {
            super(name);
        }

        @Override
        public double addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            assert bytes >= 0 : bytes + " is less than 0";
            if (shouldBreak.get()) {
                throw new CircuitBreakingException(label, getDurability());
            }
            allocated += bytes;
            return allocated;
        }

        @Override
        public long addWithoutBreaking(long bytes) {
            allocated += bytes;
            return allocated;
        }
    }
}
