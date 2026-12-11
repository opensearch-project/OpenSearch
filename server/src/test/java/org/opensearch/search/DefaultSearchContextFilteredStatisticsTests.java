/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.opensearch.Version;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.search.SearchShardTask;
import org.opensearch.action.search.SearchType;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.MockBigArrays;
import org.opensearch.common.util.MockPageCacheRecycler;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.index.IndexService;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.cache.IndexCache;
import org.opensearch.index.cache.filteredstats.FilteredStatsCache;
import org.opensearch.index.cache.filteredstats.IndicesFilteredStatsCache;
import org.opensearch.index.cache.query.QueryCache;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.search.dfs.DfsPhase;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ReaderContext;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.search.internal.VisibleSubsetStatistics;
import org.opensearch.search.rescore.QueryRescorer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.Collections;
import java.util.UUID;
import java.util.function.Function;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * How {@link DefaultSearchContext} uses an alias's scoring mode to decide which documents relevance statistics cover,
 * and what it scores with when they cannot be scoped.
 */
public class DefaultSearchContextFilteredStatisticsTests extends OpenSearchTestCase {

    private static final Query ALIAS = new TermQuery(new Term("region", "x"));
    /** A narrower filter, for the ceiling test. */
    private static final Query RESTRICTION = new TermQuery(new Term("dept", "visible"));

    private ThreadPool threadPool;
    private Directory dir;
    private RandomIndexWriter writer;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getClass().getName());
        dir = newDirectory();
        writer = new RandomIndexWriter(random(), dir);
        for (int i = 0; i < 6; i++) {
            Document doc = new Document();
            doc.add(new StringField("dept", i % 2 == 0 ? "visible" : "hidden", Field.Store.NO));
            doc.add(new StringField("region", i < 4 ? "x" : "y", Field.Store.NO));
            writer.addDocument(doc);
        }
        writer.commit();
    }

    @Override
    public void tearDown() throws Exception {
        writer.close();
        dir.close();
        terminate(threadPool);
        super.tearDown();
    }

    public void testNoAliasAndNoRestrictionScopesNothing() throws IOException {
        try (DefaultSearchContext context = context(null, -1)) {
            assertNull(context.filteredStatisticsFilter());
            assertFalse(context.useFilteredStatistics());
        }
    }

    public void testFilteredStatsAliasAloneScopesToTheAlias() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, -1)) {
            context.preProcess(false);
            assertEquals(ALIAS, context.filteredStatisticsFilter());
            assertTrue(context.useFilteredStatistics());
        }
    }

    public void testUnfilteredStatsAliasScopesNothing() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.UNFILTERED_STATS, -1)) {
            context.preProcess(false);
            assertNull("a unfiltered_stats alias does not scope statistics", context.filteredStatisticsFilter());
            assertFalse(context.useFilteredStatistics());
        }
    }

    public void testNoStatsAliasSuppressesScoringSoNothingIsScoped() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.NO_STATS, -1)) {
            context.preProcess(false);
            assertNull(context.filteredStatisticsFilter());
            assertFalse(context.useFilteredStatistics());
        }
    }

    public void testFilteredStatsAliasWithinBudgetKeepsRelevanceScoring() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, 100)) {
            context.preProcess(false);
            assertTrue(context.useFilteredStatistics());
            assertThat(context.query(), not(instanceOf(ConstantScoreQuery.class)));
        }
    }

    public void testFilteredStatsAliasOverBudgetScoresWithConstantScore() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, 0)) {
            context.preProcess(false);
            assertFalse(context.useFilteredStatistics());
            assertThat(context.query(), instanceOf(ConstantScoreQuery.class));
        }
    }

    public void testCacheComesFromTheIndex() throws IOException {
        try (DefaultSearchContext context = context(null, -1)) {
            assertSame(cache, context.filteredStatsCache());
        }
    }

    private FilteredStatsCache cache;

    public void testRestrictsStatisticsFollowsTheAliasMode() throws IOException {
        try (DefaultSearchContext context = context(null, -1)) {
            assertFalse(context.restrictsStatistics());
        }
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.UNFILTERED_STATS, -1)) {
            assertFalse("unfiltered_stats keeps today's whole-index statistics", context.restrictsStatistics());
        }
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.NO_STATS, -1)) {
            assertTrue(context.restrictsStatistics());
        }
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, -1)) {
            assertTrue(context.restrictsStatistics());
        }
    }

    public void testDfsOverBudgetShipsNoStatistics() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, 0)) {
            context.parsedQuery(new ParsedQuery(new TermQuery(new Term("dept", "visible"))));
            context.setTask(mock(SearchShardTask.class));
            // The main query falls back to constant score and reads no statistics; a rescore query still scores, so
            // without the guard its whole-shard statistics would reach the coordinator.
            QueryRescorer.QueryRescoreContext rescore = new QueryRescorer.QueryRescoreContext(10);
            rescore.setParsedQuery(new ParsedQuery(new TermQuery(new Term("dept", "hidden"))));
            context.addRescore(rescore);
            context.preProcess(false);
            new DfsPhase().execute(context);
            assertEquals("a shard that falls back must not ship whole-shard statistics", 0, context.dfsResult().terms().length);
            assertTrue(context.dfsResult().fieldStatistics().isEmpty());
        }
    }

    public void testDfsWithinBudgetShipsScopedStatistics() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, -1)) {
            context.parsedQuery(new ParsedQuery(new TermQuery(new Term("dept", "visible"))));
            context.setTask(mock(SearchShardTask.class));
            context.preProcess(false);
            new DfsPhase().execute(context);
            assertEquals(1, context.dfsResult().terms().length);
            // the alias admits documents 0..3, and 0 and 2 of those are visible
            assertEquals(2, context.dfsResult().termStatistics()[0].docFreq());
        }
    }

    public void testDfsNoStatsAliasShipsNoStatistics() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.NO_STATS, -1)) {
            runDfsWithScoringRescore(context);
            assertEquals("a no_stats shard must not ship whole-shard statistics", 0, context.dfsResult().terms().length);
            assertTrue(context.dfsResult().fieldStatistics().isEmpty());
        }
    }

    public void testDfsUnfilteredStatsShipsWholeShardStatistics() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.UNFILTERED_STATS, -1)) {
            runDfsWithScoringRescore(context);
            assertEquals("unfiltered_stats keeps shipping statistics", 2, context.dfsResult().terms().length);
            for (int i = 0; i < 2; i++) {
                assertEquals("whole-shard document frequency", 3, context.dfsResult().termStatistics()[i].docFreq());
            }
            assertFalse(context.dfsResult().fieldStatistics().isEmpty());
        }
    }

    public void testRestrictsStatisticsAgreesWhenTheAliasQueryIsNull() throws IOException {
        try (DefaultSearchContext context = context(AliasFilter.ScoringMode.FILTERED_STATS, -1, null)) {
            context.preProcess(false);
            assertFalse(context.useFilteredStatistics());
            assertFalse("an alias query that builds to null restricts nothing", context.restrictsStatistics());
        }
    }

    /** Runs the dfs phase with a scoring main query and a scoring rescore query, so statistics would be collected. */
    private static void runDfsWithScoringRescore(DefaultSearchContext context) throws IOException {
        context.parsedQuery(new ParsedQuery(new TermQuery(new Term("dept", "visible"))));
        context.setTask(mock(SearchShardTask.class));
        QueryRescorer.QueryRescoreContext rescore = new QueryRescorer.QueryRescoreContext(10);
        rescore.setParsedQuery(new ParsedQuery(new TermQuery(new Term("dept", "hidden"))));
        context.addRescore(rescore);
        context.preProcess(false);
        new DfsPhase().execute(context);
    }

    /**
     * A context over the test index, with an alias of the given scoring mode (none when null) and the given
     * visible-document ceiling (unlimited when negative).
     */
    private DefaultSearchContext context(AliasFilter.ScoringMode scoringMode, long maxVisibleDocs) throws IOException {
        return context(scoringMode, maxVisibleDocs, ALIAS);
    }

    /** As {@link #context(AliasFilter.ScoringMode, long)}, with the query the alias builds to. */
    private DefaultSearchContext context(AliasFilter.ScoringMode scoringMode, long maxVisibleDocs, Query aliasQuery) throws IOException {
        ShardId shardId = new ShardId("index", UUID.randomUUID().toString(), 0);
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        when(request.searchType()).thenReturn(SearchType.DEFAULT);
        when(request.shardId()).thenReturn(shardId);
        when(request.indexBoost()).thenReturn(1.0f); // the real default; a zero boost would stop Lucene reading statistics
        if (scoringMode == null) {
            when(request.getAliasFilter()).thenReturn(AliasFilter.EMPTY);
        } else {
            QueryBuilder aliasBuilder = mock(QueryBuilder.class);
            when(aliasBuilder.toQuery(any())).thenReturn(aliasQuery);
            when(request.getAliasFilter()).thenReturn(new AliasFilter(aliasBuilder, scoringMode, "alias"));
        }

        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(VisibleSubsetStatistics.INDEX_FILTERED_STATS_MAX_VISIBLE_DOCS_SETTING.getKey(), maxVisibleDocs)
            .build();
        IndexSettings indexSettings = new IndexSettings(IndexMetadata.builder("index").settings(settings).build(), Settings.EMPTY);

        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.getQueryCachingPolicy()).thenReturn(mock(QueryCachingPolicy.class));
        when(indexShard.getThreadPool()).thenReturn(threadPool);
        when(indexShard.indexSettings()).thenReturn(indexSettings);

        IndexService indexService = mock(IndexService.class);
        IndexCache indexCache = mock(IndexCache.class);
        when(indexCache.query()).thenReturn(mock(QueryCache.class));
        cache = new FilteredStatsCache(
            indexSettings,
            new IndicesFilteredStatsCache(Settings.EMPTY, new NoopCircuitBreaker(CircuitBreaker.FIELDDATA))
        );
        when(indexCache.filteredStatsCache()).thenReturn(cache);
        when(indexService.cache()).thenReturn(indexCache);
        when(indexService.newQueryShardContext(eq(shardId.id()), any(), any(), nullable(String.class), anyBoolean(), anyBoolean()))
            .thenReturn(mock(QueryShardContext.class));
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(false);
        when(mapperService.getIndexSettings()).thenReturn(indexSettings);
        when(indexService.mapperService()).thenReturn(mapperService);
        when(indexService.getIndexSettings()).thenReturn(indexSettings);

        IndexReader reader = writer.getReader();
        Engine.SearcherSupplier searcherSupplier = new Engine.SearcherSupplier(Function.identity()) {
            @Override
            protected void doClose() {}

            @Override
            protected Engine.Searcher acquireSearcherInternal(String source) {
                return new Engine.Searcher(
                    "test",
                    reader,
                    IndexSearcher.getDefaultSimilarity(),
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    reader
                );
            }
        };
        ReaderContext readerContext = new ReaderContext(
            new ShardSearchContextId(UUID.randomUUID().toString(), randomNonNegativeLong()),
            indexService,
            indexShard,
            searcherSupplier,
            randomNonNegativeLong(),
            false
        );
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());
        DefaultSearchContext context = new DefaultSearchContext(
            readerContext,
            request,
            new SearchShardTarget("node", shardId, null, OriginalIndices.NONE),
            null,
            bigArrays,
            null,
            TimeValue.timeValueMinutes(1),
            null,
            false,
            Version.CURRENT,
            false,
            null,
            null,
            Collections.emptyList()
        );
        context.parsedQuery(new ParsedQuery(new MatchAllDocsQuery()));
        return context;
    }

    public void testTheCeilingAdmitsAViewOfExactlyItsSize() throws IOException {
        // The ceiling compares against the filter's cost, which for a term is its document frequency.
        long matching;
        try (DefaultSearchContext probe = context(null, -1)) {
            matching = probe.searcher().getIndexReader().docFreq(new Term("dept", "visible"));
        }
        try (DefaultSearchContext atCeiling = context(AliasFilter.ScoringMode.FILTERED_STATS, matching, RESTRICTION)) {
            atCeiling.preProcess(false);
            assertTrue(atCeiling.useFilteredStatistics());
        }
        try (DefaultSearchContext belowCeiling = context(AliasFilter.ScoringMode.FILTERED_STATS, matching - 1, RESTRICTION)) {
            belowCeiling.preProcess(false);
            assertFalse(belowCeiling.useFilteredStatistics());
        }
    }

}
