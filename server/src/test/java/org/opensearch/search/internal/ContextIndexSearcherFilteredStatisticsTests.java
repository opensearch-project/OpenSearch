/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.CombinedFieldQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SynonymQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHitCountCollectorManager;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ToParentBlockJoinQuery;
import org.apache.lucene.search.similarities.LMDirichletSimilarity;
import org.apache.lucene.search.similarities.PerFieldSimilarityWrapper;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Accountable;
import org.opensearch.Version;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.lucene.search.function.FunctionScoreQuery;
import org.opensearch.common.lucene.search.function.ScriptScoreQuery;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.cache.bitset.BitsetFilterCache;
import org.opensearch.index.cache.filteredstats.FilteredStatsCache;
import org.opensearch.index.cache.filteredstats.FilteredStatsWarmer;
import org.opensearch.index.cache.filteredstats.IndicesFilteredStatsCache;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.SeqNoFieldMapper;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.indices.IndicesBitsetFilterCache;
import org.opensearch.indices.breaker.HierarchyCircuitBreakerService;
import org.opensearch.script.ScoreScript;
import org.opensearch.script.Script;
import org.opensearch.search.dfs.AggregatedDfs;
import org.opensearch.search.lookup.LeafSearchLookup;
import org.opensearch.search.lookup.SearchLookup;
import org.opensearch.search.profile.query.QueryProfiler;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Statistics computed by {@link ContextIndexSearcher} over a mandatory filter.
 * <p>
 * The oracle is a second index that physically contains only the documents the filter admits: every scoped statistic
 * that BM25 reads must equal what that index reports.
 */
public class ContextIndexSearcherFilteredStatisticsTests extends OpenSearchTestCase {

    private FeatureFlags.TestUtils.FlagWriteLock visibleSubsetFlag;

    @Before
    public void enableVisibleSubsetStatistics() {
        visibleSubsetFlag = new FeatureFlags.TestUtils.FlagWriteLock(FeatureFlags.VISIBLE_SUBSET_STATISTICS);
    }

    @After
    public void restoreVisibleSubsetStatistics() {
        visibleSubsetFlag.close();
    }

    private static final Query VISIBLE = new TermQuery(new Term("dept", "visible"));

    /** Visible documents, each written to both the scoped index and the reference index. */
    private static final List<String> VISIBLE_BODIES = List.of("alpha beta", "alpha", "gamma delta delta");

    /** Documents the filter excludes; "only_hidden" occurs in no visible document. */
    private static final List<String> HIDDEN_BODIES = List.of("alpha only_hidden", "alpha alpha", "beta only_hidden", "epsilon");

    private Directory scopedDir;
    private Directory referenceDir;
    private DirectoryReader scopedReader;
    private DirectoryReader referenceReader;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        scopedDir = newDirectory();
        referenceDir = newDirectory();
        // Several segments, so the per-segment sums are exercised, and a deleted visible document, which the scoped
        // statistics must not count any more than the reference does.
        try (
            IndexWriter scoped = new IndexWriter(
                scopedDir,
                new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE)
            );
            IndexWriter reference = new IndexWriter(
                referenceDir,
                new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE)
            )
        ) {
            for (int i = 0; i < VISIBLE_BODIES.size(); i++) {
                scoped.addDocument(doc("visible", VISIBLE_BODIES.get(i), "v" + i));
                reference.addDocument(doc("visible", VISIBLE_BODIES.get(i), "v" + i));
                scoped.addDocument(doc("hidden", HIDDEN_BODIES.get(i), "h" + i));
                scoped.commit();
                reference.commit();
            }
            scoped.addDocument(doc("hidden", HIDDEN_BODIES.get(HIDDEN_BODIES.size() - 1), "h_last"));
            scoped.addDocument(doc("visible", "alpha removed", "gone"));
            scoped.deleteDocuments(new Term("id", "gone"));
            scoped.commit();
        }
        scopedReader = DirectoryReader.open(scopedDir);
        referenceReader = DirectoryReader.open(referenceDir);
        assertTrue("the scoped index must span several segments", scopedReader.leaves().size() > 1);
    }

    @Override
    public void tearDown() throws Exception {
        scopedReader.close();
        referenceReader.close();
        scopedDir.close();
        referenceDir.close();
        super.tearDown();
    }

    public void testARequestWithoutATaskComputesScopedStatistics() throws IOException {
        SearchContext context = baseContext();
        when(context.getTask()).thenReturn(null);
        // DefaultSearchContext reads its task here, so a request without one, such as _explain, must not get there.
        when(context.isCancelled()).thenThrow(new NullPointerException("no task"));
        ContextIndexSearcher searcher = scopedSearcher(context);
        assertMatchesReference(searcher);
    }

    public void testScopedStatisticsMatchAPhysicallyFilteredIndex() throws IOException {
        assertMatchesReference(scopedSearcher(VISIBLE));
    }

    public void testScopedStatisticsMatchThroughTheCache() throws IOException {
        FilteredStatsCache cache = newCache(newNodeCache());
        // The second searcher reads what the first one stored, so both the fill and the hit are checked.
        assertMatchesReference(scopedSearcher(scopedReader, cache));
        assertMatchesReference(scopedSearcher(scopedReader, cache));
    }

    public void testAReaderThatHidesTheFilterFieldLeavesOtherReadersStatisticsUnchanged() throws IOException {
        IndicesFilteredStatsCache nodeCache = newNodeCache();
        FilteredStatsCache cache = newCache(nodeCache);
        // Field level security can hide the field a filter reads, so the filter admits nothing through that reader.
        ContextIndexSearcher hiding = scopedSearcher(uncachedQueries(hidingField(scopedReader, "dept", true), cacheContext(cache)));
        assertNull("no document is visible through the hiding reader", hiding.visibleSubsetCollectionStatistics("body"));

        assertMatchesReference(scopedSearcher(uncachedQueries(scopedReader, cacheContext(cache))));
        assertEquals("only the unwrapped reader fills the cache", scopedReader.leaves().size(), nodeCache.stats().getEntries());
    }

    public void testAReaderThatHidesTheFilterFieldReadsNoStatisticsOfOtherReaders() throws IOException {
        FilteredStatsCache cache = newCache(newNodeCache());
        assertMatchesReference(scopedSearcher(uncachedQueries(scopedReader, cacheContext(cache))));

        ContextIndexSearcher hiding = scopedSearcher(uncachedQueries(hidingField(scopedReader, "dept", true), cacheContext(cache)));
        assertNull("no document is visible through the hiding reader", hiding.visibleSubsetCollectionStatistics("body"));
        assertNull(hiding.visibleSubsetTermStatistics(new Term("body", "alpha"), 1, 1));
    }

    public void testAReaderThatHidesOnlyTheTermsOfAFieldIsNotServedFromTheCache() throws IOException {
        FilteredStatsCache cache = newCache(newNodeCache());
        assertMatchesReference(scopedSearcher(uncachedQueries(scopedReader, cacheContext(cache))));

        // Field masking keeps the field in the field infos and hides its terms and norms.
        ContextIndexSearcher masking = scopedSearcher(uncachedQueries(hidingField(scopedReader, "body", false), cacheContext(cache)));
        assertNull("no visible document has the field through the masking reader", masking.visibleSubsetCollectionStatistics("body"));
    }

    /** The field existence check of combined_fields reads cached field counts, but not through a masking reader. */
    public void testTheFieldExistenceCheckUsesTheCacheOnlyWhereItIsValid() throws IOException {
        IndicesFilteredStatsCache nodeCache = newNodeCache();
        FilteredStatsCache cache = newCache(nodeCache);
        assertMatchesReference(scopedSearcher(uncachedQueries(scopedReader, cacheContext(cache))));

        long misses = nodeCache.stats().getMissCount();
        assertTrue(scopedSearcher(uncachedQueries(scopedReader, cacheContext(cache))).hasCollectionStatistics("body"));
        assertEquals("the check computes nothing the cache holds", misses, nodeCache.stats().getMissCount());

        ContextIndexSearcher masking = scopedSearcher(uncachedQueries(hidingField(scopedReader, "body", false), cacheContext(cache)));
        assertFalse("no visible document has the field through the masking reader", masking.hasCollectionStatistics("body"));
    }

    /** A search records the fields it scores, so warming a new segment builds their counts before the next search. */
    public void testWarmingANewSegmentBuildsTheFieldCountsASearchUsed() throws IOException {
        IndicesFilteredStatsCache nodeCache = newNodeCache();
        FilteredStatsCache cache = newCache(nodeCache);
        Query query = new TermQuery(new Term("body", "alpha"));
        scopedSearcher(scopedReader, cache).search(query, 10);

        try (DirectoryReader refreshed = addVisibleSegment(scopedDir, scopedReader)) {
            LeafReaderContext added = newLeaf(scopedReader, refreshed);
            IndexSearcher plain = new IndexSearcher(refreshed);
            plain.setQueryCache(null);
            assertEquals(new FilteredStatsCache.WarmResult(1, 0), cache.warm(plain, added));

            assertNotNull("warming built the field counts of the new segment", cache.segment(added, VISIBLE, () -> {
                throw new AssertionError("warming built the visible documents");
            }).cachedField("body"));
            long misses = nodeCache.stats().getMissCount();
            scopedSearcher(refreshed, cache).search(query, 10);
            assertEquals("the next search computes only the term counts of the new segment", misses + 1, nodeCache.stats().getMissCount());
        }
    }

    /** The index warmer builds the field counts a search used for a new segment, so the next search reuses them. */
    public void testTheWarmerBuildsTheFieldCountsASearchUsedForANewSegment() throws Exception {
        IndicesFilteredStatsCache nodeCache = newNodeCache();
        FilteredStatsCache cache = newCache(nodeCache);
        Query query = new TermQuery(new Term("body", "alpha"));
        scopedSearcher(scopedReader, cache).search(query, 10);

        IndexShard shard = mock(IndexShard.class);
        when(shard.indexSettings()).thenReturn(
            IndexSettingsModule.newIndexSettings(
                "idx",
                Settings.builder().put(FilteredStatsWarmer.INDEX_WARM_FILTERED_STATS_SETTING.getKey(), true).build()
            )
        );
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try (
            DirectoryReader refreshed = addVisibleSegment(scopedDir, scopedReader);
            OpenSearchDirectoryReader shardReader = OpenSearchDirectoryReader.wrap(refreshed, new ShardId("idx", "_na_", 0))
        ) {
            FilteredStatsWarmer warmer = new FilteredStatsWarmer(threadPool, cache);
            warmer.warmReader(shard, shardReader).awaitTermination();
            assertEquals(0, warmer.failedFilterWarms());

            long misses = nodeCache.stats().getMissCount();
            scopedSearcher(shardReader, cache).search(query, 10);
            assertEquals("the next search computes only the term counts of the new segment", misses + 1, nodeCache.stats().getMissCount());
        } finally {
            terminate(threadPool);
        }
    }

    /** Commits one more visible document to its own segment and returns a reader that includes it. */
    private static DirectoryReader addVisibleSegment(Directory dir, DirectoryReader current) throws IOException {
        try (
            IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE))
        ) {
            writer.addDocument(doc("visible", "alpha refreshed", "v_new"));
            writer.commit();
        }
        DirectoryReader refreshed = DirectoryReader.openIfChanged(current);
        assertNotNull(refreshed);
        return refreshed;
    }

    /** Returns the one segment of {@code refreshed} that {@code current} does not have. */
    private static LeafReaderContext newLeaf(DirectoryReader current, DirectoryReader refreshed) {
        Set<IndexReader.CacheKey> known = new HashSet<>();
        for (LeafReaderContext leaf : current.leaves()) {
            known.add(leaf.reader().getCoreCacheHelper().getKey());
        }
        List<LeafReaderContext> added = new ArrayList<>();
        for (LeafReaderContext leaf : refreshed.leaves()) {
            if (known.contains(leaf.reader().getCoreCacheHelper().getKey()) == false) {
                added.add(leaf);
            }
        }
        assertEquals(1, added.size());
        return added.get(0);
    }

    public void testTheShardAndCancellationWrappersShareTheCache() throws IOException {
        IndicesFilteredStatsCache nodeCache = newNodeCache();
        FilteredStatsCache cache = newCache(nodeCache);
        DirectoryReader shardReader = OpenSearchDirectoryReader.wrap(scopedReader, new ShardId("idx", "_na_", 0));

        assertMatchesReference(scopedSearcher(shardReader, cache));
        long entries = nodeCache.stats().getEntries();
        assertTrue("the first search fills the cache", entries > 0);
        long misses = nodeCache.stats().getMissCount();

        assertMatchesReference(scopedSearcher(shardReader, cache));
        assertEquals("the second search computes nothing", misses, nodeCache.stats().getMissCount());
        assertEquals(entries, nodeCache.stats().getEntries());
    }

    public void testATermOnlyInExcludedDocumentsGetsTheFloorLocallyAndNothingForDfs() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        Term term = new Term("body", "only_hidden");

        TermStatistics local = searcher.termStatistics(term, 2, 2);
        assertEquals("smallest legal document frequency, never the excluded count", 1, local.docFreq());
        assertEquals(1, local.totalTermFreq());

        assertNull("the dfs phase must contribute nothing for the term", searcher.visibleSubsetTermStatistics(term, 2, 2));
    }

    public void testAFilterThatAdmitsNoDocumentScoresNothingAndDoesNotFail() throws IOException {
        Query nothing = new TermQuery(new Term("dept", "nobody"));
        FilteredStatsCache cache = newCache(newNodeCache());
        // Without the cache, then twice through it, so the fill and the hit are both checked.
        for (FilteredStatsCache c : Arrays.asList(null, cache, cache)) {
            ContextIndexSearcher searcher = searcher(cacheContext(c));
            searcher.visibleSubsetFilter(nothing);
            Query query = new BooleanQuery.Builder().add(new TermQuery(new Term("body", "alpha")), BooleanClause.Occur.MUST)
                .add(nothing, BooleanClause.Occur.FILTER)
                .build();

            TopDocs top = searcher.search(query, 10);
            assertEquals(0, top.totalHits.value());
            assertNull("the dfs phase must contribute nothing for the field", searcher.visibleSubsetCollectionStatistics("body"));
        }
    }

    public void testAFieldOnlyInExcludedDocumentsHasNoStatisticsAndScoresNothing() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
                writer.addDocument(doc("visible", "alpha", "v"));
                Document hidden = doc("hidden", "alpha", "h");
                hidden.add(new TextField("note", "only_hidden other", Field.Store.NO));
                writer.addDocument(hidden);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ContextIndexSearcher searcher = searcher(reader, baseContext());
                searcher.visibleSubsetFilter(VISIBLE);
                assertNull("as on an index without the field", searcher.collectionStatistics("note"));
                List<Query> queries = List.of(
                    new TermQuery(new Term("note", "only_hidden")),
                    new SynonymQuery.Builder("note").addTerm(new Term("note", "only_hidden")).addTerm(new Term("note", "other")).build(),
                    // Boost creates the combined_fields weight without the searcher, so the wrapper decides in rewrite.
                    new BoostQuery(
                        new VisibleSubsetFieldsQuery(
                            new CombinedFieldQuery.Builder("only_hidden").addField("note").build(),
                            Set.of("note")
                        ),
                        2f
                    )
                );
                for (Query text : queries) {
                    Query query = new BooleanQuery.Builder().add(text, BooleanClause.Occur.MUST)
                        .add(VISIBLE, BooleanClause.Occur.FILTER)
                        .build();
                    assertEquals(text.toString(), 0, searcher.search(query, 10).totalHits.value());
                }
            }
        }
    }

    public void testUnscopedContextReadsWholeIndexStatistics() throws IOException {
        SearchContext context = baseContext();
        ContextIndexSearcher searcher = searcher(context);
        IndexSearcher whole = new IndexSearcher(scopedReader);

        Term alpha = new Term("body", "alpha");
        int docFreq = scopedReader.docFreq(alpha);
        long ttf = scopedReader.totalTermFreq(alpha);
        assertEquals(whole.termStatistics(alpha, docFreq, ttf).docFreq(), searcher.termStatistics(alpha, docFreq, ttf).docFreq());
        assertEquals(whole.collectionStatistics("body").docCount(), searcher.collectionStatistics("body").docCount());
        assertEquals(docFreq, searcher.visibleSubsetTermStatistics(alpha, docFreq, ttf).docFreq());
    }

    public void testRejectLateDeclaration() throws IOException {
        ContextIndexSearcher searcher = searcher(baseContext());
        searcher.collectionStatistics("body");
        expectThrows(IllegalStateException.class, () -> searcher.visibleSubsetFilter(VISIBLE));
    }

    public void testOnlyEquivalentDeclarationsCanRepeat() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        searcher.visibleSubsetFilter(new TermQuery(new Term("dept", "visible")));
        expectThrows(IllegalStateException.class, () -> searcher.visibleSubsetFilter(new TermQuery(new Term("dept", "hidden"))));
        assertEquals(referenceReader.maxDoc(), searcher.statisticsMaxDoc());
        searcher.visibleSubsetFilter(VISIBLE);
        assertMatchesReference(searcher);
    }

    public void testCancellationReleasesTemporaryFieldBitSet() throws IOException {
        CircuitBreakerService breakers = breakerService(Settings.EMPTY);
        List<Releasable> releasables = new ArrayList<>();
        ContextIndexSearcher searcher = scopedSearcher(chargedContext(breakers, releasables));
        CircuitBreaker request = breakers.getBreaker(CircuitBreaker.REQUEST);
        searcher.statisticsMaxDoc();
        long retained = request.getUsed();
        searcher.addQueryCancellation(() -> {
            if (request.getUsed() > retained) {
                throw new TaskCancelledException("cancel during field scan");
            }
        });
        expectThrows(TaskCancelledException.class, () -> searcher.collectionStatistics("body"));
        assertEquals(retained, request.getUsed());
        Releasables.close(releasables);
        assertEquals(0L, request.getUsed());
    }

    public void testQueryPhaseOfDfsReadsTheAggregatedStatistics() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        Term alpha = new Term("body", "alpha");
        TermStatistics aggregatedTerm = new TermStatistics(alpha.bytes(), 7, 9);
        CollectionStatistics aggregatedField = new CollectionStatistics("body", 40, 30, 90, 60);
        searcher.setAggregatedDfs(new AggregatedDfs(Map.of(alpha, aggregatedTerm), Map.of("body", aggregatedField), 40));

        // The coordinator already aggregated scoped statistics, so the shard must not recompute them.
        assertSame(aggregatedTerm, searcher.termStatistics(alpha, 1, 1));
        assertSame(aggregatedField, searcher.collectionStatistics("body"));
        // The shard contribution stays scoped even when the coordinator's aggregate is available.
        int docFreq = scopedReader.docFreq(alpha);
        long ttf = scopedReader.totalTermFreq(alpha);
        assertEquals(referenceReader.docFreq(alpha), searcher.visibleSubsetTermStatistics(alpha, docFreq, ttf).docFreq());
    }

    public void testVisibleDocsAreChargedToTheRequestBreakerUntilTheContextCloses() throws IOException {
        final CircuitBreakerService breakers = breakerService(Settings.EMPTY);
        final List<Releasable> releasables = new ArrayList<>();
        final ContextIndexSearcher searcher = scopedSearcher(chargedContext(breakers, releasables));
        final CircuitBreaker request = breakers.getBreaker(CircuitBreaker.REQUEST);

        searcher.collectionStatistics("body");
        long expected = 0;
        for (LeafReaderContext leaf : scopedReader.leaves()) {
            expected += VisibleSubsetStatistics.visibleBitSetBytes(leaf.reader().maxDoc());
        }
        assertEquals("every segment's bitset is charged before it is built", expected, request.getUsed());

        // The bitsets are kept for the request, so later statistics do not charge again.
        searcher.termStatistics(new Term("body", "alpha"), 1, 1);
        assertEquals(expected, request.getUsed());
        assertEquals(scopedReader.leaves().size(), releasables.size());

        Releasables.close(releasables);
        assertEquals(0L, request.getUsed());
    }

    public void testABuildOverTheRequestBreakerFailsTheRequest() {
        final CircuitBreakerService breakers = breakerService(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "1b").build()
        );
        final List<Releasable> releasables = new ArrayList<>();
        final SearchContext context = chargedContext(breakers, releasables);
        expectThrows(CircuitBreakingException.class, () -> scopedSearcher(context).collectionStatistics("body"));
        Releasables.close(releasables);
        assertEquals("a refused build leaves nothing charged", 0L, breakers.getBreaker(CircuitBreaker.REQUEST).getUsed());
    }

    private static CircuitBreakerService breakerService(Settings settings) {
        return new HierarchyCircuitBreakerService(
            Settings.builder().put(settings).put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build(),
            Collections.emptyList(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    /** A scoped context whose request breaker is the given service's, collecting the releasables it is handed. */
    private static SearchContext chargedContext(CircuitBreakerService breakers, List<Releasable> releasables) {
        final SearchContext context = baseContext();
        when(context.bigArrays()).thenReturn(new BigArrays(null, breakers, CircuitBreaker.REQUEST));
        doAnswer(invocation -> releasables.add(invocation.getArgument(0))).when(context).addReleasable(any());
        return context;
    }

    private void assertMatchesReference(ContextIndexSearcher searcher) throws IOException {
        IndexSearcher reference = new IndexSearcher(referenceReader);

        CollectionStatistics expectedField = reference.collectionStatistics("body");
        CollectionStatistics actualField = searcher.collectionStatistics("body");
        assertEquals(expectedField.maxDoc(), actualField.maxDoc());
        assertEquals(expectedField.sumDocFreq(), actualField.sumDocFreq());
        assertEquals("docCount", expectedField.docCount(), actualField.docCount());
        assertEquals("sumTotalTermFreq", expectedField.sumTotalTermFreq(), actualField.sumTotalTermFreq());

        for (String text : List.of("alpha", "beta", "delta", "gamma")) {
            Term term = new Term("body", text);
            TermStatistics expected = reference.termStatistics(term, referenceReader.docFreq(term), referenceReader.totalTermFreq(term));
            // The whole-index frequencies are passed in, as Lucene does; the scoped searcher must ignore them.
            int wholeDocFreq = Math.max(1, scopedReader.docFreq(term));
            long wholeTtf = Math.max(wholeDocFreq, scopedReader.totalTermFreq(term));
            TermStatistics actual = searcher.termStatistics(term, wholeDocFreq, wholeTtf);
            assertEquals(text + " docFreq", expected.docFreq(), actual.docFreq());
            assertEquals(text + " totalTermFreq", expected.totalTermFreq(), actual.totalTermFreq());
            assertEquals(
                text + " dfs docFreq",
                expected.docFreq(),
                searcher.visibleSubsetTermStatistics(term, wholeDocFreq, wholeTtf).docFreq()
            );
        }
    }

    private ContextIndexSearcher searcher(SearchContext context) throws IOException {
        return searcher(scopedReader, context);
    }

    private static ContextIndexSearcher searcher(IndexReader reader, SearchContext context) throws IOException {
        return new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            context
        );
    }

    /**
     * A searcher without the Lucene query cache, which also keys on the segment core and which field level security turns
     * off for the readers it wraps, so only the filtered statistics cache can carry values between readers.
     */
    private static ContextIndexSearcher uncachedQueries(DirectoryReader reader, SearchContext context) throws IOException {
        return new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            null,
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            context
        );
    }

    private static ContextIndexSearcher scopedSearcher(DirectoryReader reader, FilteredStatsCache cache) throws IOException {
        return scopedSearcher(searcher(reader, cacheContext(cache)));
    }

    private static ContextIndexSearcher scopedSearcher(ContextIndexSearcher searcher) {
        searcher.visibleSubsetFilter(VISIBLE);
        return searcher;
    }

    private static SearchContext cacheContext(FilteredStatsCache cache) {
        SearchContext context = baseContext();
        when(context.filteredStatsCache()).thenReturn(cache);
        return context;
    }

    private static IndicesFilteredStatsCache newNodeCache() {
        return new IndicesFilteredStatsCache(Settings.EMPTY, new NoopCircuitBreaker(CircuitBreaker.FIELDDATA));
    }

    private static FilteredStatsCache newCache(IndicesFilteredStatsCache nodeCache) {
        return new FilteredStatsCache(IndexSettingsModule.newIndexSettings("idx", Settings.EMPTY), nodeCache);
    }

    /**
     * Wraps a reader so it shows no terms or norms of one field, and optionally drops the field from the field infos,
     * while it keeps the segment's cache helpers.
     */
    private static DirectoryReader hidingField(DirectoryReader reader, String hidden, boolean dropFieldInfo) throws IOException {
        return new FilterDirectoryReader(reader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leaf) {
                return new FilterLeafReader(leaf) {
                    @Override
                    public Terms terms(String field) throws IOException {
                        return hidden.equals(field) ? null : in.terms(field);
                    }

                    @Override
                    public NumericDocValues getNormValues(String field) throws IOException {
                        return hidden.equals(field) ? null : in.getNormValues(field);
                    }

                    @Override
                    public FieldInfos getFieldInfos() {
                        if (dropFieldInfo == false) {
                            return in.getFieldInfos();
                        }
                        List<FieldInfo> shown = new ArrayList<>();
                        for (FieldInfo info : in.getFieldInfos()) {
                            if (hidden.equals(info.name) == false) {
                                shown.add(info);
                            }
                        }
                        return new FieldInfos(shown.toArray(new FieldInfo[0]));
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return in.getCoreCacheHelper();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return in.getReaderCacheHelper();
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }
        };
    }

    private ContextIndexSearcher scopedSearcher(Query filter) throws IOException {
        ContextIndexSearcher searcher = searcher(baseContext());
        searcher.visibleSubsetFilter(filter);
        return searcher;
    }

    private ContextIndexSearcher scopedSearcher(SearchContext context) throws IOException {
        ContextIndexSearcher searcher = searcher(context);
        searcher.visibleSubsetFilter(VISIBLE);
        return searcher;
    }

    private static SearchContext baseContext() {
        SearchContext context = mock(SearchContext.class);
        IndexShard indexShard = mock(IndexShard.class);
        when(context.indexShard()).thenReturn(indexShard);
        when(indexShard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
        });
        when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        return context;
    }

    private static Document doc(String dept, String body, String id) {
        Document doc = new Document();
        doc.add(new StringField("dept", dept, Field.Store.NO));
        doc.add(new StringField("id", id, Field.Store.YES));
        doc.add(new TextField("body", body, Field.Store.NO));
        return doc;
    }

    public void testAStatisticMissingFromTheDfsIsScopedNotWholeShard() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        // A query phase whose dfs collected nothing, as for a must_not clause the dfs phase cannot extract.
        searcher.setAggregatedDfs(new AggregatedDfs(Map.of(), Map.of(), scopedReader.maxDoc()));
        IndexSearcher reference = new IndexSearcher(referenceReader);
        assertEquals(reference.collectionStatistics("body").docCount(), searcher.collectionStatistics("body").docCount());
        Term term = new Term("body", "alpha");
        TermStatistics expected = reference.termStatistics(term, referenceReader.docFreq(term), referenceReader.totalTermFreq(term));
        assertEquals(
            expected.docFreq(),
            searcher.termStatistics(term, scopedReader.docFreq(term), scopedReader.totalTermFreq(term)).docFreq()
        );
    }

    public void testABuildRefusedOnALaterSegmentReleasesTheEarlierOnes() {
        final long firstSegment = VisibleSubsetStatistics.visibleBitSetBytes(scopedReader.leaves().get(0).reader().maxDoc());
        final CircuitBreakerService breakers = breakerService(
            Settings.builder()
                .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), (firstSegment + 1) + "b")
                .build()
        );
        final List<Releasable> releasables = new ArrayList<>();
        final SearchContext context = chargedContext(breakers, releasables);
        expectThrows(CircuitBreakingException.class, () -> scopedSearcher(context).collectionStatistics("body"));
        assertEquals(
            "the first segment was charged before the refusal",
            firstSegment,
            breakers.getBreaker(CircuitBreaker.REQUEST).getUsed()
        );
        Releasables.close(releasables);
        assertEquals("closing the context releases what was charged", 0L, breakers.getBreaker(CircuitBreaker.REQUEST).getUsed());
    }

    /** Building the visible documents rewrites and weighs the filter outside the profiler, so a profile shows neither. */
    public void testScopingTheStatisticsRecordsNothingOnTheProfiler() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        QueryProfiler profiler = new QueryProfiler();
        searcher.setProfiler(profiler);
        searcher.collectionStatistics("body");
        Term term = new Term("body", "alpha");
        searcher.termStatistics(term, scopedReader.docFreq(term), scopedReader.totalTermFreq(term));
        assertEquals("no rewrite was profiled", 0L, profiler.getRewriteTime());
        assertTrue("no weight was profiled", profiler.getTree().isEmpty());
    }

    /** A searcher that counts the field and term statistics that weights read. */
    private static final class CountingSearcher extends ContextIndexSearcher {
        int fieldStatistics;
        int termStatistics;

        CountingSearcher(IndexReader reader, Similarity similarity, SearchContext context) throws IOException {
            super(
                reader,
                similarity,
                IndexSearcher.getDefaultQueryCache(),
                IndexSearcher.getDefaultQueryCachingPolicy(),
                true,
                null,
                context
            );
        }

        @Override
        public CollectionStatistics collectionStatistics(String field) throws IOException {
            fieldStatistics++;
            return super.collectionStatistics(field);
        }

        @Override
        public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq) throws IOException {
            termStatistics++;
            return super.termStatistics(term, docFreq, totalTermFreq);
        }
    }

    /** A combined_fields query for a term that only documents outside the subset hold. */
    private static Query combinedFieldsOutsideTheSubset() {
        return new VisibleSubsetFieldsQuery(new CombinedFieldQuery.Builder("only_hidden").addField("body").build(), Set.of("body"));
    }

    public void testRewriteAndNonScoringUsesReadNoStatistics() throws IOException {
        CountingSearcher searcher = new CountingSearcher(scopedReader, IndexSearcher.getDefaultSimilarity(), baseContext());
        searcher.visibleSubsetFilter(VISIBLE);
        Query combined = combinedFieldsOutsideTheSubset();
        Query filtered = new BooleanQuery.Builder().add(combined, BooleanClause.Occur.FILTER)
            .add(VISIBLE, BooleanClause.Occur.FILTER)
            .build();

        Query rewritten = searcher.rewrite(filtered);
        assertEquals("rewrite reads no field statistics", 0, searcher.fieldStatistics);
        // Filter context.
        assertEquals(0, searcher.search(rewritten, 10).totalHits.value());
        // A count, as for size 0 or the _count API.
        assertEquals(0, searcher.count(filtered));
        // A collector that does not score, as for a search with only aggregations.
        assertEquals(0, (int) searcher.search(filtered, new TotalHitCountCollectorManager(searcher.getSlices())));
        // A scoring query that holds the combined_fields query in a filter clause.
        Query mixed = new BooleanQuery.Builder().add(new MatchAllDocsQuery(), BooleanClause.Occur.MUST)
            .add(combined, BooleanClause.Occur.FILTER)
            .add(VISIBLE, BooleanClause.Occur.FILTER)
            .build();
        assertEquals(0, searcher.search(mixed, 10).totalHits.value());
        assertEquals("no use that does not score reads field statistics", 0, searcher.fieldStatistics);
        assertEquals(0, searcher.termStatistics);

        // Only a scoring use reads the field statistics, once, to score with.
        Query scoring = new BooleanQuery.Builder().add(combined, BooleanClause.Occur.MUST).add(VISIBLE, BooleanClause.Occur.FILTER).build();
        assertEquals(0, searcher.search(scoring, 10).totalHits.value());
        assertEquals(1, searcher.fieldStatistics);
    }

    public void testCombinedFieldsScoresAreUnchangedByTheDecision() throws IOException {
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        Query plain = new CombinedFieldQuery.Builder("alpha").addField("body").build();
        Query wrapped = new VisibleSubsetFieldsQuery(plain, Set.of("body"));
        IndexSearcher reference = new IndexSearcher(referenceReader);
        TopDocs expected = reference.search(plain, 10);
        TopDocs actual = searcher.search(
            new BooleanQuery.Builder().add(wrapped, BooleanClause.Occur.MUST).add(VISIBLE, BooleanClause.Occur.FILTER).build(),
            10
        );
        assertEquals(expected.totalHits.value(), actual.totalHits.value());
        for (int i = 0; i < expected.scoreDocs.length; i++) {
            assertEquals(expected.scoreDocs[i].score, actual.scoreDocs[i].score, 1e-5f);
        }
    }

    /**
     * Boost, function_score, script_score and nested queries create the weight of the combined_fields query
     * themselves. Each must still match nothing, without an error, when no visible document holds the fields, and score
     * as the unwrapped query when one does.
     */
    public void testWrappersOfCombinedFieldsReachTheDecision() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
                writer.addDocuments(block("visible", "v", "note", "alpha beta"));
                writer.addDocuments(block("visible", "v2", "note", "alpha"));
                writer.addDocuments(block("hidden", "h", "hidden_note", "zebra alpha"));
            }
            try (DirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("test", "_na_", 0))) {
                ContextIndexSearcher searcher = searcher(reader, nestedContext());
                searcher.visibleSubsetFilter(VISIBLE);
                ContextIndexSearcher unscoped = searcher(reader, nestedContext());
                BitSetProducer parents = new QueryBitSetProducer(Queries.newNonNestedFilter());
                for (String field : List.of("note", "hidden_note")) {
                    Query plain = new CombinedFieldQuery.Builder("alpha").addField(field).build();
                    Query wrapped = new VisibleSubsetFieldsQuery(plain, Set.of(field));
                    List<Function<Query, Query>> wrappers = List.of(
                        q -> new BoostQuery(q, 3f),
                        q -> new FunctionScoreQuery(q, null, 2f),
                        q -> new ScriptScoreQuery(q, SCORE_TWICE, scoreTwice(), null, "index", 0, Version.CURRENT),
                        q -> new ToParentBlockJoinQuery(q, parents, org.apache.lucene.search.join.ScoreMode.Max)
                    );
                    for (Function<Query, Query> wrapper : wrappers) {
                        Query query = new BooleanQuery.Builder().add(wrapper.apply(wrapped), BooleanClause.Occur.MUST)
                            .add(VISIBLE, BooleanClause.Occur.FILTER)
                            .build();
                        TopDocs actual = searcher.search(query, 10);
                        if (field.equals("hidden_note")) {
                            assertEquals(wrapper.apply(wrapped).toString(), 0, actual.totalHits.value());
                            continue;
                        }
                        // Every document with the field is visible, so the scores equal those of the unwrapped query.
                        Query reference = new BooleanQuery.Builder().add(wrapper.apply(plain), BooleanClause.Occur.MUST)
                            .add(VISIBLE, BooleanClause.Occur.FILTER)
                            .build();
                        TopDocs expected = unscoped.search(reference, 10);
                        assertEquals(wrapper.apply(wrapped).toString(), expected.totalHits.value(), actual.totalHits.value());
                        for (int i = 0; i < expected.scoreDocs.length; i++) {
                            assertEquals(expected.scoreDocs[i].doc, actual.scoreDocs[i].doc);
                            assertEquals(expected.scoreDocs[i].score, actual.scoreDocs[i].score, 1e-5f);
                        }
                    }
                }
            }
        }
    }

    private static final Script SCORE_TWICE = new Script("twice the score");

    private static ScoreScript.LeafFactory scoreTwice() {
        SearchLookup lookup = mock(SearchLookup.class);
        when(lookup.getLeafSearchLookup(any())).thenReturn(mock(LeafSearchLookup.class));
        return new ScoreScript.LeafFactory() {
            @Override
            public boolean needs_score() {
                return true;
            }

            @Override
            public ScoreScript newInstance(LeafReaderContext ctx) {
                return new ScoreScript(Map.of(), lookup, mock(IndexSearcher.class), ctx) {
                    @Override
                    public double execute(ExplanationHolder explanation) {
                        return 2 * get_score();
                    }
                };
            }
        };
    }

    /** A nested child that holds the field, then its root document in the given department. */
    private static List<Document> block(String dept, String id, String field, String text) {
        Document child = new Document();
        child.add(new TextField(field, text, Field.Store.NO));
        Document root = doc(dept, "root", id);
        root.add(new NumericDocValuesField(SeqNoFieldMapper.PRIMARY_TERM_NAME, 1));
        return List.of(child, root);
    }

    /** A context whose mapping has nested fields, so nested children follow their root document. */
    private static SearchContext nestedContext() {
        SearchContext context = baseContext();
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(true);
        when(context.mapperService()).thenReturn(mapperService);
        when(context.bitsetFilterCache()).thenReturn(bitsetFilterCache());
        return context;
    }

    /** A cache for the root-document bitsets of nested documents. Readers it reads must carry a shard id. */
    static BitsetFilterCache bitsetFilterCache() {
        IndexSettings settings = IndexSettingsModule.newIndexSettings("test", Settings.EMPTY);
        return new BitsetFilterCache(settings, new IndicesBitsetFilterCache(Settings.EMPTY), new BitsetFilterCache.Listener() {
            @Override
            public void onCache(ShardId shardId, Accountable accountable) {}

            @Override
            public void onRemoval(ShardId shardId, Accountable accountable) {}
        });
    }

    public void testOnlyBm25FieldsGetScopedStatistics() throws IOException {
        Similarity lmDirichlet = new LMDirichletSimilarity();
        Similarity perField = new PerFieldSimilarityWrapper() {
            @Override
            public Similarity get(String name) {
                return name.equals("lm") ? lmDirichlet : IndexSearcher.getDefaultSimilarity();
            }
        };
        try (Directory scopedDir = newDirectory(); Directory referenceDir = newDirectory()) {
            try (
                IndexWriter scoped = new IndexWriter(scopedDir, new IndexWriterConfig(new StandardAnalyzer()).setSimilarity(perField));
                IndexWriter reference = new IndexWriter(referenceDir, new IndexWriterConfig(new StandardAnalyzer()).setSimilarity(perField))
            ) {
                String[][] rows = {
                    { "visible", "alpha beta", "red green" },
                    { "visible", "alpha", "red red blue" },
                    { "hidden", "alpha alpha gamma", "red green green blue" },
                    { "hidden", "beta", "green only_hidden" } };
                for (int i = 0; i < rows.length; i++) {
                    Document doc = doc(rows[i][0], rows[i][1], "d" + i);
                    doc.add(new TextField("lm", rows[i][2], Field.Store.NO));
                    scoped.addDocument(doc);
                    if (rows[i][0].equals("visible")) {
                        reference.addDocument(doc);
                    }
                }
            }
            try (
                DirectoryReader scopedReader = DirectoryReader.open(scopedDir);
                DirectoryReader referenceReader = DirectoryReader.open(referenceDir)
            ) {
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    scopedReader,
                    perField,
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    true,
                    null,
                    baseContext()
                );
                searcher.visibleSubsetFilter(VISIBLE);
                IndexSearcher whole = new IndexSearcher(scopedReader);
                whole.setSimilarity(perField);
                IndexSearcher reference = new IndexSearcher(referenceReader);
                reference.setSimilarity(perField);

                assertSameStatistics(whole.collectionStatistics("lm"), searcher.collectionStatistics("lm"));
                assertSameStatistics(whole.collectionStatistics("lm"), searcher.visibleSubsetCollectionStatistics("lm"));
                assertSameStatistics(reference.collectionStatistics("body"), searcher.collectionStatistics("body"));
                for (String text : List.of("red", "green", "only_hidden")) {
                    Term term = new Term("lm", text);
                    int docFreq = scopedReader.docFreq(term);
                    long ttf = scopedReader.totalTermFreq(term);
                    TermStatistics expected = whole.termStatistics(term, docFreq, ttf);
                    assertEquals(text, expected.docFreq(), searcher.termStatistics(term, docFreq, ttf).docFreq());
                    assertEquals(text, expected.totalTermFreq(), searcher.termStatistics(term, docFreq, ttf).totalTermFreq());
                    assertEquals(text, expected.docFreq(), searcher.visibleSubsetTermStatistics(term, docFreq, ttf).docFreq());
                }
                Term alpha = new Term("body", "alpha");
                assertEquals(
                    referenceReader.docFreq(alpha),
                    searcher.termStatistics(alpha, scopedReader.docFreq(alpha), scopedReader.totalTermFreq(alpha)).docFreq()
                );

                // In one query, the BM25 clause scores as on the filtered index and the LMDirichlet clause as on the shard.
                ContextIndexSearcher unscoped = new ContextIndexSearcher(
                    scopedReader,
                    perField,
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    true,
                    null,
                    baseContext()
                );
                Query bm25 = new TermQuery(alpha);
                Query lm = new SynonymQuery.Builder("lm").addTerm(new Term("lm", "red")).addTerm(new Term("lm", "only_hidden")).build();
                Query mixed = new BooleanQuery.Builder().add(bm25, BooleanClause.Occur.SHOULD)
                    .add(lm, BooleanClause.Occur.SHOULD)
                    .add(VISIBLE, BooleanClause.Occur.FILTER)
                    .build();
                Map<String, Float> expected = new HashMap<>();
                addScores(reference, reference.search(bm25, 10), expected);
                addScores(
                    unscoped,
                    unscoped.search(
                        new BooleanQuery.Builder().add(lm, BooleanClause.Occur.MUST).add(VISIBLE, BooleanClause.Occur.FILTER).build(),
                        10
                    ),
                    expected
                );
                Map<String, Float> actual = new HashMap<>();
                addScores(searcher, searcher.search(mixed, 10), actual);
                assertEquals(expected.keySet(), actual.keySet());
                for (Map.Entry<String, Float> entry : expected.entrySet()) {
                    assertEquals(entry.getKey(), entry.getValue(), actual.get(entry.getKey()), 1e-5f);
                }
            }
        }
    }

    private static void assertSameStatistics(CollectionStatistics expected, CollectionStatistics actual) {
        assertEquals(expected.field(), expected.maxDoc(), actual.maxDoc());
        assertEquals(expected.field(), expected.docCount(), actual.docCount());
        assertEquals(expected.field(), expected.sumTotalTermFreq(), actual.sumTotalTermFreq());
        assertEquals(expected.field(), expected.sumDocFreq(), actual.sumDocFreq());
    }

    private static void addScores(IndexSearcher searcher, TopDocs top, Map<String, Float> scores) throws IOException {
        StoredFields stored = searcher.storedFields();
        for (ScoreDoc hit : top.scoreDocs) {
            scores.merge(stored.document(hit.doc).get("id"), hit.score, Float::sum);
        }
    }
}
