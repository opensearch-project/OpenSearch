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
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.CombinedFieldQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SynonymQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.BigArrays;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.cache.filteredstats.FilteredStatsCache;
import org.opensearch.index.cache.filteredstats.IndicesFilteredStatsCache;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.indices.breaker.HierarchyCircuitBreakerService;
import org.opensearch.search.dfs.AggregatedDfs;
import org.opensearch.search.profile.query.QueryProfiler;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
        doc.add(new StringField("id", id, Field.Store.NO));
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
}
