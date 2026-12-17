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
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.store.Directory;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.lucene.queries.BlendedTermQuery;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Queries that blend term statistics across terms must blend the statistics of the visible subset. The oracle is a
 * second index that holds only the visible documents, and a subset of every document must score like no subset.
 */
public class VisibleSubsetBlendedStatisticsTests extends OpenSearchTestCase {

    private static final Query VISIBLE = new TermQuery(new Term("dept", "visible"));

    /** Title and body of each visible document. "quick" and "fox" have different frequencies in the two fields. */
    private static final String[][] VISIBLE_DOCS = {
        { "quick fox", "lazy dog quick" },
        { "brown dog", "quick brown fox" },
        { "quick", "fox fox dog" },
        { "lazy fox", "quack quick quick" } };

    /** Hidden documents change the per-field frequencies, and so change the blend. */
    private static final String[][] HIDDEN_DOCS = {
        { "fox fox quick", "dog quick lazy" },
        { "fox quick", "quick quick quack" },
        { "fox", "quack" },
        { "brown", "fox" } };

    private Directory scopedDir;
    private Directory referenceDir;
    private DirectoryReader scopedReader;
    private DirectoryReader referenceReader;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        scopedDir = newDirectory();
        referenceDir = newDirectory();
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
            for (int i = 0; i < VISIBLE_DOCS.length; i++) {
                scoped.addDocument(doc("visible", "v" + i, VISIBLE_DOCS[i]));
                reference.addDocument(doc("visible", "v" + i, VISIBLE_DOCS[i]));
                scoped.addDocument(doc("hidden", "h" + i, HIDDEN_DOCS[i]));
                scoped.commit();
                reference.commit();
            }
        }
        scopedReader = DirectoryReader.open(scopedDir);
        referenceReader = DirectoryReader.open(referenceDir);
    }

    @Override
    public void tearDown() throws Exception {
        scopedReader.close();
        referenceReader.close();
        scopedDir.close();
        referenceDir.close();
        super.tearDown();
    }

    public void testCrossFieldBlendScoresAsOnAFilteredIndex() throws IOException {
        Query query = crossFields("quick", "fox");
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    public void testCrossFieldBlendOverEveryDocumentScoresAsWithoutASubset() throws IOException {
        Query query = crossFields("quick", "fox");
        Query everything = new MatchAllDocsQuery();
        assertScores(scores(unscopedSearcher(), query), scores(scopedSearcher(everything), scoped(query, everything)));
    }

    public void testFuzzyBlendScoresAsOnAFilteredIndex() throws IOException {
        Query query = new FuzzyQuery(new Term("body", "quick"), 1);
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    public void testFuzzyBlendOverEveryDocumentScoresAsWithoutASubset() throws IOException {
        Query query = new FuzzyQuery(new Term("body", "quick"), 1);
        Query everything = new MatchAllDocsQuery();
        assertScores(scores(unscopedSearcher(), query), scores(scopedSearcher(everything), scoped(query, everything)));
    }

    public void testATermQueryBesideTheBlendKeepsItsOwnStatistics() throws IOException {
        // The blend gives title:quick other statistics than its own; the plain clause on the same term must not get them.
        Query query = new BooleanQuery.Builder().add(crossFields("quick", "fox"), BooleanClause.Occur.SHOULD)
            .add(new TermQuery(new Term("title", "quick")), BooleanClause.Occur.SHOULD)
            .build();
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    public void testDfsCollectsTheBlendedStatistics() throws IOException {
        Query query = crossFields("quick");
        Map<Term, Long> expected = blendedDocFreqs(new IndexSearcher(referenceReader).rewrite(query));
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        Query rewritten = searcher.rewrite(query);
        Map<Term, Long> collected = new HashMap<>();
        for (Term term : terms(rewritten)) {
            TermStatistics stats = searcher.visibleSubsetTermStatistics(term, scopedReader.docFreq(term), scopedReader.totalTermFreq(term));
            collected.put(term, stats.docFreq());
        }
        assertEquals(expected, collected);
        assertNotEquals("the blend must change a statistic, or this test proves nothing", rawDocFreqs(expected.keySet()), expected);
    }

    public void testABlendOverFieldStatisticsFromNormsKeepsTheBlendedDocFreqs() throws IOException {
        // Values of 24 tokens or more make the BM25 field length come from norm buckets, not from the postings.
        String filler = String.join(" ", Collections.nCopies(40, "filler"));
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(new StandardAnalyzer()))) {
                for (int i = 0; i < VISIBLE_DOCS.length; i++) {
                    String[] doc = VISIBLE_DOCS[i];
                    writer.addDocument(doc("visible", "v" + i, new String[] { doc[0] + " " + filler, doc[1] + " " + filler + " x" + i }));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                ContextIndexSearcher scoped = searcher(reader);
                scoped.visibleSubsetFilter(new MatchAllDocsQuery());
                assertNotEquals(
                    "the field length must come from the norms",
                    new IndexSearcher(reader).collectionStatistics("body").sumTotalTermFreq(),
                    scoped.visibleSubsetCollectionStatistics("body").sumTotalTermFreq()
                );
                Query query = crossFields("quick");
                Map<Term, Long> expected = blendedDocFreqs(searcher(reader).rewrite(query));
                Map<Term, Long> collected = new HashMap<>();
                for (Term term : terms(scoped.rewrite(query))) {
                    collected.put(
                        term,
                        scoped.visibleSubsetTermStatistics(term, reader.docFreq(term), reader.totalTermFreq(term)).docFreq()
                    );
                }
                assertEquals(expected, collected);
            }
        }
    }

    public void testWithoutASubsetNoTermGetsGivenStatistics() throws IOException {
        expectThrows(IllegalStateException.class, () -> unscopedSearcher().withVisibleSubsetStatistics(new Term("body", "quick"), 1, 1));
    }

    private static Query crossFields(String... words) {
        List<Query> blends = new ArrayList<>();
        for (String word : words) {
            blends.add(BlendedTermQuery.dismaxBlendedQuery(new Term[] { new Term("title", word), new Term("body", word) }, 0.1f));
        }
        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        blends.forEach(blend -> builder.add(blend, BooleanClause.Occur.SHOULD));
        return builder.build();
    }

    private static Query scoped(Query query, Query filter) {
        return new BooleanQuery.Builder().add(query, BooleanClause.Occur.MUST).add(filter, BooleanClause.Occur.FILTER).build();
    }

    private static Map<String, Float> scores(IndexSearcher searcher, Query query) throws IOException {
        Map<String, Float> scores = new HashMap<>();
        for (ScoreDoc hit : searcher.search(query, 20).scoreDocs) {
            scores.put(searcher.storedFields().document(hit.doc).get("id"), hit.score);
        }
        return scores;
    }

    private static void assertScores(Map<String, Float> expected, Map<String, Float> actual) {
        assertFalse("no hits", expected.isEmpty());
        assertEquals(expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            assertEquals("score of " + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), 0.00001f);
        }
    }

    /** The docFreq each scoring TermQuery of a rewritten query carries. */
    private static Map<Term, Long> blendedDocFreqs(Query rewritten) {
        Map<Term, Long> docFreqs = new HashMap<>();
        rewritten.visit(new QueryVisitor() {
            @Override
            public void consumeTerms(Query query, Term... terms) {
                if (query instanceof TermQuery termQuery && termQuery.getTermStates() != null) {
                    docFreqs.put(termQuery.getTerm(), (long) termQuery.getTermStates().docFreq());
                }
            }

            @Override
            public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                return this;
            }
        });
        return docFreqs;
    }

    private Map<Term, Long> rawDocFreqs(Iterable<Term> terms) throws IOException {
        Map<Term, Long> docFreqs = new HashMap<>();
        for (Term term : terms) {
            docFreqs.put(term, (long) referenceReader.docFreq(term));
        }
        return docFreqs;
    }

    private static List<Term> terms(Query rewritten) {
        List<Term> terms = new ArrayList<>();
        rewritten.visit(new QueryVisitor() {
            @Override
            public void consumeTerms(Query query, Term... queryTerms) {
                terms.addAll(List.of(queryTerms));
            }

            @Override
            public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                return this;
            }
        });
        return terms;
    }

    private ContextIndexSearcher unscopedSearcher() throws IOException {
        return searcher(scopedReader);
    }

    private ContextIndexSearcher scopedSearcher(Query filter) throws IOException {
        ContextIndexSearcher searcher = searcher(scopedReader);
        searcher.visibleSubsetFilter(filter);
        return searcher;
    }

    private static ContextIndexSearcher searcher(IndexReader reader) throws IOException {
        SearchContext context = mock(SearchContext.class);
        IndexShard indexShard = mock(IndexShard.class);
        when(context.indexShard()).thenReturn(indexShard);
        when(indexShard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
        });
        when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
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

    private static Document doc(String dept, String id, String[] titleAndBody) {
        Document doc = new Document();
        doc.add(new StringField("dept", dept, Field.Store.NO));
        doc.add(new StringField("id", id, Field.Store.YES));
        doc.add(new TextField("title", titleAndBody[0], Field.Store.NO));
        doc.add(new TextField("body", titleAndBody[1], Field.Store.NO));
        return doc;
    }
}
