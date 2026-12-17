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
import org.apache.lucene.index.TermStates;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.LMDirichletSimilarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.opensearch.common.lucene.search.function.FunctionScoreQuery;
import org.opensearch.common.lucene.search.function.WeightFactorFunction;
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
import java.util.stream.Stream;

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
        index(titleAndBody(VISIBLE_DOCS), titleAndBody(HIDDEN_DOCS));
    }

    /**
     * Builds the scoped index of the visible and hidden documents and the reference index of only the visible ones.
     * Each document is a list of field and value pairs. Replaces the indices that a test built before.
     */
    private void index(String[][] visible, String[][] hidden) throws IOException {
        closeIndices();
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
            for (int i = 0; i < Math.max(visible.length, hidden.length); i++) {
                if (i < visible.length) {
                    scoped.addDocument(document("visible", "v" + i, visible[i]));
                    reference.addDocument(document("visible", "v" + i, visible[i]));
                }
                if (i < hidden.length) {
                    scoped.addDocument(document("hidden", "h" + i, hidden[i]));
                }
                scoped.commit();
                reference.commit();
            }
        }
        scopedReader = DirectoryReader.open(scopedDir);
        referenceReader = DirectoryReader.open(referenceDir);
    }

    private static String[][] titleAndBody(String[][] docs) {
        return Stream.of(docs).map(doc -> new String[] { "title", doc[0], "body", doc[1] }).toArray(String[][]::new);
    }

    private void closeIndices() throws IOException {
        if (scopedReader != null) {
            scopedReader.close();
            referenceReader.close();
            scopedDir.close();
            referenceDir.close();
        }
    }

    @Override
    public void tearDown() throws Exception {
        closeIndices();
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
        assertDfsCollectsTheBlend(crossFields("quick"));
    }

    public void testDfsCollectsTheFuzzyBlend() throws IOException {
        assertDfsCollectsTheBlend(new FuzzyQuery(new Term("body", "quick"), 1));
    }

    public void testBlendedTotalTermFreqScoresAsOnAFilteredIndex() throws IOException {
        // BM25 does not read the totalTermFreq of a term; LMDirichlet does, so a wrong or unsummed blend changes scores.
        Similarity similarity = new LMDirichletSimilarity();
        IndexSearcher reference = new IndexSearcher(referenceReader);
        reference.setSimilarity(similarity);
        for (Query query : List.of(crossFields("quick", "fox"), new FuzzyQuery(new Term("body", "quick"), 1))) {
            assertScores(scores(reference, query), scores(scopedSearcher(VISIBLE, similarity), scoped(query, VISIBLE)));
        }
    }

    public void testCrossFieldBlendCapsDocFreqAtTheVisibleDocCountOfTheField() throws IOException {
        // Only one visible document has a tag, so the blend caps tag:w at a docFreq of 1. Hidden documents give the
        // tag field a larger docCount on the shard.
        index(
            new String[][] { { "tag", "w a b c d e", "text", "w" }, { "text", "w" }, { "text", "w" }, { "text", "w" } },
            new String[][] { { "tag", "a b c", "text", "d" }, { "tag", "a b c", "text", "d" }, { "tag", "a b c", "text", "d" } }
        );
        assertBlendedDocFreq(blend("w", "tag", "text"), new Term("tag", "w"), 1);
        assertBlendScoresAsOnAFilteredIndex(blend("w", "tag", "text"));
    }

    public void testCrossFieldBlendCapsDocFreqAtTheSmallestVisibleSumTotalTermFreq() throws IOException {
        // The visible tags hold one token in total, so the blend caps text:w at a docFreq of 1 although four visible
        // documents hold it. Hidden documents give the tag field more tokens on the shard.
        index(
            new String[][] { { "tag", "w", "text", "w" }, { "text", "w" }, { "text", "w" }, { "text", "w" } },
            new String[][] { { "tag", "a b c", "text", "d" }, { "tag", "a b c", "text", "d" }, { "tag", "a b c", "text", "d" } }
        );
        assertBlendedDocFreq(blend("w", "tag", "text"), new Term("text", "w"), 1);
        assertBlendScoresAsOnAFilteredIndex(blend("w", "tag", "text"));
    }

    @SuppressWarnings("deprecation")
    public void testCutoffFrequencyGroupsTermsByTheirVisibleDocFreq() throws IOException {
        // Over the 4 visible documents, tag:w (docFreq 1) is below the cutoff of 2 and text:w (docFreq 3) is above it.
        // The shard docFreq of tag:w (5) is above that cutoff, and text:w is below the cutoff of 4 for the 8 shard documents.
        index(
            new String[][] { { "tag", "w", "text", "x" }, { "text", "w" }, { "text", "w" }, { "text", "w" } },
            new String[][] { { "tag", "w", "text", "y" }, { "tag", "w", "text", "y" }, { "tag", "w", "text", "y" }, { "tag", "w" } }
        );
        Query query = BlendedTermQuery.commonTermsBlendedQuery(new Term[] { new Term("tag", "w"), new Term("text", "w") }, null, 0.5f);
        assertBlendScoresAsOnAFilteredIndex(query);
    }

    public void testFuzzyBlendUnderDisMaxScoresAsOnAFilteredIndex() throws IOException {
        Query query = new DisjunctionMaxQuery(
            List.of(new FuzzyQuery(new Term("title", "quick"), 1), new FuzzyQuery(new Term("body", "quick"), 1)),
            0f
        );
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    public void testFuzzyBlendUnderFunctionScoreScoresAsOnAFilteredIndex() throws IOException {
        Query query = new FunctionScoreQuery(new FuzzyQuery(new Term("body", "quick"), 1), new WeightFactorFunction(2f));
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    public void testTwoFuzzyBlendsThatShareATermKeepTheirOwnStatistics() throws IOException {
        // Both blends hold body:quack, but blend it with terms of other frequencies. The boosts keep the rewrite from
        // merging the two body:quack clauses into one, so each is scored with the statistics of its own blend.
        index(
            new String[][] { { "body", "quick" }, { "body", "quick" }, { "body", "quick" }, { "body", "quack" }, { "body", "quacks" } },
            new String[][] { { "body", "quack" }, { "body", "quack" }, { "body", "quick" } }
        );
        Query query = new BooleanQuery.Builder().add(
            new BoostQuery(new FuzzyQuery(new Term("body", "quick"), 1), 2f),
            BooleanClause.Occur.SHOULD
        ).add(new BoostQuery(new FuzzyQuery(new Term("body", "quacks"), 1), 3f), BooleanClause.Occur.SHOULD).build();
        assertBlendScoresAsOnAFilteredIndex(query);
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
                Map<Term, Long> expected = new HashMap<>();
                blendedStatistics(searcher(reader).rewrite(query)).forEach((term, stats) -> expected.put(term, stats.docFreq()));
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

    private static Query blend(String word, String... fields) {
        Term[] terms = Stream.of(fields).map(field -> new Term(field, word)).toArray(Term[]::new);
        return BlendedTermQuery.dismaxBlendedQuery(terms, 0.1f);
    }

    private void assertBlendScoresAsOnAFilteredIndex(Query query) throws IOException {
        assertScores(scores(new IndexSearcher(referenceReader), query), scores(scopedSearcher(VISIBLE), scoped(query, VISIBLE)));
    }

    /** The blend must give the term this docFreq over the visible subset, or the cap does not bind. */
    private void assertBlendedDocFreq(Query query, Term term, long docFreq) throws IOException {
        assertEquals(docFreq, blendedStatistics(scopedSearcher(VISIBLE).rewrite(query)).get(term).docFreq());
    }

    /** The dfs phase must collect the docFreq and totalTermFreq that the blend gives each term on a filtered index. */
    private void assertDfsCollectsTheBlend(Query query) throws IOException {
        Map<Term, TermStatistics> expected = blendedStatistics(new IndexSearcher(referenceReader).rewrite(query));
        ContextIndexSearcher searcher = scopedSearcher(VISIBLE);
        Map<Term, TermStatistics> collected = new HashMap<>();
        for (Term term : terms(searcher.rewrite(query))) {
            collected.put(term, searcher.visibleSubsetTermStatistics(term, scopedReader.docFreq(term), scopedReader.totalTermFreq(term)));
        }
        assertEquals(expected, collected);
        Map<Term, TermStatistics> raw = rawStatistics(expected.keySet());
        assertTrue(
            "the blend must change a docFreq, or this test proves nothing",
            expected.keySet().stream().anyMatch(term -> expected.get(term).docFreq() != raw.get(term).docFreq())
        );
        assertTrue(
            "the blend must change a totalTermFreq, or this test proves nothing",
            expected.keySet().stream().anyMatch(term -> expected.get(term).totalTermFreq() != raw.get(term).totalTermFreq())
        );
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

    /** The docFreq and totalTermFreq each scoring TermQuery of a rewritten query carries. */
    private static Map<Term, TermStatistics> blendedStatistics(Query rewritten) {
        Map<Term, TermStatistics> statistics = new HashMap<>();
        rewritten.visit(new QueryVisitor() {
            @Override
            public void consumeTerms(Query query, Term... terms) {
                if (query instanceof TermQuery termQuery && termQuery.getTermStates() != null) {
                    TermStates states = termQuery.getTermStates();
                    statistics.put(
                        termQuery.getTerm(),
                        new TermStatistics(termQuery.getTerm().bytes(), states.docFreq(), states.totalTermFreq())
                    );
                }
            }

            @Override
            public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                return this;
            }
        });
        return statistics;
    }

    private Map<Term, TermStatistics> rawStatistics(Iterable<Term> terms) throws IOException {
        Map<Term, TermStatistics> statistics = new HashMap<>();
        for (Term term : terms) {
            statistics.put(term, new TermStatistics(term.bytes(), referenceReader.docFreq(term), referenceReader.totalTermFreq(term)));
        }
        return statistics;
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
        return scopedSearcher(filter, IndexSearcher.getDefaultSimilarity());
    }

    private ContextIndexSearcher scopedSearcher(Query filter, Similarity similarity) throws IOException {
        ContextIndexSearcher searcher = searcher(scopedReader, similarity);
        searcher.visibleSubsetFilter(filter);
        return searcher;
    }

    private static ContextIndexSearcher searcher(IndexReader reader) throws IOException {
        return searcher(reader, IndexSearcher.getDefaultSimilarity());
    }

    private static ContextIndexSearcher searcher(IndexReader reader, Similarity similarity) throws IOException {
        SearchContext context = mock(SearchContext.class);
        IndexShard indexShard = mock(IndexShard.class);
        when(context.indexShard()).thenReturn(indexShard);
        when(indexShard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
        });
        when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        return new ContextIndexSearcher(
            reader,
            similarity,
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            context
        );
    }

    private static Document doc(String dept, String id, String[] titleAndBody) {
        return document(dept, id, new String[] { "title", titleAndBody[0], "body", titleAndBody[1] });
    }

    private static Document document(String dept, String id, String[] fieldsAndValues) {
        Document doc = new Document();
        doc.add(new StringField("dept", dept, Field.Store.NO));
        doc.add(new StringField("id", id, Field.Store.YES));
        for (int i = 0; i < fieldsAndValues.length; i += 2) {
            doc.add(new TextField(fieldsAndValues[i], fieldsAndValues[i + 1], Field.Store.NO));
        }
        return doc;
    }
}
