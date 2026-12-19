/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.synonym.SynonymGraphFilter;
import org.apache.lucene.analysis.synonym.SynonymMap;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.AfterEffectB;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.BasicModelG;
import org.apache.lucene.search.similarities.ClassicSimilarity;
import org.apache.lucene.search.similarities.DFRSimilarity;
import org.apache.lucene.search.similarities.NormalizationH2;
import org.apache.lucene.search.similarities.PerFieldSimilarityWrapper;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.CharsRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SmallFloat;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.mockito.Mockito.mock;

public class VisibleSubsetStatisticsTests extends OpenSearchTestCase {

    private static final String[] FIELDS = { "body", "stacked", "docs_only" };

    /** Splits on whitespace and stacks a synonym on every "car", so some tokens share a position. */
    private static Analyzer analyzer() throws IOException {
        SynonymMap.Builder synonyms = new SynonymMap.Builder(true);
        synonyms.add(new CharsRef("car"), new CharsRef("automobile"), true);
        final SynonymMap map = synonyms.build();
        // Per field, or the components built for the first field would be reused for "stacked" too.
        return new Analyzer(Analyzer.PER_FIELD_REUSE_STRATEGY) {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                Tokenizer tokenizer = new WhitespaceTokenizer();
                TokenStream stream = "stacked".equals(fieldName) ? new SynonymGraphFilter(tokenizer, map, true) : tokenizer;
                return new TokenStreamComponents(tokenizer, stream);
            }
        };
    }

    private static final FieldType DOCS_ONLY = new FieldType(TextField.TYPE_NOT_STORED);
    static {
        DOCS_ONLY.setIndexOptions(IndexOptions.DOCS);
        DOCS_ONLY.freeze();
    }

    /** Documents long enough that their norms no longer hold the exact length. */
    private List<Document> corpus() {
        List<Document> docs = new ArrayList<>();
        for (int i = 0; i < 600; i++) {
            StringBuilder text = new StringBuilder();
            int length = 30 + random().nextInt(470);
            for (int t = 0; t < length; t++) {
                text.append(random().nextInt(10) == 0 ? "car" : "w" + random().nextInt(200)).append(' ');
            }
            Document doc = new Document();
            doc.add(new StringField("dept", i % 3 == 0 ? "visible" : "hidden", Field.Store.NO));
            doc.add(new TextField("body", text.toString(), Field.Store.NO));
            doc.add(new TextField("stacked", text.toString(), Field.Store.NO));
            doc.add(new Field("docs_only", text.toString(), DOCS_ONLY));
            docs.add(doc);
        }
        return docs;
    }

    private static DirectoryReader index(Directory dir, List<Document> docs) throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(analyzer()))) {
            for (int i = 0; i < docs.size(); i++) {
                writer.addDocument(docs.get(i));
                if (i % 170 == 169) {
                    writer.commit();
                }
            }
        }
        return DirectoryReader.open(dir);
    }

    private static long[] scoped(DirectoryReader reader, Query filter, String field) throws IOException {
        return scoped(reader, filter, field, new BM25Similarity());
    }

    private static long[] scoped(DirectoryReader reader, Query filter, String field, Similarity similarity) throws IOException {
        IndexSearcher searcher = new IndexSearcher(reader);
        searcher.setSimilarity(similarity);
        VisibleSubsetStatistics stats = new VisibleSubsetStatistics(searcher, mock(SearchContext.class), filter, () -> {});
        CollectionStatistics result = stats.collectionStatistics(field);
        return new long[] { result.docCount(), result.sumTotalTermFreq(), result.sumDocFreq() };
    }

    private static long[] lucene(DirectoryReader reader, String field) throws IOException {
        Terms terms = MultiTerms.getTerms(reader, field);
        return new long[] { terms.getDocCount(), terms.getSumTotalTermFreq(), terms.getSumDocFreq() };
    }

    /** A field without term frequencies is counted from the postings, so it matches Lucene exactly. */
    public void testAFieldWithoutFrequenciesIsExact() throws IOException {
        try (Directory dir = newDirectory(); DirectoryReader reader = index(dir, corpus())) {
            assertArrayEquals(lucene(reader, "docs_only"), scoped(reader, new MatchAllDocsQuery(), "docs_only"));
        }
    }

    /** A field that does not score with BM25 is counted exactly from the postings, stacked tokens included. */
    public void testAFieldThatDoesNotScoreWithBm25IsExact() throws IOException {
        List<Document> docs = corpus();
        List<Document> visibleOnly = new ArrayList<>();
        for (Document doc : docs) {
            if ("visible".equals(doc.getField("dept").stringValue())) {
                visibleOnly.add(doc);
            }
        }
        try (
            Directory dir = newDirectory();
            DirectoryReader reader = index(dir, docs);
            Directory refDir = newDirectory();
            DirectoryReader reference = index(refDir, visibleOnly)
        ) {
            Similarity dfr = new DFRSimilarity(new BasicModelG(), new AfterEffectB(), new NormalizationH2());
            for (String field : FIELDS) {
                Query view = new TermQuery(new Term("dept", "visible"));
                assertArrayEquals(field, lucene(reference, field), scoped(reader, view, field, dfr));
                assertArrayEquals(field, lucene(reference, field), scoped(reader, view, field, new ClassicSimilarity()));
            }
        }
    }

    /**
     * A field that scores with BM25 takes its length from norms, each counted at the middle of its bucket: close to
     * Lucene for long documents, and shorter for stacked tokens, which norms do not count. sumDocFreq, which BM25 does
     * not read, is reported as docCount. A field without frequencies stays exact.
     */
    public void testABm25FieldTakesItsLengthFromNorms() throws IOException {
        List<Document> docs = corpus();
        List<Document> visibleOnly = new ArrayList<>();
        for (Document doc : docs) {
            if ("visible".equals(doc.getField("dept").stringValue())) {
                visibleOnly.add(doc);
            }
        }
        try (
            Directory dir = newDirectory();
            DirectoryReader reader = index(dir, docs);
            Directory refDir = newDirectory();
            DirectoryReader reference = index(refDir, visibleOnly)
        ) {
            Query view = new TermQuery(new Term("dept", "visible"));
            long[] body = scoped(reader, view, "body");
            long[] bodyExpected = lucene(reference, "body");
            assertEquals("body docCount", bodyExpected[0], body[0]);
            assertEquals("body length within 1%", bodyExpected[1], body[1], bodyExpected[1] * 0.01);
            assertEquals("body sumDocFreq is docCount", body[0], body[2]);
            long[] stacked = scoped(reader, view, "stacked");
            long[] stackedExpected = lucene(reference, "stacked");
            assertEquals("stacked docCount", stackedExpected[0], stacked[0]);
            assertTrue("stacked tokens read shorter", stacked[1] < stackedExpected[1] && stacked[1] >= stacked[0]);
            assertArrayEquals("no frequencies: exact", lucene(reference, "docs_only"), scoped(reader, view, "docs_only"));
        }
    }

    /** With a similarity per field, as an index mapping configures it, each field gets the method its similarity allows. */
    public void testTheMethodFollowsEachFieldsSimilarity() throws IOException {
        List<Document> docs = corpus();
        List<Document> visibleOnly = new ArrayList<>();
        for (Document doc : docs) {
            if ("visible".equals(doc.getField("dept").stringValue())) {
                visibleOnly.add(doc);
            }
        }
        Similarity perField = new PerFieldSimilarityWrapper() {
            @Override
            public Similarity get(String name) {
                return "stacked".equals(name) ? new ClassicSimilarity() : new BM25Similarity();
            }
        };
        try (
            Directory dir = newDirectory();
            DirectoryReader reader = index(dir, docs);
            Directory refDir = newDirectory();
            DirectoryReader reference = index(refDir, visibleOnly)
        ) {
            Query view = new TermQuery(new Term("dept", "visible"));
            assertArrayEquals("classic field: exact", lucene(reference, "stacked"), scoped(reader, view, "stacked", perField));
            long[] body = scoped(reader, view, "body", perField);
            assertEquals("BM25 field: sumDocFreq is docCount", body[0], body[2]);
        }
    }

    public void testANormCountsAsTheMiddleOfItsBucket() {
        for (int length = 1; length < 24; length++) {
            assertEquals(2L * length, VisibleSubsetStatistics.normLengthTimesTwo(SmallFloat.intToByte4(length)));
        }
        byte norm = SmallFloat.intToByte4(1000);
        long low = SmallFloat.byte4ToInt(norm);
        long high = SmallFloat.byte4ToInt((byte) (Byte.toUnsignedInt(norm) + 1)) - 1;
        assertEquals(low + high, VisibleSubsetStatistics.normLengthTimesTwo(norm));
    }

    /**
     * The term and field counts walk the postings and the visible documents together. On random views of random data
     * with stacked tokens, every count equals the count of an index that holds only the view's documents.
     */
    public void testIntersectedCountsMatchAPhysicallyFilteredIndexOnRandomViews() throws IOException {
        for (int round = 0; round < 5; round++) {
            List<Document> docs = new ArrayList<>();
            List<Document> visibleOnly = new ArrayList<>();
            int share = 1 + random().nextInt(9);
            int count = 50 + random().nextInt(400);
            for (int i = 0; i < count; i++) {
                StringBuilder text = new StringBuilder();
                int length = 1 + random().nextInt(60);
                for (int t = 0; t < length; t++) {
                    text.append(random().nextInt(6) == 0 ? "car" : "w" + random().nextInt(30)).append(' ');
                }
                boolean visible = random().nextInt(10) < share;
                Document doc = new Document();
                doc.add(new StringField("dept", visible ? "visible" : "hidden", Field.Store.NO));
                doc.add(new TextField("body", text.toString(), Field.Store.NO));
                doc.add(new TextField("stacked", text.toString(), Field.Store.NO));
                doc.add(new Field("docs_only", text.toString(), DOCS_ONLY));
                docs.add(doc);
                if (visible) {
                    visibleOnly.add(doc);
                }
            }
            if (visibleOnly.isEmpty()) {
                continue;
            }
            Query view = new TermQuery(new Term("dept", "visible"));
            try (
                Directory dir = newDirectory();
                DirectoryReader reader = index(dir, docs);
                Directory refDir = newDirectory();
                DirectoryReader reference = index(refDir, visibleOnly)
            ) {
                VisibleSubsetStatistics stats = new VisibleSubsetStatistics(
                    new IndexSearcher(reader),
                    mock(SearchContext.class),
                    view,
                    () -> {}
                );
                for (String field : FIELDS) {
                    assertArrayEquals(field, lucene(reference, field), scoped(reader, view, field, new ClassicSimilarity()));
                    for (String word : new String[] { "car", "automobile", "w0", "w7", "w29" }) {
                        Term term = new Term(field, word);
                        TermStatistics actual = stats.termStatistics(term);
                        int expectedDocFreq = reference.docFreq(term);
                        if (expectedDocFreq == 0) {
                            assertNull(field + ":" + word, actual);
                        } else {
                            assertEquals(field + ":" + word + " docFreq", expectedDocFreq, actual.docFreq());
                            assertEquals(field + ":" + word + " totalTermFreq", reference.totalTermFreq(term), actual.totalTermFreq());
                        }
                    }
                }
            }
        }
    }

    /** The statistics of a view read only its documents, so documents outside it can change without moving them. */
    public void testDocumentsOutsideTheViewDoNotChangeItsStatistics() throws IOException {
        List<Document> docs = corpus();
        List<Document> longerOutside = new ArrayList<>();
        for (Document doc : docs) {
            if ("visible".equals(doc.getField("dept").stringValue())) {
                longerOutside.add(doc);
            } else {
                Document longer = new Document();
                longer.add(new StringField("dept", "hidden", Field.Store.NO));
                String text = "car ".repeat(800);
                longer.add(new TextField("body", text, Field.Store.NO));
                longer.add(new TextField("stacked", text, Field.Store.NO));
                longer.add(new Field("docs_only", text, DOCS_ONLY));
                longerOutside.add(longer);
            }
        }
        Query view = new TermQuery(new Term("dept", "visible"));
        try (
            Directory dir = newDirectory();
            DirectoryReader reader = index(dir, docs);
            Directory otherDir = newDirectory();
            DirectoryReader other = index(otherDir, longerOutside)
        ) {
            for (String field : FIELDS) {
                assertArrayEquals(field, scoped(reader, view, field), scoped(other, view, field));
            }
        }
    }

    public void testNestedChildrenFollowTheirRootDocument() {
        FixedBitSet parents = new FixedBitSet(5);
        parents.set(2);
        parents.set(4);
        FixedBitSet visible = new FixedBitSet(5);
        VisibleSubsetStatistics.includeDocument(visible, parents, 3);
        assertEquals(0, visible.cardinality());
        VisibleSubsetStatistics.includeDocument(visible, parents, 2);
        assertTrue(visible.get(0) && visible.get(1) && visible.get(2));
        assertFalse(visible.get(3) || visible.get(4));
        VisibleSubsetStatistics.includeDocument(visible, parents, 4);
        assertEquals(5, visible.cardinality());
    }

    /** A field value with no tokens has a norm of 0, and Lucene does not count it in docCount, so neither must this. */
    public void testAFieldValueWithNoTokensIsNotCounted() throws IOException {
        List<Document> docs = new ArrayList<>();
        for (String text : List.of("real words here", "", "   ")) {
            Document doc = new Document();
            doc.add(new TextField("body", text, Field.Store.NO));
            docs.add(doc);
        }
        try (Directory dir = newDirectory(); DirectoryReader reader = index(dir, docs)) {
            long[] expected = lucene(reader, "body");
            long[] actual = scoped(reader, new MatchAllDocsQuery(), "body");
            assertEquals("docCount", expected[0], actual[0]);
            assertEquals("sumTotalTermFreq", expected[1], actual[1]);
        }
    }

    private static final FieldType NO_NORMS = new FieldType(TextField.TYPE_NOT_STORED);
    static {
        NO_NORMS.setOmitNorms(true);
        NO_NORMS.freeze();
    }

    /**
     * The existence check that combined_fields uses must agree with the field statistics: a field is held by a visible
     * document exactly when its statistics are not null. Fields with norms, without norms, and with values that have no
     * tokens take different paths, and deleted documents must not count.
     */
    public void testFieldExistenceAgreesWithFieldStatistics() throws IOException {
        String[] fields = { "normed", "no_norms", "docs_only", "rare_normed", "rare_no_norms" };
        for (int round = 0; round < 20; round++) {
            try (Directory dir = newDirectory()) {
                int docCount = 1 + random().nextInt(60);
                try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(analyzer()))) {
                    for (int i = 0; i < docCount; i++) {
                        Document doc = new Document();
                        doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
                        doc.add(new StringField("dept", random().nextInt(4) == 0 ? "visible" : "hidden", Field.Store.NO));
                        addRandomValue(doc, "normed", TextField.TYPE_NOT_STORED, 2);
                        addRandomValue(doc, "no_norms", NO_NORMS, 2);
                        addRandomValue(doc, "docs_only", DOCS_ONLY, 2);
                        addRandomValue(doc, "rare_normed", TextField.TYPE_NOT_STORED, 8);
                        addRandomValue(doc, "rare_no_norms", NO_NORMS, 8);
                        writer.addDocument(doc);
                        if (random().nextInt(10) == 0) {
                            writer.commit();
                        }
                    }
                    for (int i = 0; i < docCount; i++) {
                        if (random().nextInt(8) == 0) {
                            writer.deleteDocuments(new Term("id", Integer.toString(i)));
                        }
                    }
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    Query view = new TermQuery(new Term("dept", "visible"));
                    for (String field : fields) {
                        boolean expected = statistics(reader, view).collectionStatistics(field) != null;
                        assertEquals(field, expected, statistics(reader, view).hasVisibleDocumentWithField(field));
                    }
                }
            }
        }
    }

    /** A visible value with no tokens has a norm of 0, so it does not make the field held. */
    public void testAVisibleValueWithNoTokensDoesNotHoldTheField() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig(analyzer()))) {
                for (int i = 0; i < 4; i++) {
                    Document doc = new Document();
                    doc.add(new StringField("dept", i == 0 ? "visible" : "hidden", Field.Store.NO));
                    doc.add(new TextField("normed", i == 0 ? "" : "word", Field.Store.NO));
                    doc.add(new Field("no_norms", i == 0 ? "" : "word", NO_NORMS));
                    writer.addDocument(doc);
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                Query view = new TermQuery(new Term("dept", "visible"));
                for (String field : List.of("normed", "no_norms")) {
                    assertNull(field, statistics(reader, view).collectionStatistics(field));
                    assertFalse(field, statistics(reader, view).hasVisibleDocumentWithField(field));
                }
            }
        }
    }

    private static void addRandomValue(Document doc, String field, FieldType type, int oneIn) {
        if (random().nextInt(oneIn) != 0) {
            return;
        }
        int length = random().nextInt(3);
        StringBuilder text = new StringBuilder();
        for (int t = 0; t < length; t++) {
            text.append("w").append(random().nextInt(5)).append(' ');
        }
        doc.add(new Field(field, text.toString(), type));
    }

    private static VisibleSubsetStatistics statistics(DirectoryReader reader, Query filter) {
        return new VisibleSubsetStatistics(new IndexSearcher(reader), mock(SearchContext.class), filter, () -> {});
    }
}
