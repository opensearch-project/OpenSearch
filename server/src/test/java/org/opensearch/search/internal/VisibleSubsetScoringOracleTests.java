/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CombinedFieldQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SynonymQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.CannedTokenStream;
import org.apache.lucene.tests.analysis.Token;
import org.apache.lucene.util.BytesRef;
import org.opensearch.action.search.SearchPhaseController;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.SeqNoFieldMapper;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.search.dfs.AggregatedDfs;
import org.opensearch.search.dfs.DfsPhase;
import org.opensearch.search.dfs.DfsSearchResult;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Compares scores through a declared visible subset with scores on a physically filtered index that holds only the
 * visible documents, for random documents, random views and random queries. The seed of the test reproduces a failure.
 * <p>
 * Documents have random fields and lengths, tokens stacked at one position in the field without norms (a field with
 * norms takes its length from them, which do not count stacked tokens), deletions, several segments and, in some
 * rounds, nested child documents that follow their root document into the view. Each query is the Lucene query that the
 * named OpenSearch query builds:
 * <ul>
 *   <li>{@code term}: a term query;</li>
 *   <li>{@code match} with operator or and and: a Boolean query of term queries;</li>
 *   <li>{@code match_phrase}: a phrase query, with slop in some queries;</li>
 *   <li>{@code multi_match} of type best_fields: a disjunction max query, with a tie breaker in some queries;</li>
 *   <li>{@code multi_match} of type most_fields: a Boolean query of the per-field queries;</li>
 *   <li>{@code combined_fields}: a combined field query with field weights, in {@link VisibleSubsetFieldsQuery};</li>
 *   <li>{@code bool}: random must, should, filter and must_not combinations of the other queries;</li>
 *   <li>a synonym query, a multi-phrase query, and prefix and wildcard queries rewritten to a constant score.</li>
 * </ul>
 * Two search types are compared:
 * <ul>
 *   <li>query_then_fetch: each shard against a filtered copy of that shard;</li>
 *   <li>dfs_query_then_fetch: {@link DfsPhase} on each shard and the coordinator's aggregation in
 *   {@link SearchPhaseController#aggregateDfs}, then the query phase on each shard, against the same steps on the
 *   filtered copies of the shards.</li>
 * </ul>
 * Excluded, because separate changes handle them:
 * <ul>
 *   <li>{@code multi_match} of type cross_fields and the default fuzzy rewrite, which blend term statistics across
 *   terms before they score;</li>
 *   <li>under dfs_query_then_fetch, phrase, multi-phrase and combined_fields queries: a shard that holds one of their
 *   terms only outside the subset still sends field statistics for the field.</li>
 * </ul>
 * All fields score with BM25, the only similarity whose statistics are scoped.
 */
public class VisibleSubsetScoringOracleTests extends OpenSearchTestCase {

    private static final String[] WORDS = { "ab", "ac", "ad", "ba", "bb", "bc", "ca", "cb", "da" };
    /** Fields with norms, so combined_fields can merge them, and one without norms. */
    private static final String[] NORMED_FIELDS = { "title", "body", "extra" };
    private static final String NO_NORMS_FIELD = "notes";
    private static final String[] FIELDS = { "title", "body", "extra", NO_NORMS_FIELD };
    private static final Query VISIBLE = new TermQuery(new Term("dept", "visible"));

    private static final FieldType NO_NORMS = new FieldType(TextField.TYPE_NOT_STORED);
    static {
        NO_NORMS.setOmitNorms(true);
        NO_NORMS.freeze();
    }

    private FeatureFlags.TestUtils.FlagWriteLock visibleSubsetFlag;

    @Before
    public void enableVisibleSubsetStatistics() {
        visibleSubsetFlag = new FeatureFlags.TestUtils.FlagWriteLock(FeatureFlags.VISIBLE_SUBSET_STATISTICS);
    }

    @After
    public void restoreVisibleSubsetStatistics() {
        visibleSubsetFlag.close();
    }

    public void testScoresMatchAPhysicallyFilteredIndex() throws IOException {
        int rounds = atLeast(6);
        for (int round = 0; round < rounds; round++) {
            runRound();
        }
    }

    /** One field value: tokens, and whether each token is stacked on the position of the previous one. */
    private record Value(String field, List<String> tokens, List<Boolean> stacked) {
    }

    /** A root document, its nested children, its view and whether it is deleted from the scoped index. */
    private record Block(String id, boolean visible, boolean deleted, List<Value> root, List<List<Value>> children) {
    }

    private void runRound() throws IOException {
        int shards = 1 + random().nextInt(3);
        boolean nested = randomBoolean();
        double visibleRate = 0.1 + 0.8 * random().nextDouble();
        // In some rounds, a field occurs only outside the subset.
        String hiddenOnly = randomBoolean() ? randomFrom(FIELDS) : null;
        List<List<Block>> corpus = new ArrayList<>();
        int next = 0;
        for (int shard = 0; shard < shards; shard++) {
            List<Block> blocks = new ArrayList<>();
            int count = 1 + random().nextInt(40);
            for (int i = 0; i < count; i++) {
                boolean visible = random().nextDouble() < visibleRate;
                List<List<Value>> children = new ArrayList<>();
                if (nested) {
                    for (int c = random().nextInt(3); c > 0; c--) {
                        children.add(randomValues(visible ? null : hiddenOnly, visible, hiddenOnly));
                    }
                }
                blocks.add(new Block("d" + next++, visible, random().nextInt(10) == 0, randomValues(null, visible, hiddenOnly), children));
            }
            corpus.add(blocks);
        }

        List<Directory> dirs = new ArrayList<>();
        List<DirectoryReader> readers = new ArrayList<>();
        try {
            List<DirectoryReader> scoped = new ArrayList<>();
            List<DirectoryReader> references = new ArrayList<>();
            for (List<Block> blocks : corpus) {
                scoped.add(open(dirs, readers, blocks, false));
                references.add(open(dirs, readers, blocks, true));
            }
            int queries = 40;
            for (int q = 0; q < queries; q++) {
                boolean dfs = randomBoolean();
                Query query = randomQuery(dfs, 2);
                Query filtered = new BooleanQuery.Builder().add(query, BooleanClause.Occur.MUST)
                    .add(VISIBLE, BooleanClause.Occur.FILTER)
                    .build();
                String description = (dfs ? "dfs " : "query_then_fetch ") + query + " shards=" + shards + " nested=" + nested;
                if (dfs) {
                    assertSameScores(description, dfsScores(references, filtered, false, false), dfsScores(scoped, filtered, nested, true));
                } else {
                    for (int shard = 0; shard < shards; shard++) {
                        assertSameScores(
                            description + " shard=" + shard,
                            expected(references.get(shard), filtered),
                            scores(shardSearcher(scoped.get(shard), nested, true).searcher(), filtered)
                        );
                    }
                }
            }
        } finally {
            for (DirectoryReader reader : readers) {
                reader.close();
            }
            for (Directory dir : dirs) {
                dir.close();
            }
        }
    }

    /**
     * Random values for the fields of a document. {@code onlyField} limits the document to that field. The field that
     * occurs only outside the subset is left out of visible documents.
     */
    private List<Value> randomValues(String onlyField, boolean visible, String hiddenOnly) {
        List<Value> values = new ArrayList<>();
        for (String field : FIELDS) {
            if ((onlyField != null && field.equals(onlyField) == false) || (visible && field.equals(hiddenOnly))) {
                continue;
            }
            if (random().nextInt(3) == 0) {
                continue;
            }
            int length = random().nextInt(9);
            List<String> tokens = new ArrayList<>();
            List<Boolean> stacked = new ArrayList<>();
            for (int t = 0; t < length; t++) {
                tokens.add(zipf());
                // Norms do not count stacked tokens, so a BM25 field with norms reads a shorter length by design.
                stacked.add(t > 0 && field.equals(NO_NORMS_FIELD) && random().nextInt(6) == 0);
            }
            values.add(new Value(field, tokens, stacked));
        }
        return values;
    }

    /** Words with skewed frequencies, so terms are shared across documents and some are rare. */
    private String zipf() {
        return WORDS[Math.min(WORDS.length - 1, (int) Math.floor(-Math.log(1 - random().nextDouble()) * 2.5))];
    }

    private DirectoryReader open(List<Directory> dirs, List<DirectoryReader> readers, List<Block> blocks, boolean reference)
        throws IOException {
        Directory dir = newDirectory();
        dirs.add(dir);
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            for (Block block : blocks) {
                if (reference && (block.visible() == false || block.deleted())) {
                    continue;
                }
                List<Document> docs = new ArrayList<>();
                for (List<Value> child : block.children()) {
                    Document doc = document(child);
                    doc.add(new StringField("block", block.id(), Field.Store.NO));
                    docs.add(doc);
                }
                Document root = document(block.root());
                root.add(new StringField("block", block.id(), Field.Store.NO));
                root.add(new StringField("id", block.id(), Field.Store.YES));
                root.add(new StringField("dept", block.visible() ? "visible" : "hidden", Field.Store.NO));
                root.add(new NumericDocValuesField(SeqNoFieldMapper.PRIMARY_TERM_NAME, 1));
                docs.add(root);
                writer.addDocuments(docs);
                if (random().nextInt(8) == 0) {
                    writer.commit();
                }
            }
            if (reference == false) {
                for (Block block : blocks) {
                    if (block.deleted()) {
                        writer.deleteDocuments(new Term("block", block.id()));
                    }
                }
            }
        }
        DirectoryReader reader = OpenSearchDirectoryReader.wrap(DirectoryReader.open(dir), new ShardId("test", "_na_", 0));
        readers.add(reader);
        return reader;
    }

    private static Document document(List<Value> values) {
        Document doc = new Document();
        for (Value value : values) {
            Token[] tokens = new Token[value.tokens().size()];
            for (int t = 0; t < tokens.length; t++) {
                tokens[t] = new Token(value.tokens().get(t), value.stacked().get(t) ? 0 : 1, t * 3, t * 3 + 2);
            }
            FieldType type = value.field().equals(NO_NORMS_FIELD) ? NO_NORMS : TextField.TYPE_NOT_STORED;
            doc.add(new Field(value.field(), new CannedTokenStream(tokens), type));
        }
        return doc;
    }

    private Query randomQuery(boolean dfs, int depth) {
        // Phrase, multi-phrase and combined_fields are excluded under dfs; see the class Javadoc.
        int kinds = dfs ? 9 : 12;
        int kind = random().nextInt(depth > 0 ? kinds + 1 : kinds);
        if (kind == kinds) {
            return randomBool(dfs, depth);
        }
        switch (kind) {
            case 0:
                return term(randomFrom(FIELDS));
            case 1:
                return match(randomFrom(FIELDS), BooleanClause.Occur.SHOULD);
            case 2:
                return match(randomFrom(FIELDS), BooleanClause.Occur.MUST);
            case 3: {
                List<Query> perField = new ArrayList<>();
                List<String> words = words();
                for (String field : fields()) {
                    perField.add(match(field, words, BooleanClause.Occur.SHOULD));
                }
                return new DisjunctionMaxQuery(perField, randomBoolean() ? 0f : 0.3f);
            }
            case 4: {
                BooleanQuery.Builder mostFields = new BooleanQuery.Builder();
                List<String> words = words();
                for (String field : fields()) {
                    Query perField = match(field, words, BooleanClause.Occur.SHOULD);
                    mostFields.add(randomBoolean() ? perField : new BoostQuery(perField, 2f), BooleanClause.Occur.SHOULD);
                }
                return mostFields.build();
            }
            case 5: {
                String field = randomFrom(FIELDS);
                SynonymQuery.Builder synonym = new SynonymQuery.Builder(field);
                for (String word : words()) {
                    synonym.addTerm(new Term(field, word));
                }
                return synonym.build();
            }
            case 6:
                return new PrefixQuery(new Term(randomFrom(FIELDS), randomFrom(new String[] { "a", "b", "c" })));
            case 7:
                return new WildcardQuery(new Term(randomFrom(FIELDS), randomFrom(new String[] { "?b", "a?", "*c*" })));
            case 8:
                return term(randomFrom(FIELDS));
            case 9: {
                String field = randomFrom(FIELDS);
                if (field.equals(NO_NORMS_FIELD)) {
                    field = "body";
                }
                PhraseQuery.Builder phrase = new PhraseQuery.Builder().setSlop(randomBoolean() ? 0 : 1);
                for (String word : words()) {
                    phrase.add(new Term(field, word));
                }
                return phrase.build();
            }
            case 10: {
                String field = randomFrom(new String[] { "title", "body", "extra" });
                MultiPhraseQuery.Builder phrase = new MultiPhraseQuery.Builder();
                phrase.add(new Term[] { new Term(field, zipf()), new Term(field, zipf()) });
                phrase.add(new Term(field, zipf()));
                return phrase.build();
            }
            case 11: {
                // As CombinedFieldsQueryBuilder builds it: one combined field query per term, in a Boolean query.
                Map<String, Float> fields = new TreeMap<>();
                for (String field : NORMED_FIELDS) {
                    if (fields.isEmpty() || randomBoolean()) {
                        fields.put(field, randomBoolean() ? 1f : 2f);
                    }
                }
                BooleanClause.Occur occur = randomBoolean() ? BooleanClause.Occur.SHOULD : BooleanClause.Occur.MUST;
                BooleanQuery.Builder perTerm = new BooleanQuery.Builder();
                for (String word : words()) {
                    CombinedFieldQuery.Builder combined = new CombinedFieldQuery.Builder(new BytesRef(word));
                    fields.forEach(combined::addField);
                    perTerm.add(combined.build(), occur);
                }
                return new VisibleSubsetFieldsQuery(perTerm.build(), fields.keySet());
            }
            default:
                throw new AssertionError(kind);
        }
    }

    private Query randomBool(boolean dfs, int depth) {
        BooleanQuery.Builder bool = new BooleanQuery.Builder();
        int clauses = 1 + random().nextInt(3);
        boolean scoring = false;
        for (int c = 0; c < clauses; c++) {
            BooleanClause.Occur occur = randomFrom(BooleanClause.Occur.values());
            scoring |= occur == BooleanClause.Occur.MUST || occur == BooleanClause.Occur.SHOULD;
            bool.add(randomQuery(dfs, depth - 1), occur);
        }
        if (scoring == false) {
            bool.add(randomQuery(dfs, depth - 1), BooleanClause.Occur.SHOULD);
        }
        return bool.build();
    }

    private Query term(String field) {
        return new TermQuery(new Term(field, zipf()));
    }

    private Query match(String field, BooleanClause.Occur occur) {
        return match(field, words(), occur);
    }

    private static Query match(String field, List<String> words, BooleanClause.Occur occur) {
        BooleanQuery.Builder match = new BooleanQuery.Builder();
        for (String word : words) {
            match.add(new TermQuery(new Term(field, word)), occur);
        }
        return match.build();
    }

    private List<String> words() {
        List<String> words = new ArrayList<>();
        for (int i = 1 + random().nextInt(3); i > 0; i--) {
            words.add(zipf());
        }
        return words;
    }

    private List<String> fields() {
        List<String> fields = new ArrayList<>();
        for (String field : FIELDS) {
            if (fields.isEmpty() || randomBoolean()) {
                fields.add(field);
            }
        }
        return fields;
    }

    /** Scores on the filtered index, for the query that the filtered index runs. */
    private static Map<String, Float> expected(DirectoryReader reference, Query filtered) throws IOException {
        IndexSearcher searcher = new IndexSearcher(reference);
        return scores(searcher, onFilteredIndex(searcher, filtered));
    }

    /**
     * The query on the filtered index. A combined_fields query over fields that no document there holds fails in Lucene,
     * and on OpenSearch it matches nothing, as {@link VisibleSubsetFieldsQuery} does for the subset.
     */
    private static Query onFilteredIndex(IndexSearcher searcher, Query query) throws IOException {
        if (query instanceof VisibleSubsetFieldsQuery fieldsQuery) {
            for (String field : fieldsQuery.fields()) {
                if (searcher.collectionStatistics(field) != null) {
                    return fieldsQuery.query();
                }
            }
            return new MatchNoDocsQuery();
        }
        if (query instanceof BooleanQuery bool) {
            BooleanQuery.Builder builder = new BooleanQuery.Builder();
            for (BooleanClause clause : bool.clauses()) {
                builder.add(onFilteredIndex(searcher, clause.query()), clause.occur());
            }
            return builder.build();
        }
        if (query instanceof BoostQuery boost) {
            return new BoostQuery(onFilteredIndex(searcher, boost.getQuery()), boost.getBoost());
        }
        return query;
    }

    private static Map<String, Float> scores(IndexSearcher searcher, Query query) throws IOException {
        Map<String, Float> scores = new LinkedHashMap<>();
        int size = Math.max(1, searcher.getIndexReader().maxDoc());
        StoredFields stored = searcher.storedFields();
        for (ScoreDoc hit : searcher.search(query, size).scoreDocs) {
            scores.put(stored.document(hit.doc).get("id"), hit.score);
        }
        return scores;
    }

    /**
     * Scores under dfs_query_then_fetch: the dfs phase on each shard, the coordinator's aggregation, then the query phase
     * on each shard with the aggregate.
     */
    private Map<String, Float> dfsScores(List<DirectoryReader> shards, Query filtered, boolean nested, boolean scoped) throws IOException {
        List<DfsSearchResult> results = new ArrayList<>();
        for (DirectoryReader shard : shards) {
            SearchContext context = shardSearcher(shard, nested, scoped).context();
            DfsSearchResult result = new DfsSearchResult(null, null, null);
            when(context.query()).thenReturn(filtered);
            when(context.rescore()).thenReturn(List.of());
            when(context.dfsResult()).thenReturn(result);
            new DfsPhase().execute(context);
            results.add(result);
        }
        AggregatedDfs aggregated = new SearchPhaseController(null, request -> null).aggregateDfs(results);
        Map<String, Float> scores = new HashMap<>();
        for (DirectoryReader shard : shards) {
            ContextIndexSearcher searcher = shardSearcher(shard, nested, scoped).searcher();
            searcher.setAggregatedDfs(aggregated);
            scores.putAll(scores(searcher, filtered));
        }
        return scores;
    }

    private static void assertSameScores(String description, Map<String, Float> expected, Map<String, Float> actual) {
        assertEquals(description, expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            float tolerance = 1e-5f * Math.max(1f, Math.abs(hit.getValue()));
            assertEquals(description + " id=" + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), tolerance);
        }
    }

    /** A shard searcher and the search context it runs in. */
    private record Shard(ContextIndexSearcher searcher, SearchContext context) {
    }

    /** A shard searcher, with the subset declared when {@code scoped}. */
    private static Shard shardSearcher(DirectoryReader reader, boolean nested, boolean scoped) throws IOException {
        SearchContext context = context(nested);
        ContextIndexSearcher searcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            context
        );
        when(context.searcher()).thenReturn(searcher);
        if (scoped) {
            searcher.visibleSubsetFilter(VISIBLE);
        }
        return new Shard(searcher, context);
    }

    private static SearchContext context(boolean nested) {
        SearchContext context = mock(SearchContext.class);
        IndexShard indexShard = mock(IndexShard.class);
        when(context.indexShard()).thenReturn(indexShard);
        when(indexShard.getSearchOperationListener()).thenReturn(new SearchOperationListener() {
        });
        when(context.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        if (nested) {
            MapperService mapperService = mock(MapperService.class);
            when(mapperService.hasNested()).thenReturn(true);
            when(context.mapperService()).thenReturn(mapperService);
            when(context.bitsetFilterCache()).thenReturn(ContextIndexSearcherFilteredStatisticsTests.bitsetFilterCache());
        }
        return context;
    }
}
