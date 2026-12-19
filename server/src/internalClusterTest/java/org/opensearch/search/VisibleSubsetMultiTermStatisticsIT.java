/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.synonym.SynonymGraphFilter;
import org.apache.lucene.analysis.synonym.SynonymMap;
import org.apache.lucene.util.CharsRef;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.analysis.TokenFilterFactory;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.indices.analysis.AnalysisModule.AnalysisProvider;
import org.opensearch.plugins.AnalysisPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.search.internal.VisibleSubsetQueryBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * Queries that score several terms together (synonyms, and phrases with alternatives at a position) must give the
 * scores of a physically filtered index when some of those terms occur only in documents outside the declared subset.
 */
public class VisibleSubsetMultiTermStatisticsIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    private static final String VISIBLE = "one";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(CarSynonymsPlugin.class);
    }

    /** Provides a "cars" token filter that makes "car" and "auto" synonyms at the same position. */
    public static class CarSynonymsPlugin extends Plugin implements AnalysisPlugin {
        @Override
        public Map<String, AnalysisProvider<TokenFilterFactory>> getTokenFilters() {
            return Map.of("cars", (indexSettings, environment, name, settings) -> new TokenFilterFactory() {
                @Override
                public String name() {
                    return name;
                }

                @Override
                public TokenStream create(TokenStream tokenStream) {
                    return new SynonymGraphFilter(tokenStream, CARS, true);
                }
            });
        }
    }

    private static final SynonymMap CARS = carSynonyms();

    private static SynonymMap carSynonyms() {
        SynonymMap.Builder builder = new SynonymMap.Builder(true);
        builder.add(new CharsRef("car"), new CharsRef("auto"), true);
        builder.add(new CharsRef("auto"), new CharsRef("car"), true);
        try {
            return builder.build();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder()
            .put("index.number_of_shards", 2)
            .put("index.number_of_routing_shards", 2)
            .put("index.analysis.analyzer.cars.tokenizer", "standard")
            .putList("index.analysis.analyzer.cars.filter", "lowercase", "cars")
            .build();
        String mapping = "{\"properties\":{\"tenant\":{\"type\":\"keyword\"},"
            + "\"body\":{\"type\":\"text\",\"analyzer\":\"standard\",\"search_analyzer\":\"cars\"}}}";
        for (String index : List.of("docs", "reference")) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
            // Visible documents use "car", and one uses "auto"; some also hold "blue".
            indexVisible(index, "1", "a", "red car fast");
            indexVisible(index, "2", "a", "red car blue car");
            indexVisible(index, "3", "b", "red car");
            indexVisible(index, "4", "b", "a blue car");
            // "auto" is visible only on the first shard. Under dfs the aggregate has statistics for it, but the
            // second shard holds it only outside the subset, so it must not count for that shard's documents.
            indexVisible(index, "5", "a", "red auto");
        }
        // Hidden documents hold "auto" and "bike" on both shards. "bike" is in no visible document, and "auto" is in a
        // visible document only on the first shard.
        for (String routing : List.of("a", "b")) {
            client().prepareIndex("docs").setRouting(routing).setSource("tenant", "two", "body", "red auto bike").get();
            client().prepareIndex("docs").setRouting(routing).setSource("tenant", "two", "body", "auto red bike").get();
        }
        refresh();
    }

    private void indexVisible(String index, String id, String routing, String body) {
        client().prepareIndex(index).setId(id).setRouting(routing).setSource("tenant", VISIBLE, "body", body).get();
    }

    public void testSynonymQueryWithAnAlternativeOnlyOutsideTheSubset() {
        assertScoresMatchReference(QueryBuilders.matchQuery("body", "car"), 5);
    }

    public void testPhraseWithAnAlternativeOnlyOutsideTheSubset() {
        assertScoresMatchReference(QueryBuilders.matchPhraseQuery("body", "red car"), 4);
    }

    public void testExplainStillDescribesTheIndexSimilarity() {
        SearchResponse response = client().prepareSearch("docs")
            .setQuery(scoped(QueryBuilders.matchPhraseQuery("body", "red car")))
            .setExplain(true)
            .get();
        assertNoFailures(response);
        assertHitCount(response, 4);
        response.getHits().forEach(hit -> {
            assertEquals(hit.getScore(), hit.getExplanation().getValue().floatValue(), 0.00001f);
            assertTrue(hit.getExplanation().toString(), hit.getExplanation().toString().contains("idf"));
        });
    }

    public void testPhraseWithSynonymsAndOtherTermsInsideTheSubset() {
        assertScoresMatchReference(QueryBuilders.matchPhraseQuery("body", "blue car"), 2);
    }

    public void testPhraseWithATermOnlyOutsideTheSubsetMatchesNothing() {
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            SearchResponse response = client().prepareSearch("docs")
                .setSearchType(type)
                .setQuery(scoped(QueryBuilders.matchPhraseQuery("body", "red bike")))
                .get();
            assertNoFailures(response);
            assertHitCount(response, 0);
        }
    }

    private void assertScoresMatchReference(QueryBuilder text, int expectedHits) {
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            Map<String, Float> reference = scores("reference", type, text, expectedHits);
            Map<String, Float> scoped = scores("docs", type, scoped(text), expectedHits);
            assertEquals(type + ": same documents", reference.keySet(), scoped.keySet());
            for (Map.Entry<String, Float> hit : reference.entrySet()) {
                assertEquals(type + ": score of document " + hit.getKey(), hit.getValue(), scoped.get(hit.getKey()), 0.00001f);
            }
        }
    }

    private static QueryBuilder scoped(QueryBuilder text) {
        return QueryBuilders.boolQuery().must(text).filter(new VisibleSubsetQueryBuilder(QueryBuilders.termQuery("tenant", VISIBLE)));
    }

    private Map<String, Float> scores(String index, SearchType type, QueryBuilder query, int expectedHits) {
        SearchResponse response = client().prepareSearch(index).setSearchType(type).setQuery(query).setSize(20).get();
        assertNoFailures(response);
        assertHitCount(response, expectedHits);
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }
}
