/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.Fuzziness;
import org.opensearch.common.util.FeatureFlags;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.internal.VisibleSubsetQueryBuilder;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * Queries that adjust term statistics before they score, as cross_fields blends document frequencies across fields,
 * must make the same adjustment over the declared subset. A subset of some documents must score like a physically
 * filtered index, and a subset of every document must score like no subset.
 */
public class VisibleSubsetBlendedTermStatisticsIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    private static final String VISIBLE = "one";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build();
        String mapping = "{\"properties\":{\"tenant\":{\"type\":\"keyword\"},"
            + "\"title\":{\"type\":\"text\"},\"body\":{\"type\":\"text\"}}}";
        for (String index : List.of("docs", "reference")) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
            // "quick" and "fox" have different document frequencies in the two fields, so cross_fields blends them.
            indexVisible(index, "1", "a", "quick fox", "lazy dog quick");
            indexVisible(index, "2", "a", "brown dog", "quick brown fox jumps");
            indexVisible(index, "3", "b", "quick", "fox fox dog");
            indexVisible(index, "4", "b", "lazy fox", "brown quick quick");
            indexVisible(index, "5", "a", "dog", "brown fox");
            indexVisible(index, "6", "b", "quack", "quack fax");
        }
        // Hidden documents change the per-field frequencies on both shards, and so change the blend.
        for (String routing : List.of("a", "b")) {
            indexHidden(routing, "fox fox quick", "dog quick lazy");
            indexHidden(routing, "brown", "fox");
            indexHidden(routing, "fox quick", "quick quick quick");
            indexHidden(routing, "quickly", "quack quick");
        }
        refresh();
    }

    private void indexVisible(String index, String id, String routing, String title, String body) {
        client().prepareIndex(index).setId(id).setRouting(routing).setSource("tenant", VISIBLE, "title", title, "body", body).get();
    }

    private void indexHidden(String routing, String title, String body) {
        client().prepareIndex("docs").setRouting(routing).setSource("tenant", "two", "title", title, "body", body).get();
    }

    public void testCrossFieldsOr() {
        assertScopedScores(multiMatch("quick fox", MultiMatchQueryBuilder.Type.CROSS_FIELDS).operator(Operator.OR));
    }

    public void testCrossFieldsAnd() {
        assertScopedScores(multiMatch("quick fox", MultiMatchQueryBuilder.Type.CROSS_FIELDS).operator(Operator.AND));
    }

    public void testCrossFieldsWithFieldBoost() {
        assertScopedScores(
            QueryBuilders.multiMatchQuery("quick fox")
                .field("title", 3f)
                .field("body")
                .type(MultiMatchQueryBuilder.Type.CROSS_FIELDS)
                .tieBreaker(0.3f)
        );
    }

    public void testBestFields() {
        assertScopedScores(multiMatch("quick fox", MultiMatchQueryBuilder.Type.BEST_FIELDS));
    }

    public void testMostFields() {
        assertScopedScores(multiMatch("brown dog", MultiMatchQueryBuilder.Type.MOST_FIELDS));
    }

    public void testPhrase() {
        assertScopedScores(multiMatch("quick fox", MultiMatchQueryBuilder.Type.PHRASE));
    }

    public void testCombinedFields() {
        assertScopedScores(QueryBuilders.combinedFieldsQuery("quick fox", "title", "body"));
    }

    public void testFuzzyMatch() {
        // The default fuzzy rewrite gives "quick" and "quack" the larger of their two document frequencies.
        assertScopedScores(QueryBuilders.matchQuery("body", "quick").fuzziness(Fuzziness.ONE));
    }

    public void testCrossFieldsTermOnlyInHiddenDocumentsOfAShard() {
        indexTermsOnlyInHiddenDocumentsOfShardA();
        assertScopedScores(multiMatch("wolf", MultiMatchQueryBuilder.Type.CROSS_FIELDS));
    }

    public void testFuzzyTermOnlyInHiddenDocumentsOfAShard() {
        indexTermsOnlyInHiddenDocumentsOfShardA();
        assertScopedScores(QueryBuilders.matchQuery("body", "lynx").fuzziness(Fuzziness.ONE));
    }

    /**
     * Documents current behaviour, which differs from a physically filtered index. The fuzzy and top terms rewrites
     * choose their max_expansions candidates from the whole term dictionary of the shard, so a term that only documents
     * outside the subset hold can take an expansion slot. Here "quik" takes the only slot, and no document in the
     * subset matches it. On the filtered index, "quik" does not exist and "quick" takes the slot. When the rewrite
     * reads a term dictionary scoped to the subset, the scoped search must return the same documents as the reference.
     */
    public void testFuzzyExpansionSlotCanGoToATermOutsideTheSubset() {
        Settings settings = Settings.builder().put("index.number_of_shards", 1).build();
        String mapping = "{\"properties\":{\"tenant\":{\"type\":\"keyword\"},\"body\":{\"type\":\"text\"}}}";
        for (String index : List.of("expansion-docs", "expansion-reference")) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
            for (int i = 0; i < 3; i++) {
                client().prepareIndex(index).setSource("tenant", VISIBLE, "body", "quick fox").get();
            }
        }
        client().prepareIndex("expansion-docs").setSource("tenant", "two", "body", "quik").get();
        refresh("expansion-docs", "expansion-reference");

        QueryBuilder fuzzy = QueryBuilders.matchQuery("body", "quik").fuzziness(Fuzziness.ONE).maxExpansions(1);
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            assertEquals(type + " filtered index", 3, scores("expansion-reference", type, fuzzy).size());
            assertEquals(
                type + " subset: the term outside the subset takes the expansion slot",
                0,
                scores("expansion-docs", type, scoped(fuzzy, QueryBuilders.termQuery("tenant", VISIBLE))).size()
            );
        }
    }

    /**
     * On the shard of routing a, title:wolf and body:lunx occur only in hidden documents, in more documents than any
     * visible document holds a term of the same blend. On the shard of routing b, visible documents hold both terms.
     */
    private void indexTermsOnlyInHiddenDocumentsOfShardA() {
        for (String index : List.of("docs", "reference")) {
            indexVisible(index, "7", "a", "dog", "wolf lynx");
            indexVisible(index, "8", "b", "wolf", "wolf lunx");
            indexVisible(index, "9", "b", "fox", "lynx lynx");
        }
        for (int i = 0; i < 3; i++) {
            indexHidden("a", "wolf", "lunx");
        }
        refresh();
    }

    private static MultiMatchQueryBuilder multiMatch(String text, MultiMatchQueryBuilder.Type type) {
        return QueryBuilders.multiMatchQuery(text, "title", "body").type(type);
    }

    /**
     * Compares, under query_then_fetch and dfs_query_then_fetch, a subset of tenant one with the physically filtered
     * reference index, and a subset of every document with no subset on the same index. Collects every difference.
     */
    private void assertScopedScores(QueryBuilder text) {
        List<String> differences = new ArrayList<>();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            compare(
                type + " tenant subset vs reference",
                scores("reference", type, text),
                scores("docs", type, scoped(text, QueryBuilders.termQuery("tenant", VISIBLE))),
                differences
            );
            compare(
                type + " subset of every document vs no subset",
                scores("docs", type, text),
                scores("docs", type, scoped(text, QueryBuilders.matchAllQuery())),
                differences
            );
        }
        assertTrue(String.join("\n", differences), differences.isEmpty());
    }

    private static void compare(String label, Map<String, Float> expected, Map<String, Float> actual, List<String> differences) {
        assertFalse(label + ": no hits", expected.isEmpty());
        if (expected.keySet().equals(actual.keySet()) == false) {
            differences.add(label + ": documents " + expected.keySet() + " vs " + actual.keySet());
            return;
        }
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            float score = actual.get(hit.getKey());
            if (Math.abs(hit.getValue() - score) > 0.00001f) {
                differences.add(
                    label
                        + ": document "
                        + hit.getKey()
                        + " expected "
                        + hit.getValue()
                        + " but was "
                        + score
                        + " ("
                        + String.format(Locale.ROOT, "%+.2f%%", 100 * (score - hit.getValue()) / hit.getValue())
                        + ")"
                );
            }
        }
    }

    private static QueryBuilder scoped(QueryBuilder text, QueryBuilder subset) {
        return QueryBuilders.boolQuery().must(text).filter(new VisibleSubsetQueryBuilder(subset));
    }

    private Map<String, Float> scores(String index, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(index).setSearchType(type).setQuery(query).setSize(50).get();
        assertNoFailures(response);
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }
}
