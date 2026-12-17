/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.aliases;

import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.Fuzziness;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * Queries that blend term statistics, cross_fields and the default fuzzy rewrite, must score through a
 * {@code filtered_stats} alias as on an index that holds only the documents the alias admits. An alias that admits
 * every document must score as the index does.
 */
public class FilterAwareAliasBlendedStatisticsIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "blended";
    private static final String REF = "blended_ref";
    private static final String ALIAS = "blended_view";
    private static final String EVERYTHING = "blended_everything";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build();
        for (String index : List.of(INDEX, REF)) {
            assertAcked(
                prepareCreate(index).setSettings(settings).setMapping("dept", "type=keyword", "title", "type=text", "body", "type=text")
            );
            indexVisible(index, "1", "a", "quick fox", "lazy dog quick");
            indexVisible(index, "2", "a", "brown dog", "quick brown fox jumps");
            indexVisible(index, "3", "b", "quick", "fox fox dog");
            indexVisible(index, "4", "b", "lazy fox", "brown quick quick");
            indexVisible(index, "5", "a", "dog", "brown fox");
            indexVisible(index, "6", "b", "quack", "quack fax");
        }
        for (String routing : List.of("a", "b")) {
            indexHidden(routing, "fox fox quick", "dog quick lazy");
            indexHidden(routing, "brown", "fox");
            indexHidden(routing, "fox quick", "quick quick quick");
            indexHidden(routing, "quickly", "quack quick");
        }
        refresh(INDEX, REF);
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases()
                .addAliasAction(
                    AliasActions.add()
                        .index(INDEX)
                        .alias(ALIAS)
                        .filter(QueryBuilders.termQuery("dept", "visible"))
                        .scoringMode("filtered_stats")
                )
                .addAliasAction(
                    AliasActions.add().index(INDEX).alias(EVERYTHING).filter(QueryBuilders.matchAllQuery()).scoringMode("filtered_stats")
                )
        );
    }

    private void indexVisible(String index, String id, String routing, String title, String body) {
        client().prepareIndex(index).setId(id).setRouting(routing).setSource("dept", "visible", "title", title, "body", body).get();
    }

    private void indexHidden(String routing, String title, String body) {
        client().prepareIndex(INDEX).setRouting(routing).setSource("dept", "restricted", "title", title, "body", body).get();
    }

    public void testCrossFields() {
        assertBlendedScores(QueryBuilders.multiMatchQuery("quick fox", "title", "body").type(MultiMatchQueryBuilder.Type.CROSS_FIELDS));
    }

    public void testFuzzy() {
        assertBlendedScores(QueryBuilders.matchQuery("body", "quick").fuzziness(Fuzziness.ONE));
    }

    private void assertBlendedScores(QueryBuilder query) {
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            assertSameScores(type + " alias vs reference", scores(REF, type, query), scores(ALIAS, type, query));
            assertSameScores(type + " alias of every document vs index", scores(INDEX, type, query), scores(EVERYTHING, type, query));
        }
    }

    private static void assertSameScores(String label, Map<String, Float> expected, Map<String, Float> actual) {
        assertFalse(label + ": no hits", expected.isEmpty());
        assertEquals(label, expected.keySet(), actual.keySet());
        for (Map.Entry<String, Float> hit : expected.entrySet()) {
            assertEquals(label + ": score of " + hit.getKey(), hit.getValue(), actual.get(hit.getKey()), 0.00001f);
        }
    }

    private Map<String, Float> scores(String target, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(target).setSearchType(type).setQuery(query).setSize(50).get();
        assertNoFailures(response);
        Map<String, Float> scores = new HashMap<>();
        response.getHits().forEach(hit -> scores.put(hit.getId(), hit.getScore()));
        return scores;
    }
}
