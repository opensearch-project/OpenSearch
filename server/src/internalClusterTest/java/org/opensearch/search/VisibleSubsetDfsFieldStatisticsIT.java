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
import org.opensearch.common.util.FeatureFlags;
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
 * Field statistics that the dfs phase collects over a visible subset. Phrase, span and combined_fields queries read the
 * statistics of a field only when the shard holds one of their terms, so a shard that holds the terms only outside the
 * subset must add nothing for the field, as on a physically filtered index. A term query reads the statistics of its
 * field in any case.
 */
public class VisibleSubsetDfsFieldStatisticsIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    private static final String VISIBLE = "one";

    /**
     * Rows of id, routing, tenant, title and body, null for none. On the shard of routing b, only documents outside
     * the subset hold "zebra" and "stripe", and documents in the subset hold "horse" and have both fields.
     */
    private static final String[][] DOCUMENTS = {
        { "1", "a", VISIBLE, "zebra stripe", "the zebra stripe runs" },
        { "2", "a", VISIBLE, "horse", "zebra stripe and a long tail of words here" },
        { "3", "a", VISIBLE, "zebra", "a zebra horse grazing" },
        { "4", "b", VISIBLE, "horse", "a brown horse runs far away from here" },
        { "5", "b", VISIBLE, "dog", "lazy dog" },
        { "h1", "a", "two", null, "zebra horse" },
        { "h2", "b", "two", "zebra stripe", "zebra stripe zebra" },
        { "h3", "b", "two", "zebra", "the zebra stripe is a long one" } };

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build();
        Map<String, Object> properties = Map.of(
            "tenant",
            Map.of("type", "keyword"),
            "title",
            Map.of("type", "text"),
            "body",
            Map.of("type", "text")
        );
        for (String index : List.of("docs", "reference")) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(Map.<String, Object>of("properties", properties)));
        }
        for (String[] row : DOCUMENTS) {
            Map<String, Object> source = new HashMap<>();
            source.put("tenant", row[2]);
            if (row[3] != null) {
                source.put("title", row[3]);
            }
            source.put("body", row[4]);
            for (String index : VISIBLE.equals(row[2]) ? List.of("docs", "reference") : List.of("docs")) {
                client().prepareIndex(index).setId(row[0]).setRouting(row[1]).setSource(source).get();
            }
        }
        refresh();
        assertNotEquals(
            "routings a and b must be on different shards",
            client().prepareSearch("reference").setRouting("a").get().getHits().getTotalHits().value(),
            5L
        );
    }

    public void testCombinedFieldsTermOnlyOutsideTheSubsetOnAShard() {
        assertScopedScores(QueryBuilders.combinedFieldsQuery("zebra", "title^2", "body"));
    }

    public void testPhraseTermsOnlyOutsideTheSubsetOnAShard() {
        assertScopedScores(QueryBuilders.matchPhraseQuery("body", "zebra stripe"));
    }

    public void testSpanNearTermsOnlyOutsideTheSubsetOnAShard() {
        assertScopedScores(
            QueryBuilders.spanNearQuery(QueryBuilders.spanTermQuery("body", "zebra"), 0)
                .addClause(QueryBuilders.spanTermQuery("body", "stripe"))
                .inOrder(true)
        );
    }

    public void testPhraseAndTermOnDifferentFields() {
        // The term query reads the title statistics on every shard; the phrase reads the body statistics only where
        // the subset holds one of its terms. Each order of the clauses.
        QueryBuilder term = QueryBuilders.termQuery("title", "zebra");
        QueryBuilder phrase = QueryBuilders.matchPhraseQuery("body", "zebra stripe");
        assertScopedScores(QueryBuilders.boolQuery().should(term).should(phrase));
        assertScopedScores(QueryBuilders.boolQuery().should(phrase).should(term));
    }

    public void testPhraseWithOneTermInTheSubsetOnEachShard() {
        assertScopedScores(QueryBuilders.matchPhraseQuery("body", "zebra horse"));
    }

    public void testTermQueryReadsTheFieldOnEveryShard() {
        assertScopedScores(QueryBuilders.termQuery("body", "zebra"));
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
                    String.format(
                        Locale.ROOT,
                        "%s: document %s expected %s but was %s (%+.2f%%)",
                        label,
                        hit.getKey(),
                        hit.getValue(),
                        score,
                        100 * (score - hit.getValue()) / hit.getValue()
                    )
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
