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
import org.opensearch.index.query.CombinedFieldsQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.terms.Terms;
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
 * combined_fields merges the statistics of its fields after it reads them from the searcher: the largest docFreq and
 * docCount, and the sum of the boosted field lengths. A subset of some documents must score like a physically filtered
 * index, and a subset of every document must score like no subset.
 */
public class VisibleSubsetCombinedFieldsIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    private static final String VISIBLE = "one";

    private static final List<String> FIELDS = List.of("title", "body", "summary", "notes", "extra");

    /**
     * Rows of id, routing, tenant, then the value of each of {@link #FIELDS}, null for none. The fields have different
     * lengths. On the shard of routing b, no visible document has a summary, and no document at all has notes. Only
     * documents outside the subset hold "zebra", hold "lazy" in a summary, and have the extra field.
     */
    private static final String[][] DOCUMENTS = {
        { "1", "a", VISIBLE, "quick fox", "the lazy dog jumps over a quick brown fox today", "fox", null, null },
        { "2", "a", VISIBLE, "brown dog", "quick quick fox", "quick dog story", "quick note", null },
        { "3", "a", VISIBLE, "fox", "a dog", null, null, null },
        { "4", "b", VISIBLE, "quick", "lazy fox runs far away from the quick dog", null, null, null },
        { "5", "b", VISIBLE, "lazy dog", "brown fox", null, null, null },
        { "h1", "a", "two", "fox fox", "quick", "lazy fox", null, "quick zebra" },
        { "h2", "a", "two", "zebra", "fox zebra", "quick quick quick", null, null },
        { "h3", "b", "two", "quick fox", "zebra", "lazy quick fox zebra", null, null },
        { "h4", "b", "two", "dog", "quick fox lazy", "lazy", null, "zebra quick" } };

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build();
        Map<String, Object> properties = new HashMap<>();
        properties.put("tenant", Map.of("type", "keyword"));
        FIELDS.forEach(field -> properties.put(field, Map.of("type", "text")));
        for (String index : List.of("docs", "reference")) {
            assertAcked(prepareCreate(index).setSettings(settings).setMapping(Map.<String, Object>of("properties", properties)));
        }
        for (String[] row : DOCUMENTS) {
            Map<String, Object> source = new HashMap<>();
            source.put("tenant", row[2]);
            for (int i = 0; i < FIELDS.size(); i++) {
                if (row[3 + i] != null) {
                    source.put(FIELDS.get(i), row[3 + i]);
                }
            }
            for (String index : VISIBLE.equals(row[2]) ? List.of("docs", "reference") : List.of("docs")) {
                client().prepareIndex(index).setId(row[0]).setRouting(row[1]).setSource(source).get();
            }
        }
        refresh();
    }

    public void testBoostedFields() {
        assertScopedScores(combinedFields("quick fox"));
    }

    public void testBoostedFieldsAnd() {
        assertScopedScores(combinedFields("quick fox").operator(Operator.AND));
    }

    public void testTermAbsentFromOneFieldInTheSubset() {
        assertScopedScores(combinedFields("lazy"));
    }

    public void testTermOnlyOutsideTheSubset() {
        assertScopedScores(combinedFields("zebra quick"));
    }

    public void testWithoutBoosts() {
        assertScopedScores(QueryBuilders.combinedFieldsQuery("quick dog", "title", "body", "summary"));
    }

    public void testFieldWithoutDocumentsOnAShard() {
        assertScopedScores(QueryBuilders.combinedFieldsQuery("quick", "title", "notes^2"));
    }

    public void testFieldOnlyOutsideTheSubset() {
        assertScopedScores(QueryBuilders.combinedFieldsQuery("quick", "title", "extra^2"));
    }

    public void testEveryFieldOnlyOutsideTheSubset() {
        // Queries that create the combined_fields weight directly, without the searcher, as a boost or a function score.
        List<QueryBuilder> queries = List.of(
            QueryBuilders.combinedFieldsQuery("zebra", "extra"),
            QueryBuilders.combinedFieldsQuery("zebra", "extra").boost(2f),
            QueryBuilders.functionScoreQuery(QueryBuilders.combinedFieldsQuery("zebra", "extra"))
        );
        for (QueryBuilder text : queries) {
            for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
                assertTrue(type + " filtered index: " + text, scores("reference", type, text).isEmpty());
                assertTrue(
                    type + " subset: " + text,
                    scores("docs", type, scoped(text, QueryBuilders.termQuery("tenant", VISIBLE))).isEmpty()
                );
            }
        }
    }

    /** Uses that do not score match the same documents as on the filtered index: a filter, a count and aggregations. */
    public void testUsesWithoutScores() {
        for (QueryBuilder text : List.of(QueryBuilders.combinedFieldsQuery("zebra", "extra"), combinedFields("quick fox"))) {
            QueryBuilder filter = QueryBuilders.boolQuery().filter(text);
            for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
                assertEquals(
                    type + " filter: " + text,
                    scores("reference", type, filter).keySet(),
                    scores("docs", type, scoped(filter, QueryBuilders.termQuery("tenant", VISIBLE))).keySet()
                );
                long expected = count("reference", type, filter);
                assertEquals(
                    type + " count: " + text,
                    expected,
                    count("docs", type, scoped(filter, QueryBuilders.termQuery("tenant", VISIBLE)))
                );
                assertEquals(
                    type + " count of a scoring query: " + text,
                    count("reference", type, text),
                    count("docs", type, scoped(text, QueryBuilders.termQuery("tenant", VISIBLE)))
                );
            }
        }
    }

    /** Hits of a search with no documents returned and an aggregation, as a dashboard runs it. */
    private long count(String index, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(index)
            .setSearchType(type)
            .setQuery(query)
            .setSize(0)
            .addAggregation(AggregationBuilders.terms("tenants").field("tenant"))
            .get();
        assertNoFailures(response);
        Terms tenants = response.getAggregations().get("tenants");
        long inBuckets = tenants.getBuckets().stream().mapToLong(Terms.Bucket::getDocCount).sum();
        assertEquals(response.getHits().getTotalHits().value(), inBuckets);
        return inBuckets;
    }

    private static CombinedFieldsQueryBuilder combinedFields(String text) {
        return QueryBuilders.combinedFieldsQuery(text, "title^3", "body", "summary^2");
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
