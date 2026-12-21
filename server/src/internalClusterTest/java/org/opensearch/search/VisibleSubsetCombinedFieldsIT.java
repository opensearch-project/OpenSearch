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
import org.opensearch.index.query.CombinedFieldsQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.terms.Terms;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

/**
 * combined_fields merges the statistics of its fields after it reads them from the searcher: the largest docFreq and
 * docCount, and the sum of the boosted field lengths. A subset of some documents must score like a physically filtered
 * index, and a subset of every document must score like no subset.
 */
public class VisibleSubsetCombinedFieldsIT extends VisibleSubsetIntegTestCase {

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
        List<String> mapping = new ArrayList<>(List.of("tenant", "type=keyword"));
        FIELDS.forEach(field -> mapping.addAll(List.of(field, "type=text")));
        createIndices(
            Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build(),
            mapping.toArray(new String[0])
        );
        for (String[] row : DOCUMENTS) {
            Map<String, Object> source = new HashMap<>();
            source.put("tenant", row[2]);
            for (int i = 0; i < FIELDS.size(); i++) {
                if (row[3 + i] != null) {
                    source.put(FIELDS.get(i), row[3 + i]);
                }
            }
            index(row[0], row[1], source);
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
                assertTrue(type + " filtered index: " + text, scores(REFERENCE, type, text).isEmpty());
                assertTrue(type + " subset: " + text, scores(DOCS, type, scoped(text)).isEmpty());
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
                    scores(REFERENCE, type, filter).keySet(),
                    scores(DOCS, type, scoped(filter)).keySet()
                );
                assertEquals(type + " count: " + text, count(REFERENCE, type, filter), count(DOCS, type, scoped(filter)));
                assertEquals(type + " count of a scoring query: " + text, count(REFERENCE, type, text), count(DOCS, type, scoped(text)));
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
     * reference index, and a subset of every document with no subset on the same index.
     */
    private void assertScopedScores(QueryBuilder text) {
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            Map<String, Float> reference = scores(REFERENCE, type, text);
            assertFalse(type + ": no hits", reference.isEmpty());
            assertSameScores(type + " tenant subset vs reference", reference, scores(DOCS, type, scoped(text)));
            assertSameScores(
                type + " subset of every document vs no subset",
                scores(DOCS, type, text),
                scores(DOCS, type, scoped(text, QueryBuilders.matchAllQuery()))
            );
        }
    }
}
