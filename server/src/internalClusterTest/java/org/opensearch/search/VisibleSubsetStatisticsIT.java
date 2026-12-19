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

import java.util.List;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertHitCount;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertNoFailures;

public class VisibleSubsetStatisticsIT extends OpenSearchIntegTestCase {

    @Override
    protected Settings featureFlagSettings() {
        return Settings.builder().put(super.featureFlagSettings()).put(FeatureFlags.VISIBLE_SUBSET_STATISTICS, true).build();
    }

    public void testScoresMatchPhysicalSubset() {
        for (String index : List.of("docs", "reference")) {
            assertAcked(
                prepareCreate(index).setMapping("tenant", "type=keyword", "body", "type=text")
                    .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2))
            );
            client().prepareIndex(index).setRouting("a").setSource("tenant", "one", "body", "blue").get();
            client().prepareIndex(index).setRouting("a").setSource("tenant", "one", "body", "red").get();
        }
        // One hidden match shares the visible shard. The other shard has only hidden matches.
        for (String routing : List.of("a", "b")) {
            client().prepareIndex("docs").setRouting(routing).setSource("tenant", "two", "body", "blue").get();
        }
        refresh();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            QueryBuilder text = QueryBuilders.termQuery("body", "blue");
            QueryBuilder tenant = QueryBuilders.termQuery("tenant", "one");
            float reference = score("reference", type, text);
            float ordinary = score("docs", type, QueryBuilders.boolQuery().must(text).filter(tenant));
            float scoped = score("docs", type, QueryBuilders.boolQuery().must(text).filter(new VisibleSubsetQueryBuilder(tenant)));
            assertNotEquals(reference, ordinary, 0.00001f);
            assertEquals(reference, scoped, 0.00001f);
        }
    }

    /** A field that scores with another similarity than BM25 keeps whole-shard statistics; a BM25 field is scoped. */
    public void testOnlyBm25FieldsAreScoped() {
        for (String index : List.of("docs", "reference")) {
            assertAcked(
                prepareCreate(index).setMapping("tenant", "type=keyword", "body", "type=text", "lm", "type=text,similarity=lm")
                    .setSettings(
                        Settings.builder()
                            .put("index.number_of_shards", 1)
                            .put("index.similarity.lm.type", "LMDirichlet")
                            .put("index.similarity.lm.mu", 10)
                    )
            );
            client().prepareIndex(index).setSource("tenant", "one", "body", "blue", "lm", "blue sky").get();
            client().prepareIndex(index).setSource("tenant", "one", "body", "red", "lm", "red sky").get();
        }
        for (int i = 0; i < 3; i++) {
            client().prepareIndex("docs").setSource("tenant", "two", "body", "blue", "lm", "blue blue sea").get();
        }
        refresh();
        QueryBuilder tenant = QueryBuilders.termQuery("tenant", "one");
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            QueryBuilder lm = QueryBuilders.matchQuery("lm", "blue");
            float ordinary = score("docs", type, QueryBuilders.boolQuery().must(lm).filter(tenant));
            float scoped = score("docs", type, QueryBuilders.boolQuery().must(lm).filter(new VisibleSubsetQueryBuilder(tenant)));
            assertNotEquals(score("reference", type, lm), ordinary, 0.00001f);
            assertEquals("whole-shard statistics for the LMDirichlet field", ordinary, scoped, 0.00001f);

            QueryBuilder bm25 = QueryBuilders.matchQuery("body", "blue");
            assertEquals(
                "scoped statistics for the BM25 field",
                score("reference", type, bm25),
                score("docs", type, QueryBuilders.boolQuery().must(bm25).filter(new VisibleSubsetQueryBuilder(tenant))),
                0.00001f
            );
        }
    }

    private float score(String index, SearchType type, QueryBuilder query) {
        SearchResponse response = client().prepareSearch(index).setSearchType(type).setQuery(query).get();
        assertNoFailures(response);
        assertHitCount(response, 1);
        return response.getHits().getAt(0).getScore();
    }
}
