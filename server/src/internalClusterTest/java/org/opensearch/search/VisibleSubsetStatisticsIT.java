/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.opensearch.action.search.SearchType;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;

import java.util.List;
import java.util.Map;

public class VisibleSubsetStatisticsIT extends VisibleSubsetIntegTestCase {

    public void testScoresMatchPhysicalSubset() {
        createIndices(
            Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 2).build(),
            "tenant",
            "type=keyword",
            "body",
            "type=text"
        );
        index(null, "a", Map.of("tenant", VISIBLE, "body", "blue"));
        index(null, "a", Map.of("tenant", VISIBLE, "body", "red"));
        // One hidden match shares the visible shard. The other shard has only hidden matches.
        for (String routing : List.of("a", "b")) {
            index(null, routing, Map.of("tenant", "two", "body", "blue"));
        }
        refresh();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            QueryBuilder text = QueryBuilders.termQuery("body", "blue");
            float reference = score(REFERENCE, type, text);
            float ordinary = score(DOCS, type, QueryBuilders.boolQuery().must(text).filter(QueryBuilders.termQuery("tenant", VISIBLE)));
            assertNotEquals(reference, ordinary, 0.00001f);
            assertEquals(reference, score(DOCS, type, scoped(text)), 0.00001f);
        }
    }

    /** A field that scores with another similarity than BM25 keeps whole-shard statistics; a BM25 field is scoped. */
    public void testOnlyBm25FieldsAreScoped() {
        createIndices(
            Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.similarity.lm.type", "LMDirichlet")
                .put("index.similarity.lm.mu", 10)
                .build(),
            "tenant",
            "type=keyword",
            "body",
            "type=text",
            "lm",
            "type=text,similarity=lm"
        );
        index(null, null, Map.of("tenant", VISIBLE, "body", "blue", "lm", "blue sky"));
        index(null, null, Map.of("tenant", VISIBLE, "body", "red", "lm", "red sky"));
        for (int i = 0; i < 3; i++) {
            index(null, null, Map.of("tenant", "two", "body", "blue", "lm", "blue blue sea"));
        }
        refresh();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            QueryBuilder lm = QueryBuilders.matchQuery("lm", "blue");
            float ordinary = score(DOCS, type, QueryBuilders.boolQuery().must(lm).filter(QueryBuilders.termQuery("tenant", VISIBLE)));
            assertNotEquals(score(REFERENCE, type, lm), ordinary, 0.00001f);
            assertEquals("whole-shard statistics for the LMDirichlet field", ordinary, score(DOCS, type, scoped(lm)), 0.00001f);

            QueryBuilder bm25 = QueryBuilders.matchQuery("body", "blue");
            assertEquals("scoped statistics for the BM25 field", score(REFERENCE, type, bm25), score(DOCS, type, scoped(bm25)), 0.00001f);
        }
    }

    private float score(String index, SearchType type, QueryBuilder query) {
        Map<String, Float> scores = scores(index, type, query);
        assertEquals(scores.toString(), 1, scores.size());
        return scores.values().iterator().next();
    }
}
