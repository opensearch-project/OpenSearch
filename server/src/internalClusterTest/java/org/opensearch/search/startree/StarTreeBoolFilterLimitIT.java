/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.opensearch.action.admin.indices.forcemerge.ForceMergeRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.test.OpenSearchIntegTestCase;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * A bool query whose OR'd clauses would hold more star-tree filters than the limit for one dimension
 * is answered the regular way, with the same result.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE)
public class StarTreeBoolFilterLimitIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "requests";

    public void testQueriesOverTheFilterLimitMatchTheirResult() throws Exception {
        createIndex(
            INDEX,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put("index.composite_index", true)
                .put("index.append_only.enabled", true)
                .put("index.search.star_tree_index.enabled", true)
                .put("index.codec", "default")
                .build(),
            XContentFactory.jsonBuilder()
                .startObject()
                .startObject("composite")
                .startObject("by_status")
                .field("type", "star_tree")
                .startObject("config")
                .startArray("ordered_dimensions")
                .startObject()
                .field("name", "status")
                .endObject()
                .startObject()
                .field("name", "port")
                .endObject()
                .endArray()
                .startArray("metrics")
                .startObject()
                .field("name", "bytes")
                .field("stats", new String[] { "sum" })
                .endObject()
                .endArray()
                .endObject()
                .endObject()
                .endObject()
                .startObject("properties")
                .startObject("status")
                .field("type", "integer")
                .endObject()
                .startObject("port")
                .field("type", "integer")
                .endObject()
                .startObject("bytes")
                .field("type", "double")
                .endObject()
                .endObject()
                .endObject()
                .toString()
        );
        ensureGreen(INDEX);
        // status 0..99, bytes = status
        for (int status = 0; status < 100; status++) {
            client().prepareIndex(INDEX).setSource("status", status, "port", 80, "bytes", (double) status).get();
        }
        client().admin().indices().forceMerge(new ForceMergeRequest(INDEX).maxNumSegments(1)).get();
        refresh(INDEX);

        int limit = SearchService.STAR_TREE_MAX_FILTERS_PER_DIMENSION.getDefault(Settings.EMPTY);
        // Every group's ranges cover status >= 50, so the query matches status 50..99: sum 3,725
        double expected = 0;
        for (int status = 50; status < 100; status++) {
            expected += status;
        }

        // 2 groups of 32: exactly the limit, answered from the star-tree
        assertSum(expected, mustOfOverlappingRanges(32, 32));
        // 2 groups of 33: over the limit, answered the regular way
        assertSum(expected, mustOfOverlappingRanges(33, 33));
        // 4 groups of 8: 4,096 filters, answered the regular way
        assertSum(expected, mustOfOverlappingRanges(8, 8, 8, 8));
        assertTrue(33 * 33 > limit && 32 * 32 <= limit);

        // The limit is dynamic: at 4, 3 x 3 = 9 filters are over it and answered the regular way
        String key = SearchService.STAR_TREE_MAX_FILTERS_PER_DIMENSION.getKey();
        try {
            assertAcked(client().admin().cluster().prepareUpdateSettings().setTransientSettings(Settings.builder().put(key, 4)));
            assertSum(expected, mustOfOverlappingRanges(3, 3));
            assertSum(expected, mustOfOverlappingRanges(2, 2));
        } finally {
            assertAcked(client().admin().cluster().prepareUpdateSettings().setTransientSettings(Settings.builder().putNull(key)));
        }
    }

    private void assertSum(double expected, BoolQueryBuilder query) {
        SearchResponse response = client().prepareSearch(INDEX)
            .setQuery(query)
            .setSize(0)
            .addAggregation(AggregationBuilders.sum("total").field("bytes"))
            .get();
        assertEquals(0, response.getFailedShards());
        assertEquals(expected, ((Sum) response.getAggregations().get("total")).getValue(), 0.0);
    }

    /**
     * A MUST of SHOULD groups of ranges on status. Range {@code i} of a group is [50, 1000 + i], so every range
     * holds status 50..99 and every intersection is non-empty.
     */
    private static BoolQueryBuilder mustOfOverlappingRanges(int... alternativesPerGroup) {
        BoolQueryBuilder must = QueryBuilders.boolQuery();
        for (int alternatives : alternativesPerGroup) {
            BoolQueryBuilder group = QueryBuilders.boolQuery();
            for (int i = 0; i < alternatives; i++) {
                group.should(QueryBuilders.rangeQuery("status").gte(50).lte(1000 + i));
            }
            must.must(group);
        }
        return must;
    }
}
