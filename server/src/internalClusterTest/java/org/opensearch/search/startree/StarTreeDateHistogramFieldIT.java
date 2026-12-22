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
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.Map;

import static org.opensearch.index.query.QueryBuilders.matchAllQuery;

/**
 * A date_histogram on a star-tree index that does not bucket on the star-tree's date dimension as stored
 * must take the regular aggregation path and return its result.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE)
public class StarTreeDateHistogramFieldIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "events";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        if (indexExists(INDEX)) {
            return;
        }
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
                .startObject("by_day")
                .field("type", "star_tree")
                .startObject("config")
                .startArray("ordered_dimensions")
                .startObject()
                .field("name", "@timestamp")
                .field("calendar_intervals", new String[] { "day" })
                .endObject()
                .startObject()
                .field("name", "status")
                .endObject()
                .endArray()
                .startArray("metrics")
                .startObject()
                .field("name", "value")
                .field("stats", new String[] { "sum" })
                .endObject()
                .endArray()
                .endObject()
                .endObject()
                .endObject()
                .startObject("properties")
                .startObject("@timestamp")
                .field("type", "date")
                .endObject()
                .startObject("other_date")
                .field("type", "date")
                .endObject()
                .startObject("status")
                .field("type", "integer")
                .endObject()
                .startObject("value")
                .field("type", "double")
                .endObject()
                .endObject()
                .endObject()
                .toString()
        );
        ensureGreen(INDEX);
        client().prepareIndex(INDEX)
            .setSource("@timestamp", "2024-01-01T00:00:00Z", "other_date", "2024-02-01T00:00:00Z", "status", 200, "value", 1.0)
            .get();
        client().prepareIndex(INDEX)
            .setSource("@timestamp", "2024-01-01T00:00:00Z", "other_date", "2024-02-02T00:00:00Z", "status", 200, "value", 2.0)
            .get();
        // No @timestamp: counted only when a "missing" value is given
        client().prepareIndex(INDEX).setSource("other_date", "2024-02-02T00:00:00Z", "status", 500, "value", 4.0).get();
        client().admin().indices().forceMerge(new ForceMergeRequest(INDEX).maxNumSegments(1)).get();
        refresh(INDEX);
    }

    public void testDateHistogramOnTheDateDimension() {
        // Control: served from the star-tree; the document without @timestamp is not counted
        Map<Long, double[]> buckets = search(histogram().field("@timestamp"));
        assertEquals(1, buckets.size());
        assertBucket(buckets, "2024-01-01T00:00:00Z", 2, 3.0);
    }

    public void testDateHistogramOnAnotherDateField() {
        Map<Long, double[]> buckets = search(histogram().field("other_date"));
        assertEquals(2, buckets.size());
        assertBucket(buckets, "2024-02-01T00:00:00Z", 1, 1.0);
        assertBucket(buckets, "2024-02-02T00:00:00Z", 2, 6.0);
    }

    public void testDateHistogramOnTheDateDimensionWithMissing() {
        Map<Long, double[]> buckets = search(histogram().field("@timestamp").missing("2024-01-03T00:00:00Z"));
        assertBucket(buckets, "2024-01-01T00:00:00Z", 2, 3.0);
        assertBucket(buckets, "2024-01-03T00:00:00Z", 1, 4.0);
    }

    private static DateHistogramAggregationBuilder histogram() {
        return AggregationBuilders.dateHistogram("by_day")
            .calendarInterval(DateHistogramInterval.DAY)
            .minDocCount(1)
            .subAggregation(AggregationBuilders.sum("total").field("value"));
    }

    /**
     * @return for each bucket key in epoch millis, its document count and sum
     */
    private Map<Long, double[]> search(DateHistogramAggregationBuilder aggregation) {
        SearchResponse response = client().prepareSearch(INDEX).setQuery(matchAllQuery()).setSize(0).addAggregation(aggregation).get();
        assertEquals(0, response.getFailedShards());
        Histogram histogram = response.getAggregations().get("by_day");
        Map<Long, double[]> buckets = new HashMap<>();
        for (Histogram.Bucket bucket : histogram.getBuckets()) {
            long key = ((ZonedDateTime) bucket.getKey()).toInstant().toEpochMilli();
            buckets.put(key, new double[] { bucket.getDocCount(), ((Sum) bucket.getAggregations().get("total")).getValue() });
        }
        return buckets;
    }

    private static void assertBucket(Map<Long, double[]> buckets, String key, long docCount, double sum) {
        double[] bucket = buckets.get(Instant.parse(key).toEpochMilli());
        assertNotNull("bucket " + key, bucket);
        assertEquals("doc count of " + key, docCount, (long) bucket[0]);
        assertEquals("sum of " + key, sum, bucket[1], 0.0);
    }
}
