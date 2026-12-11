/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.analytics;

import org.opensearch.search.aggregations.analytics.stringstats.InternalStringStats;

/**
 * Counterpart to {@link org.opensearch.search.aggregations.support.AggregationInspectionHelper}, providing
 * helpers for the aggregations of the analytics module.
 */
public final class AnalyticsAggregationInspectionHelper {

    private AnalyticsAggregationInspectionHelper() {}

    /**
     * Returns whether the string_stats aggregation collected any value.
     *
     * @param agg the aggregation result to inspect
     * @return {@code true} if at least one value was counted
     */
    public static boolean hasValue(InternalStringStats agg) {
        return agg.getCount() > 0;
    }
}
