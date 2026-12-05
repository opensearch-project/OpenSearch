/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.analytics;

import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.search.aggregations.analytics.stringstats.InternalStringStats;
import org.opensearch.search.aggregations.analytics.stringstats.StringStatsAggregationBuilder;

import java.util.List;

/**
 * Module that adds the analytics aggregations, such as {@code string_stats}.
 */
public class AnalyticsAggregationModulePlugin extends Plugin implements SearchPlugin {

    /**
     * Creates the plugin. The node creates it through reflection.
     */
    public AnalyticsAggregationModulePlugin() {}

    @Override
    public List<AggregationSpec> getAggregations() {
        return List.of(
            new AggregationSpec(
                StringStatsAggregationBuilder.NAME,
                StringStatsAggregationBuilder::new,
                StringStatsAggregationBuilder.PARSER
            ).addResultReader(InternalStringStats::new).setAggregatorRegistrar(StringStatsAggregationBuilder::registerAggregators)
        );
    }
}
