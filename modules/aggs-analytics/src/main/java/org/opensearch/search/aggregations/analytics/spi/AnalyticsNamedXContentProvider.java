/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.analytics.spi;

import org.opensearch.core.ParseField;
import org.opensearch.core.xcontent.ContextParser;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.plugins.spi.NamedXContentProvider;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.analytics.stringstats.ParsedStringStats;
import org.opensearch.search.aggregations.analytics.stringstats.StringStatsAggregationBuilder;

import java.util.List;

/**
 * Registers the parsed results of the analytics aggregations with the high level REST client.
 */
public class AnalyticsNamedXContentProvider implements NamedXContentProvider {

    /**
     * Creates the provider. {@link java.util.ServiceLoader} creates it.
     */
    public AnalyticsNamedXContentProvider() {}

    @Override
    public List<NamedXContentRegistry.Entry> getNamedXContentParsers() {
        ContextParser<Object, Aggregation> stringStats = (p, name) -> ParsedStringStats.fromXContent(p, (String) name);
        return List.of(new NamedXContentRegistry.Entry(Aggregation.class, new ParseField(StringStatsAggregationBuilder.NAME), stringStats));
    }
}
