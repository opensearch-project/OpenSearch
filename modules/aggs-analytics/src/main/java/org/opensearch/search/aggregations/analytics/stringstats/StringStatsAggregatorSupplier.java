/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.analytics.stringstats;

import org.opensearch.search.aggregations.Aggregator;
import org.opensearch.search.aggregations.support.ValuesSource;
import org.opensearch.search.internal.SearchContext;

import java.io.IOException;
import java.util.Map;

/**
 * Aggregator supplier interface for the string_stats aggregation.
 *
 * @opensearch.internal
 */
public interface StringStatsAggregatorSupplier {

    /**
     * Builds the aggregator that computes the string statistics of the given values source.
     *
     * @param name the name of the aggregation
     * @param valuesSource the values to compute the statistics of
     * @param showDistribution whether the result has the relative frequency of every character
     * @param context the search context
     * @param parent the parent aggregator, or {@code null} at the top level
     * @param metadata the metadata of the aggregation
     * @return the aggregator
     * @throws IOException if the aggregator cannot be created
     */
    Aggregator build(
        String name,
        ValuesSource valuesSource,
        boolean showDistribution,
        SearchContext context,
        Aggregator parent,
        Map<String, Object> metadata
    ) throws IOException;
}
