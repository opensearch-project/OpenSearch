/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.compositeindex.datacube.DateDimension;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitAdapter;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitRounding;
import org.opensearch.index.mapper.CompositeDataCubeFieldType;
import org.opensearch.index.mapper.CompositeMappedFieldType;
import org.opensearch.index.mapper.StarTreeMapper;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.AggregatorFactory;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregatorFactory;
import org.opensearch.search.aggregations.bucket.range.RangeAggregatorFactory;
import org.opensearch.search.aggregations.bucket.terms.MultiTermsAggregationFactory;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregatorFactory;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.startree.filter.StarTreeFilter;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Cost-based selector that evaluates all candidate star-tree definitions on an index and picks
 * the lowest-cost compatible star-tree for a search request.
 *
 * @opensearch.internal
 * @opensearch.experimental
 */
@ExperimentalApi
public final class StarTreeSelector {

    // Penalty weights (lower total cost is preferred).
    static final long SKIP_STAR_NODE_PREFIX_PENALTY = 10_000L;
    static final long MAX_FILTER_DEPTH_WEIGHT = 1_000L;
    static final long FILTER_DEPTH_SUM_WEIGHT = 100L;
    static final long DATE_INTERVAL_GAP_WEIGHT = 500L;
    static final long AGG_DEPTH_WEIGHT = 50L;
    static final long STAR_HOP_WEIGHT = 10L;
    static final long DIMENSION_COUNT_WEIGHT = 10L;

    private StarTreeSelector() {}

    /**
     * Immutable selection outcome containing the chosen star-tree, its translated base filter,
     * and the computed structural cost score.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public record SelectedStarTree(CompositeDataCubeFieldType fieldType, StarTreeFilter baseStarTreeFilter, long cost) {
    }

    /**
     * Evaluates every {@link CompositeDataCubeFieldType} configured on the index and selects the
     * compatible star-tree with the lowest structural cost. Ties are broken deterministically by
     * star-tree field name.
     *
     * @return the best compatible star-tree, or {@code null} if no star-tree supports the request.
     */
    public static SelectedStarTree selectBest(SearchContext context, QueryBuilder baseQueryBuilder) {
        Set<CompositeMappedFieldType> compositeFieldTypes = context.mapperService().getCompositeFieldTypes();
        if (compositeFieldTypes == null || compositeFieldTypes.isEmpty()) {
            return null;
        }

        AggregatorFactories factories = context.aggregations().factories();
        SelectedStarTree best = null;

        for (CompositeMappedFieldType mappedFieldType : compositeFieldTypes) {
            if (mappedFieldType instanceof CompositeDataCubeFieldType == false) {
                continue;
            }
            CompositeDataCubeFieldType candidate = (CompositeDataCubeFieldType) mappedFieldType;
            if (supportsAllAggregations(candidate, factories) == false) {
                continue;
            }

            StarTreeFilter candidateFilter = null;
            if (baseQueryBuilder != null) {
                candidateFilter = StarTreeQueryContext.getStarTreeFilter(context, baseQueryBuilder, candidate);
                if (candidateFilter == null) {
                    continue;
                }
            }

            long cost = computeCost(candidate, candidateFilter, factories);
            if (best == null || cost < best.cost() || (cost == best.cost() && candidate.name().compareTo(best.fieldType().name()) < 0)) {
                best = new SelectedStarTree(candidate, candidateFilter, cost);
            }
        }

        return best;
    }

    private static boolean supportsAllAggregations(CompositeDataCubeFieldType candidate, AggregatorFactories factories) {
        for (AggregatorFactory factory : factories.getFactories()) {
            if (StarTreeQueryContext.validateNestedAggregationStructure(candidate, factory) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Computes a deterministic structural cost for executing the query/aggregations against
     * {@code candidate}. Lower scores indicate tighter prefix alignment, fewer star-node fan-outs,
     * better date granularity fit, and a more compact cube.
     */
    static long computeCost(CompositeDataCubeFieldType candidate, StarTreeFilter baseStarTreeFilter, AggregatorFactories factories) {
        List<Dimension> orderedDimensions = candidate.getDimensions();
        Map<String, Integer> dimDepth = new HashMap<>(orderedDimensions.size() * 2);
        Map<String, String> subDimToParentField = new HashMap<>(orderedDimensions.size() * 2);
        DateDimension dateDimension = null;

        int subDimIndex = 0;
        for (Dimension dim : orderedDimensions) {
            if (dim instanceof DateDimension dd && dateDimension == null) {
                dateDimension = dd;
            }
            dimDepth.putIfAbsent(dim.getField(), subDimIndex);
            for (String subDimName : dim.getSubDimensionNames()) {
                dimDepth.putIfAbsent(subDimName, subDimIndex);
                subDimToParentField.put(subDimName, dim.getField());
                subDimIndex++;
            }
        }

        Set<String> skipStarDims = (candidate instanceof StarTreeMapper.StarTreeFieldType starTreeFieldType
            && starTreeFieldType.getStarTreeConfig() != null)
                ? starTreeFieldType.getStarTreeConfig().getSkipStarNodeCreationInDims()
                : Collections.emptySet();

        // 1. Filter prefix depth and skipped-star-node fan-out penalties.
        Set<Integer> filteredDepths = new HashSet<>();
        int maxFilterDepth = -1;
        long sumFilterDepths = 0;

        if (baseStarTreeFilter != null) {
            for (String filteredDim : baseStarTreeFilter.getMatchingDimensions()) {
                Integer depth = dimDepth.get(filteredDim);
                if (depth != null && filteredDepths.add(depth)) {
                    sumFilterDepths += depth;
                    if (depth > maxFilterDepth) {
                        maxFilterDepth = depth;
                    }
                }
            }
        }

        long cost = 0L;
        if (maxFilterDepth >= 0) {
            cost += maxFilterDepth * MAX_FILTER_DEPTH_WEIGHT;
            cost += sumFilterDepths * FILTER_DEPTH_SUM_WEIGHT;

            // Inspect every prefix sub-dimension before maxFilterDepth that is not constrained by a filter.
            int currentSubDim = 0;
            for (Dimension dim : orderedDimensions) {
                for (String subDimName : dim.getSubDimensionNames()) {
                    if (currentSubDim >= maxFilterDepth) {
                        break;
                    }
                    if (filteredDepths.contains(currentSubDim) == false) {
                        String parentField = subDimToParentField.getOrDefault(subDimName, dim.getField());
                        if (skipStarDims.contains(parentField) || skipStarDims.contains(subDimName)) {
                            cost += SKIP_STAR_NODE_PREFIX_PENALTY;
                        } else {
                            cost += STAR_HOP_WEIGHT;
                        }
                    }
                    currentSubDim++;
                }
                if (currentSubDim >= maxFilterDepth) {
                    break;
                }
            }
        }

        // 2. Aggregation dimension alignment and date histogram interval fit.
        Set<String> aggFields = new HashSet<>();
        long dateIntervalPenalty = collectAggregationMetrics(factories, dateDimension, aggFields);
        cost += dateIntervalPenalty;

        for (String aggField : aggFields) {
            Integer depth = dimDepth.get(aggField);
            if (depth != null) {
                cost += depth * AGG_DEPTH_WEIGHT;
            }
        }

        // 3. Compactness tie-breaker: prefer star-trees with fewer total sub-dimensions.
        cost += subDimIndex * DIMENSION_COUNT_WEIGHT;

        return cost;
    }

    private static long collectAggregationMetrics(AggregatorFactories factories, DateDimension dateDimension, Set<String> aggFields) {
        long penalty = 0L;
        if (factories == null) {
            return penalty;
        }
        for (AggregatorFactory factory : factories.getFactories()) {
            penalty += collectAggregationMetricsForFactory(factory, dateDimension, aggFields);
        }
        return penalty;
    }

    private static long collectAggregationMetricsForFactory(AggregatorFactory factory, DateDimension dateDimension, Set<String> aggFields) {
        long penalty = 0L;
        if (factory instanceof TermsAggregatorFactory termsFactory) {
            if (termsFactory.getField() != null) {
                aggFields.add(termsFactory.getField());
            }
        } else if (factory instanceof RangeAggregatorFactory rangeFactory) {
            if (rangeFactory.getField() != null) {
                aggFields.add(rangeFactory.getField());
            }
        } else if (factory instanceof MultiTermsAggregationFactory multiTermsFactory) {
            aggFields.addAll(multiTermsFactory.getRequestFields());
        } else if (factory instanceof DateHistogramAggregatorFactory dateHistFactory) {
            if (dateHistFactory.getField() != null) {
                aggFields.add(dateHistFactory.getField());
            }
            if (dateDimension != null && dateHistFactory.getRounding() != null) {
                DateTimeUnitRounding requested = new DateTimeUnitAdapter(dateHistFactory.getRounding());
                DateTimeUnitRounding closest = dateDimension.findClosestValidInterval(requested);
                if (closest != null) {
                    int requestedRank = DateDimension.DateTimeUnitComparator.ORDERED_DATE_TIME_UNIT.getOrDefault(requested.shortName(), 0);
                    int closestRank = DateDimension.DateTimeUnitComparator.ORDERED_DATE_TIME_UNIT.getOrDefault(closest.shortName(), 0);
                    int gap = Math.max(0, requestedRank - closestRank);
                    penalty += gap * DATE_INTERVAL_GAP_WEIGHT;
                }
            }
        }

        AggregatorFactories subFactories = factory.getSubFactories();
        if (subFactories != null && subFactories.getFactories().length > 0) {
            penalty += collectAggregationMetrics(subFactories, dateDimension, aggFields);
        }
        return penalty;
    }
}
