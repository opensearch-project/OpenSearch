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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Deterministic, structural-heuristic selector that evaluates all candidate star-tree definitions
 * on an index and picks the lowest-cost compatible star-tree for a search request.
 * <p>
 * Depth calculations follow the flattened sub-dimension layout built by
 * {@code BaseStarTreeBuilder} and traversed by {@link StarTreeTraversalUtil}
 * (for example, a {@link DateDimension} with multiple calendar intervals occupies one traversal
 * level per sub-dimension, while {@code skip_star_node_creation_for_dimensions} applies to all
 * sub-dimensions of the configured parent dimension).
 *
 * @opensearch.internal
 * @opensearch.experimental
 */
@ExperimentalApi
public final class StarTreeSelector {

    // Structural heuristic penalty weights (lower total cost is preferred).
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
     * star-tree field name regardless of {@link Set} iteration order.
     *
     * @return the best compatible star-tree, or {@code null} if no star-tree supports the request.
     */
    public static SelectedStarTree selectBest(SearchContext context, QueryBuilder baseQueryBuilder) {
        if (context == null || context.mapperService() == null || context.aggregations() == null) {
            return null;
        }
        AggregatorFactories factories = context.aggregations().factories();
        if (factories == null || factories.getFactories().length == 0) {
            return null;
        }

        Set<CompositeMappedFieldType> compositeFieldTypes = context.mapperService().getCompositeFieldTypes();
        if (compositeFieldTypes == null || compositeFieldTypes.isEmpty()) {
            return null;
        }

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
     * {@code candidate}. Lower scores indicate tighter flattened-prefix alignment, fewer
     * skipped-star-node fan-outs, closer date granularity fit, and a more compact cube.
     */
    static long computeCost(CompositeDataCubeFieldType candidate, StarTreeFilter baseStarTreeFilter, AggregatorFactories factories) {
        List<Dimension> orderedDimensions = candidate.getDimensions();
        // Flattened sub-dimensions in actual Star-Tree traversal order (level 0 .. totalSubDims - 1).
        List<String> flattenedSubDims = new ArrayList<>(orderedDimensions.size() * 2);
        Map<String, Integer> subDimDepth = new HashMap<>(orderedDimensions.size() * 2);
        Map<String, Integer> logicalDimFirstDepth = new HashMap<>(orderedDimensions.size() * 2);
        Map<String, String> subDimToParentField = new HashMap<>(orderedDimensions.size() * 2);
        DateDimension dateDimension = null;

        for (Dimension dim : orderedDimensions) {
            if (dim instanceof DateDimension dd && dateDimension == null) {
                dateDimension = dd;
            }
            int firstSubDimDepth = flattenedSubDims.size();
            logicalDimFirstDepth.putIfAbsent(dim.getField(), firstSubDimDepth);

            List<String> subDimNames = dim.getSubDimensionNames();
            if (subDimNames == null || subDimNames.isEmpty()) {
                // Defensive guard: ensure every logical dimension occupies at least one level.
                subDimDepth.putIfAbsent(dim.getField(), firstSubDimDepth);
                subDimToParentField.put(dim.getField(), dim.getField());
                flattenedSubDims.add(dim.getField());
            } else {
                for (String subDimName : subDimNames) {
                    int level = flattenedSubDims.size();
                    subDimDepth.putIfAbsent(subDimName, level);
                    subDimToParentField.put(subDimName, dim.getField());
                    flattenedSubDims.add(subDimName);
                }
            }
        }

        Set<String> skipStarDims = (candidate instanceof StarTreeMapper.StarTreeFieldType starTreeFieldType
            && starTreeFieldType.getStarTreeConfig() != null
            && starTreeFieldType.getStarTreeConfig().getSkipStarNodeCreationInDims() != null)
                ? starTreeFieldType.getStarTreeConfig().getSkipStarNodeCreationInDims()
                : Collections.emptySet();

        // 1. Filter prefix depth and skipped-star-node fan-out penalties along the flattened tree levels.
        Set<Integer> filteredLevels = new HashSet<>();
        int maxFilterLevel = -1;
        long sumFilterLevels = 0L;

        if (baseStarTreeFilter != null) {
            for (String matchingDim : baseStarTreeFilter.getMatchingDimensions()) {
                Integer level = resolveTraversalDepth(matchingDim, subDimDepth, logicalDimFirstDepth);
                if (level != null && filteredLevels.add(level)) {
                    sumFilterLevels += level;
                    if (level > maxFilterLevel) {
                        maxFilterLevel = level;
                    }
                }
            }
        }

        long cost = 0L;
        if (maxFilterLevel >= 0) {
            cost += maxFilterLevel * MAX_FILTER_DEPTH_WEIGHT;
            cost += sumFilterLevels * FILTER_DEPTH_SUM_WEIGHT;

            // Every unconstrained flattened level above maxFilterLevel must either traverse a '*'
            // node or fan out across all children when star-node creation was skipped for its parent.
            for (int level = 0; level < maxFilterLevel; level++) {
                if (filteredLevels.contains(level) == false) {
                    String subDimName = flattenedSubDims.get(level);
                    String parentField = subDimToParentField.getOrDefault(subDimName, subDimName);
                    if (skipStarDims.contains(parentField) || skipStarDims.contains(subDimName)) {
                        cost += SKIP_STAR_NODE_PREFIX_PENALTY;
                    } else {
                        cost += STAR_HOP_WEIGHT;
                    }
                }
            }
        }

        // 2. Aggregation dimension alignment and date histogram interval fit.
        Set<String> aggDims = new HashSet<>();
        long dateIntervalPenalty = collectAggregationMetrics(factories, dateDimension, aggDims);
        cost += dateIntervalPenalty;

        for (String aggDim : aggDims) {
            Integer level = resolveTraversalDepth(aggDim, subDimDepth, logicalDimFirstDepth);
            if (level != null) {
                cost += level * AGG_DEPTH_WEIGHT;
            }
        }

        // 3. Compactness tie-breaker: prefer star-trees with fewer total flattened sub-dimensions.
        cost += flattenedSubDims.size() * DIMENSION_COUNT_WEIGHT;

        return cost;
    }

    private static Integer resolveTraversalDepth(
        String dimensionName,
        Map<String, Integer> subDimDepth,
        Map<String, Integer> logicalDimFirstDepth
    ) {
        if (dimensionName == null) {
            return null;
        }
        Integer level = subDimDepth.get(dimensionName);
        if (level != null) {
            return level;
        }
        return logicalDimFirstDepth.get(dimensionName);
    }

    private static long collectAggregationMetrics(AggregatorFactories factories, DateDimension dateDimension, Set<String> aggDims) {
        long penalty = 0L;
        if (factories == null) {
            return penalty;
        }
        for (AggregatorFactory factory : factories.getFactories()) {
            penalty += collectAggregationMetricsForFactory(factory, dateDimension, aggDims);
        }
        return penalty;
    }

    private static long collectAggregationMetricsForFactory(AggregatorFactory factory, DateDimension dateDimension, Set<String> aggDims) {
        long penalty = 0L;
        if (factory == null) {
            return penalty;
        }
        if (factory instanceof TermsAggregatorFactory termsFactory) {
            if (termsFactory.getField() != null) {
                aggDims.add(termsFactory.getField());
            }
        } else if (factory instanceof RangeAggregatorFactory rangeFactory) {
            if (rangeFactory.getField() != null) {
                aggDims.add(rangeFactory.getField());
            }
        } else if (factory instanceof MultiTermsAggregationFactory multiTermsFactory) {
            aggDims.addAll(multiTermsFactory.getRequestFields());
        } else if (factory instanceof DateHistogramAggregatorFactory dateHistFactory) {
            String resolvedAggDim = dateHistFactory.getField();
            if (dateDimension != null && dateHistFactory.getRounding() != null) {
                DateTimeUnitRounding requested = new DateTimeUnitAdapter(dateHistFactory.getRounding());
                DateTimeUnitRounding closest = dateDimension.findClosestValidInterval(requested);
                if (closest != null) {
                    int requestedRank = DateDimension.DateTimeUnitComparator.ORDERED_DATE_TIME_UNIT.getOrDefault(requested.shortName(), 0);
                    int closestRank = DateDimension.DateTimeUnitComparator.ORDERED_DATE_TIME_UNIT.getOrDefault(closest.shortName(), 0);
                    int gap = Math.max(0, requestedRank - closestRank);
                    penalty += gap * DATE_INTERVAL_GAP_WEIGHT;
                    if (dateDimension.getField().equals(dateHistFactory.getField())) {
                        resolvedAggDim = dateDimension.getField() + "_" + closest.shortName();
                    }
                }
            }
            if (resolvedAggDim != null) {
                aggDims.add(resolvedAggDim);
            }
        }

        AggregatorFactories subFactories = factory.getSubFactories();
        if (subFactories != null && subFactories.getFactories().length > 0) {
            penalty += collectAggregationMetrics(subFactories, dateDimension, aggDims);
        }
        return penalty;
    }
}
