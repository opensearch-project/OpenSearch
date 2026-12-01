/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree.filter.provider;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.index.mapper.CompositeDataCubeFieldType;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.startree.filter.DimensionFilter;
import org.opensearch.search.startree.filter.DimensionFilterMergerUtils;
import org.opensearch.search.startree.filter.StarTreeFilter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Converts {@link BoolQueryBuilder} into {@link StarTreeFilter}
 */
public class BoolStarTreeFilterProvider implements StarTreeFilterProvider {

    private static final Logger logger = LogManager.getLogger(BoolStarTreeFilterProvider.class);

    /**
     * The most filters one dimension may hold. Intersecting a SHOULD clause with the filters already held for a
     * dimension multiplies their counts, and SHOULD clauses add theirs up, so this bounds the memory the filters of
     * a request can use. A request over the limit is not answered from the star-tree and runs the regular way.
     * It bounds memory per dimension, not the total traversal work across dimensions. The value matches the default
     * {@code indices.query.bool.max_clause_count}.
     */
    public static final int MAX_FILTERS_PER_DIMENSION = 1024;

    private static final Set<Class<? extends QueryBuilder>> SUPPORTED_NON_BOOL_QUERIES = Set.of(
        TermQueryBuilder.class,
        TermsQueryBuilder.class,
        RangeQueryBuilder.class
    );

    @Override
    public StarTreeFilter getFilter(SearchContext context, QueryBuilder rawFilter, CompositeDataCubeFieldType compositeFieldType)
        throws IOException {
        return processBoolQuery((BoolQueryBuilder) rawFilter, context, compositeFieldType);
    }

    private StarTreeFilter processBoolQuery(
        BoolQueryBuilder boolQuery,
        SearchContext context,
        CompositeDataCubeFieldType compositeFieldType
    ) throws IOException {
        if (boolQuery.hasClauses() == false) {
            return null;
        }
        if (boolQuery.minimumShouldMatch() != null) {
            return null; // We cannot support this yet and would need special handling while processing SHOULD clause
        }
        if (boolQuery.must().isEmpty() == false || boolQuery.filter().isEmpty() == false) {
            return processMustClauses(getCombinedMustAndFilterClauses(boolQuery), context, compositeFieldType);
        }
        if (boolQuery.should().isEmpty() == false) {
            return processShouldClauses(boolQuery.should(), context, compositeFieldType);
        }
        return null;
    }

    private StarTreeFilter processNonBoolSupportedQueries(
        QueryBuilder query,
        SearchContext context,
        CompositeDataCubeFieldType compositeFieldType
    ) throws IOException {
        // Only allow other supported QueryBuilders
        if (SUPPORTED_NON_BOOL_QUERIES.contains(query.getClass()) == false) {
            return null;
        }
        // Process individual clause
        StarTreeFilterProvider provider = SingletonFactory.getProvider(query);
        if (provider == null) {
            return null;
        }
        return provider.getFilter(context, query, compositeFieldType);
    }

    private StarTreeFilter processMustClauses(
        List<QueryBuilder> mustClauses,
        SearchContext context,
        CompositeDataCubeFieldType compositeFieldType
    ) throws IOException {
        if (mustClauses.isEmpty()) {
            return null;
        }
        Map<String, List<DimensionFilter>> dimensionToFilters = new HashMap<>();

        for (QueryBuilder clause : mustClauses) {
            StarTreeFilter clauseFilter;

            if (clause instanceof BoolQueryBuilder) {
                clauseFilter = processBoolQuery((BoolQueryBuilder) clause, context, compositeFieldType);
            } else {
                clauseFilter = processNonBoolSupportedQueries(clause, context, compositeFieldType);
            }

            if (clauseFilter == null) {
                return null;
            }

            // Merge filters for each dimension
            for (String dimension : clauseFilter.getDimensions()) {
                List<DimensionFilter> existingFilters = dimensionToFilters.get(dimension);
                List<DimensionFilter> newFilters = clauseFilter.getFiltersForDimension(dimension);

                if (existingFilters == null) {
                    // No existing filters for this dimension
                    if (newFilters.size() > MAX_FILTERS_PER_DIMENSION) {
                        return declineForFilterCount(dimension, newFilters.size());
                    }
                    dimensionToFilters.put(dimension, new ArrayList<>(newFilters));
                } else {
                    // We have existing filters for this dimension
                    // Get the appropriate mapper for this dimension
                    DimensionFilterMapper mapper = DimensionFilterMapper.Factory.fromMappedFieldType(
                        context.mapperService().fieldType(dimension),
                        context
                    );
                    if (mapper == null) {
                        return null; // Unsupported field type
                    }

                    // We have existing filters for this dimension
                    if (newFilters.size() > 1) {
                        // New filters are from SHOULD clause (multiple filters = OR condition)
                        // Need to intersect each SHOULD filter with existing filters
                        // Both lists are within the limit, so this is at most MAX_FILTERS_PER_DIMENSION^2 intersections,
                        // and only the non-empty ones are kept and counted
                        if (newFilters.size() > MAX_FILTERS_PER_DIMENSION) {
                            return declineForFilterCount(dimension, newFilters.size());
                        }
                        List<DimensionFilter> intersectedFilters = new ArrayList<>();
                        for (DimensionFilter shouldFilter : newFilters) {
                            for (DimensionFilter existingFilter : existingFilters) {
                                DimensionFilter intersected = DimensionFilterMergerUtils.intersect(existingFilter, shouldFilter, mapper);
                                if (intersected != null) {
                                    intersectedFilters.add(intersected);
                                    if (intersectedFilters.size() > MAX_FILTERS_PER_DIMENSION) {
                                        return declineForFilterCount(dimension, intersectedFilters.size());
                                    }
                                }
                            }
                        }
                        if (intersectedFilters.isEmpty()) {
                            return null; // No valid intersections
                        }
                        dimensionToFilters.put(dimension, intersectedFilters);
                    } else {
                        // Here's where we need the DimensionFilter merging logic
                        // For example: merging range with term, or range with range
                        // And a single dimension filter coming from should clause is as good as must clause
                        DimensionFilter mergedFilter = DimensionFilterMergerUtils.intersect(
                            existingFilters.getFirst(),
                            newFilters.getFirst(),
                            mapper
                        );
                        if (mergedFilter == null) {
                            return null; // No possible matches after merging
                        }
                        dimensionToFilters.put(dimension, Collections.singletonList(mergedFilter));
                    }
                }
            }
        }
        return new StarTreeFilter(dimensionToFilters);
    }

    private StarTreeFilter processShouldClauses(
        List<QueryBuilder> shouldClauses,
        SearchContext context,
        CompositeDataCubeFieldType compositeFieldType
    ) throws IOException {
        if (shouldClauses.isEmpty()) {
            return null;
        }
        String commonDimension = null;
        // First, validate all SHOULD clauses are for same dimension
        Map<String, List<DimensionFilter>> dimensionToFilters = new HashMap<>();
        for (QueryBuilder clause : shouldClauses) {
            StarTreeFilter clauseFilter;

            if (clause instanceof BoolQueryBuilder) {
                clauseFilter = processBoolQuery((BoolQueryBuilder) clause, context, compositeFieldType);
            } else {
                clauseFilter = processNonBoolSupportedQueries(clause, context, compositeFieldType);
            }

            if (clauseFilter == null) {
                return null;
            }

            // Validate single dimension
            if (clauseFilter.getDimensions().size() != 1) {
                return null; // SHOULD clause must operate on single dimension
            }

            String dimension = clauseFilter.getDimensions().iterator().next();
            if (commonDimension == null) {
                commonDimension = dimension;
            } else if (commonDimension.equals(dimension) == false) {
                return null; // All SHOULD clauses must operate on same dimension
            }

            // Simply collect all filters - StarTreeTraversal will handle OR operation
            List<DimensionFilter> filters = dimensionToFilters.computeIfAbsent(commonDimension, k -> new ArrayList<>());
            filters.addAll(clauseFilter.getFiltersForDimension(dimension));
            if (filters.size() > MAX_FILTERS_PER_DIMENSION) {
                return declineForFilterCount(dimension, filters.size());
            }
        }

        DimensionFilterMapper mapper = DimensionFilterMapper.Factory.fromMappedFieldType(
            context.mapperService().fieldType(commonDimension),
            context
        );
        return new StarTreeFilter(Map.of(commonDimension, mapper.getFinalDimensionFilters(dimensionToFilters.get(commonDimension))));
    }

    private static StarTreeFilter declineForFilterCount(String dimension, int filterCount) {
        logger.debug(
            "Not using the star-tree: dimension [{}] would hold at least {} filters, more than the limit of {}",
            dimension,
            filterCount,
            MAX_FILTERS_PER_DIMENSION
        );
        return null;
    }

    private List<QueryBuilder> getCombinedMustAndFilterClauses(BoolQueryBuilder boolQuery) {
        List<QueryBuilder> mustAndFilterClauses = new ArrayList<>();
        mustAndFilterClauses.addAll(boolQuery.must());
        mustAndFilterClauses.addAll(boolQuery.filter());
        return mustAndFilterClauses;
    }
}
