/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.codec.composite.CompositeIndexFieldInfo;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeFieldConfiguration;
import org.opensearch.index.compositeindex.datacube.startree.index.StarTreeValues;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.startree.filter.StarTreeFilter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Per-segment hybrid execution planner that decides whether a given Lucene leaf should execute
 * aggregations via star-tree precomputation or fall back to normal Lucene collection.
 * <p>
 * On highly selective segments (or segments with zero matching documents), Lucene's inverted
 * index / BKD tree can visit far fewer documents than star-tree traversal plus linear
 * {@code remainingPredicateColumns} scanning, while denser segments continue using star-tree.
 *
 * @opensearch.internal
 * @opensearch.experimental
 */
@ExperimentalApi
public final class StarTreeLeafExecutionPlanner {

    private StarTreeLeafExecutionPlanner() {}

    /**
     * Evaluates whether {@code ctx} should use star-tree precomputation ({@code true}) or fall
     * back to normal Lucene execution ({@code false}).
     */
    public static boolean shouldUseStarTreeForLeaf(
        SearchContext context,
        LeafReaderContext ctx,
        CompositeIndexFieldInfo starTree,
        StarTreeQueryContext starTreeQueryContext
    ) throws IOException {
        if (context == null || ctx == null || ctx.reader() == null || starTree == null || starTreeQueryContext == null) {
            return true;
        }
        int numDocs = ctx.reader().numDocs();
        if (numDocs <= 0) {
            return true;
        }

        // Unfiltered match_all queries benefit most from star-tree roll-ups; never fall back to full Lucene scan.
        Query query = context.query();
        if (query == null || query instanceof MatchAllDocsQuery) {
            return true;
        }

        if (context.searcher() == null) {
            return true;
        }

        StarTreeValues starTreeValues = StarTreeQueryHelper.getStarTreeValues(ctx, starTree);
        if (starTreeValues == null || starTreeValues.getStarTreeField() == null) {
            return false;
        }

        Weight weight = starTreeQueryContext.getOrCreateLuceneWeight(context);
        if (weight == null) {
            return true;
        }

        long luceneCost = estimateLuceneLeafCost(weight, ctx, numDocs);
        if (luceneCost == 0L) {
            // Zero matching docs on this leaf: Lucene skips the segment in O(1) without touching the star-tree.
            return false;
        }

        StarTreeLeafWorkEstimate starTreeEstimate = estimateStarTreeLeafWork(
            starTreeValues,
            starTreeQueryContext.getBaseQueryStarTreeFilter()
        );
        if (starTreeEstimate.estimatedWork() <= 0L) {
            return true;
        }

        double selectivityThreshold = context.getStarTreeHybridSelectivityThreshold();
        return shouldPreferLucene(
            luceneCost,
            numDocs,
            starTreeEstimate.estimatedWork(),
            starTreeEstimate.maxLeafDocs(),
            starTreeEstimate.hasUnconstrainedPrefix(),
            selectivityThreshold
        ) == false;
    }

    /**
     * Estimates the number of documents Lucene would visit on {@code ctx} using O(1)
     * {@link Weight#count(LeafReaderContext)} when available, falling back to
     * {@link ScorerSupplier#cost()} bounded by {@code numDocs}.
     */
    static long estimateLuceneLeafCost(Weight weight, LeafReaderContext ctx, int numDocs) throws IOException {
        int exactCount = weight.count(ctx);
        if (exactCount >= 0) {
            return exactCount;
        }
        ScorerSupplier scorerSupplier = weight.scorerSupplier(ctx);
        if (scorerSupplier == null) {
            return 0L;
        }
        return Math.min(scorerSupplier.cost(), numDocs);
    }

    /**
     * Pure decision predicate comparing estimated Lucene doc visits against estimated star-tree
     * leaf work and segment selectivity.
     */
    static boolean shouldPreferLucene(
        long luceneCost,
        int segmentNumDocs,
        long estimatedStarTreeWork,
        int maxLeafDocs,
        boolean hasUnconstrainedPrefix,
        double selectivityThreshold
    ) {
        if (luceneCost <= 0L) {
            return true;
        }
        if (luceneCost >= estimatedStarTreeWork) {
            return false;
        }
        double selectivity = (double) luceneCost / Math.max(1, segmentNumDocs);
        if (selectivity <= selectivityThreshold) {
            return true;
        }
        return hasUnconstrainedPrefix && luceneCost <= Math.max(1, maxLeafDocs / 4) && luceneCost * 4L < estimatedStarTreeWork;
    }

    /**
     * Estimates star-tree traversal + leaf scan work for this segment from its metadata and the
     * query's base {@link StarTreeFilter}.
     */
    static StarTreeLeafWorkEstimate estimateStarTreeLeafWork(StarTreeValues starTreeValues, StarTreeFilter baseStarTreeFilter) {
        long starTreeDocCount = starTreeValues.getStarTreeDocumentCount();
        StarTreeFieldConfiguration config = starTreeValues.getStarTreeField().getStarTreeConfig();
        int maxLeafDocs = config != null ? Math.max(1, config.maxLeafDocs()) : 10_000;
        if (starTreeDocCount <= 0L) {
            return new StarTreeLeafWorkEstimate(0L, maxLeafDocs, false);
        }

        List<Dimension> orderedDimensions = starTreeValues.getStarTreeField().getDimensionsOrder();
        List<String> flattenedSubDims = new ArrayList<>(orderedDimensions.size() * 2);
        Map<String, Integer> subDimDepth = new HashMap<>(orderedDimensions.size() * 2);
        Map<String, Integer> logicalDimFirstDepth = new HashMap<>(orderedDimensions.size() * 2);
        Map<String, String> subDimToParentField = new HashMap<>(orderedDimensions.size() * 2);

        for (Dimension dim : orderedDimensions) {
            int firstDepth = flattenedSubDims.size();
            logicalDimFirstDepth.putIfAbsent(dim.getField(), firstDepth);
            List<String> subDimNames = dim.getSubDimensionNames();
            if (subDimNames == null || subDimNames.isEmpty()) {
                subDimDepth.putIfAbsent(dim.getField(), firstDepth);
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

        Set<String> skipStarDims = (config != null && config.getSkipStarNodeCreationInDims() != null)
            ? config.getSkipStarNodeCreationInDims()
            : Collections.emptySet();

        Set<Integer> filteredLevels = new HashSet<>();
        int maxFilterLevel = -1;
        if (baseStarTreeFilter != null) {
            for (String matchingDim : baseStarTreeFilter.getMatchingDimensions()) {
                if (matchingDim == null) {
                    continue;
                }
                Integer level = subDimDepth.get(matchingDim);
                if (level == null) {
                    level = logicalDimFirstDepth.get(matchingDim);
                }
                if (level != null && filteredLevels.add(level) && level > maxFilterLevel) {
                    maxFilterLevel = level;
                }
            }
        }

        int unconstrainedPrefixCount = 0;
        boolean skippedStarInPrefix = false;
        for (int level = 0; level < maxFilterLevel; level++) {
            if (filteredLevels.contains(level) == false) {
                unconstrainedPrefixCount++;
                String subDimName = flattenedSubDims.get(level);
                String parentField = subDimToParentField.getOrDefault(subDimName, subDimName);
                if (skipStarDims.contains(parentField) || skipStarDims.contains(subDimName)) {
                    skippedStarInPrefix = true;
                }
            }
        }

        long estimatedWork;
        if (skippedStarInPrefix) {
            // Without a '*' node on an unconstrained prefix level, traversal fans out across all child values.
            estimatedWork = starTreeDocCount;
        } else if (unconstrainedPrefixCount > 0) {
            estimatedWork = Math.min(starTreeDocCount, (long) maxLeafDocs * (1L + unconstrainedPrefixCount));
        } else {
            estimatedWork = Math.min(starTreeDocCount, maxLeafDocs);
        }

        return new StarTreeLeafWorkEstimate(estimatedWork, maxLeafDocs, unconstrainedPrefixCount > 0);
    }

    record StarTreeLeafWorkEstimate(long estimatedWork, int maxLeafDocs, boolean hasUnconstrainedPrefix) {
    }
}
