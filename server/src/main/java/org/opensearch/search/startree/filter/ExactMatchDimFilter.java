/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree.filter;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.startree.index.StarTreeValues;
import org.opensearch.index.compositeindex.datacube.startree.node.StarTreeNode;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.startree.StarTreeNodeCollector;
import org.opensearch.search.startree.StarTreeQueryHelper;
import org.opensearch.search.startree.filter.provider.DimensionFilterMapper;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Handles Term and Terms query like search in StarTree Dimension filtering.
 */
@ExperimentalApi
public final class ExactMatchDimFilter implements DimensionFilter {

    private final String dimensionName;

    private final List<Object> rawValues;

    // Segment specific, set only on the instances forSegment returns: the distinct ordinals in the dimension's order,
    // which the successive binary searches over a node's children follow, and in natural order, for lookups. The two
    // orders differ only for a dimension whose order is not the natural one (unsigned_long); otherwise both fields hold
    // the same array.
    private final long[] convertedOrdinals;
    private final long[] sortedOrdinals;

    private final DimensionFilterMapper dimensionFilterMapper;

    public ExactMatchDimFilter(String dimensionName, List<Object> valuesToMatch) {
        this(dimensionName, valuesToMatch, null, null, null);
    }

    private ExactMatchDimFilter(
        String dimensionName,
        List<Object> valuesToMatch,
        long[] convertedOrdinals,
        long[] sortedOrdinals,
        DimensionFilterMapper dimensionFilterMapper
    ) {
        this.dimensionName = dimensionName;
        this.rawValues = valuesToMatch;
        this.convertedOrdinals = convertedOrdinals;
        this.sortedOrdinals = sortedOrdinals;
        this.dimensionFilterMapper = dimensionFilterMapper;
    }

    @Override
    public DimensionFilter forSegment(StarTreeValues starTreeValues, SearchContext searchContext) {
        Dimension matchedDim = StarTreeQueryHelper.getMatchingDimensionOrThrow(
            dimensionName,
            starTreeValues.getStarTreeField().getDimensionsOrder()
        );
        DimensionFilterMapper mapper = DimensionFilterMapper.Factory.fromMappedFieldType(
            searchContext.mapperService().fieldType(dimensionName),
            searchContext
        );
        // Successive binary searches over a node's children need the ordinals in the children's order,
        // which is unsigned for unsigned_long
        TreeSet<Long> ordinals = new TreeSet<>(mapper.comparator());

        for (Object rawValue : rawValues) {
            Optional<Long> ordinal = mapper.getMatchingOrdinal(matchedDim.getField(), rawValue, starTreeValues, MatchType.EXACT);
            // Numeric type returning negative ordinal ( same as their value ) is valid
            // Whereas Keyword type returning -ve ordinal indicates it doesn't exist in Star Tree Dimension values.
            ordinal.ifPresent(ordinals::add);
        }
        long[] inSetOrder = ordinals.stream().mapToLong(Long::longValue).toArray();
        long[] sorted = inSetOrder;
        if (isAscending(inSetOrder) == false) {
            sorted = inSetOrder.clone();
            Arrays.sort(sorted);
        }
        return new ExactMatchDimFilter(dimensionName, rawValues, inSetOrder, sorted, mapper);
    }

    private static boolean isAscending(long[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i - 1] > values[i]) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void matchStarTreeNodes(StarTreeNode parentNode, StarTreeValues starTreeValues, StarTreeNodeCollector collector)
        throws IOException {
        requireBound();
        if (parentNode != null) {
            StarTreeNode lastMatchedNode = null;
            for (long ordinal : convertedOrdinals) {
                lastMatchedNode = parentNode.getChildForDimensionValue(ordinal, lastMatchedNode, dimensionFilterMapper);
                if (lastMatchedNode != null) {
                    collector.collectStarTreeNode(lastMatchedNode);
                }
            }
        }
    }

    @Override
    public boolean matchDimValue(long ordinal, StarTreeValues starTreeValues) {
        requireBound();
        // Called once per remaining star-tree entry: no boxing, and no search for the common single value
        return sortedOrdinals.length == 1 ? sortedOrdinals[0] == ordinal : Arrays.binarySearch(sortedOrdinals, ordinal) >= 0;
    }

    private void requireBound() {
        if (convertedOrdinals == null) {
            throw new IllegalStateException("filter on [" + dimensionName + "] is not bound to a segment; use forSegment");
        }
    }

    public List<Object> getRawValues() {
        return rawValues;
    }

    @Override
    public String getDimensionName() {
        return dimensionName;
    }

}
