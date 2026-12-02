/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.opensearch.common.Rounding;
import org.opensearch.index.compositeindex.datacube.DateDimension;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.Metric;
import org.opensearch.index.compositeindex.datacube.MetricStat;
import org.opensearch.index.compositeindex.datacube.NumericDimension;
import org.opensearch.index.compositeindex.datacube.OrdinalDimension;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeField;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeFieldConfiguration;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitAdapter;
import org.opensearch.index.mapper.CompositeMappedFieldType;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.NumberFieldMapper;
import org.opensearch.index.mapper.StarTreeMapper;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.AggregatorFactory;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.SearchContextAggregations;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregatorFactory;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregatorFactory;
import org.opensearch.search.aggregations.metrics.MetricAggregatorFactory;
import org.opensearch.search.aggregations.support.FieldContext;
import org.opensearch.search.aggregations.support.ValuesSourceConfig;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link StarTreeSelector} cost-based multi-star-tree selection.
 */
public class StarTreeSelectorTests extends OpenSearchTestCase {

    private static StarTreeMapper.StarTreeFieldType starTree(
        String name,
        List<Dimension> dims,
        List<Metric> metrics,
        Set<String> skipStarDims
    ) {
        StarTreeFieldConfiguration cfg = new StarTreeFieldConfiguration(
            10_000,
            skipStarDims,
            StarTreeFieldConfiguration.StarTreeBuildMode.OFF_HEAP
        );
        return new StarTreeMapper.StarTreeFieldType(name, new StarTreeField(name, dims, metrics, cfg));
    }

    private static List<Metric> sumBytesMetric() {
        return List.of(new Metric("bytes", List.of(MetricStat.SUM, MetricStat.VALUE_COUNT)));
    }

    private static SearchContext mockSearchContext(
        Set<CompositeMappedFieldType> compositeFieldTypes,
        Map<String, MappedFieldType> fieldTypes,
        AggregatorFactory... topLevelFactories
    ) {
        SearchContext context = mock(SearchContext.class);
        MapperService mapperService = mock(MapperService.class);
        when(context.mapperService()).thenReturn(mapperService);
        when(mapperService.getCompositeFieldTypes()).thenReturn(compositeFieldTypes);
        for (Map.Entry<String, MappedFieldType> entry : fieldTypes.entrySet()) {
            when(mapperService.fieldType(entry.getKey())).thenReturn(entry.getValue());
        }

        AggregatorFactories factories = mock(AggregatorFactories.class);
        when(factories.getFactories()).thenReturn(topLevelFactories);
        SearchContextAggregations aggs = mock(SearchContextAggregations.class);
        when(aggs.factories()).thenReturn(factories);
        when(context.aggregations()).thenReturn(aggs);
        return context;
    }

    private static MetricAggregatorFactory mockSumBytesFactory() {
        MetricAggregatorFactory metricFactory = mock(MetricAggregatorFactory.class);
        AggregatorFactories emptySub = mock(AggregatorFactories.class);
        when(emptySub.getFactories()).thenReturn(new AggregatorFactory[0]);
        when(metricFactory.getSubFactories()).thenReturn(emptySub);
        when(metricFactory.getField()).thenReturn("bytes");
        when(metricFactory.getMetricStat()).thenReturn(MetricStat.SUM);
        return metricFactory;
    }

    private static Map<String, MappedFieldType> defaultFieldTypes() {
        return Map.of(
            "region",
            new KeywordFieldMapper.KeywordFieldType("region"),
            "tenant",
            new KeywordFieldMapper.KeywordFieldType("tenant"),
            "service",
            new KeywordFieldMapper.KeywordFieldType("service"),
            "status",
            new NumberFieldMapper.NumberFieldType("status", NumberFieldMapper.NumberType.INTEGER),
            "bytes",
            new NumberFieldMapper.NumberFieldType("bytes", NumberFieldMapper.NumberType.LONG)
        );
    }

    public void testSelectsCompatibleStarTreeWhenFirstIsIncompatible() {
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_a",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType treeB = starTree(
            "tree_b",
            List.of(new OrdinalDimension("tenant"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Place incompatible tree_a first in iteration order.
        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(treeA, treeB));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder query = new TermQueryBuilder("tenant", "acme");

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, query);
        assertNotNull(selected);
        assertEquals("tree_b", selected.fieldType().name());
    }

    public void testPrefersEarlierFilterPrefixDepth() {
        StarTreeMapper.StarTreeFieldType deepFilterTree = starTree(
            "a_deep_filter",
            List.of(new OrdinalDimension("region"), new NumericDimension("status"), new OrdinalDimension("tenant")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType prefixFilterTree = starTree(
            "z_prefix_filter",
            List.of(new OrdinalDimension("tenant"), new NumericDimension("status"), new OrdinalDimension("region")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(deepFilterTree, prefixFilterTree));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder query = new TermQueryBuilder("tenant", "acme");

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, query);
        assertNotNull(selected);
        assertEquals("z_prefix_filter", selected.fieldType().name());
    }

    public void testPenalizesSkippedStarNodeInUnfilteredPrefix() {
        StarTreeMapper.StarTreeFieldType skipStarTree = starTree(
            "a_skip_star",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Set.of("region")
        );
        StarTreeMapper.StarTreeFieldType withStarTree = starTree(
            "z_with_star",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(skipStarTree, withStarTree));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder query = new TermQueryBuilder("status", 200);

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, query);
        assertNotNull(selected);
        assertEquals("z_with_star", selected.fieldType().name());
    }

    public void testPrefersBetterDateHistogramIntervalFit() throws IOException {
        DateDimension fineOnly = new DateDimension(
            "@timestamp",
            List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR)),
            DateFieldMapper.Resolution.MILLISECONDS
        );
        DateDimension coarseMatch = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );

        StarTreeMapper.StarTreeFieldType fineTree = starTree(
            "a_fine_tree",
            List.of(fineOnly, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType coarseTree = starTree(
            "z_coarse_tree",
            List.of(coarseMatch, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        MetricAggregatorFactory sumBytes = mockSumBytesFactory();
        AggregatorFactories subFactories = mock(AggregatorFactories.class);
        when(subFactories.getFactories()).thenReturn(new AggregatorFactory[] { sumBytes });
        AggregatorFactories.Builder subBuilder = mock(AggregatorFactories.Builder.class);
        when(subBuilder.build(any(), any())).thenReturn(subFactories);

        QueryShardContext qsc = mock(QueryShardContext.class);
        FieldContext fieldContext = mock(FieldContext.class);
        when(fieldContext.field()).thenReturn("@timestamp");
        ValuesSourceConfig dateConfig = mock(ValuesSourceConfig.class);
        when(dateConfig.fieldContext()).thenReturn(fieldContext);
        DateHistogramAggregatorFactory dateHistFactory = new DateHistogramAggregatorFactory(
            "by_day",
            dateConfig,
            BucketOrder.key(true),
            false,
            0L,
            Rounding.builder(Rounding.DateTimeUnit.DAY_OF_MONTH).build(),
            null,
            null,
            qsc,
            null,
            subBuilder,
            Collections.emptyMap()
        );

        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(fineTree, coarseTree));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), dateHistFactory);

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, null);
        assertNotNull(selected);
        assertEquals("z_coarse_tree", selected.fieldType().name());
    }

    public void testPrefersAggregationDimensionAlignmentAndCompactness() {
        StarTreeMapper.StarTreeFieldType deepAggTree = starTree(
            "a_deep_agg",
            List.of(new OrdinalDimension("region"), new NumericDimension("status"), new OrdinalDimension("service")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType alignedAggTree = starTree(
            "z_aligned_agg",
            List.of(new OrdinalDimension("service"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        MetricAggregatorFactory sumBytes = mockSumBytesFactory();
        TermsAggregatorFactory termsFactory = mock(TermsAggregatorFactory.class);
        AggregatorFactories subFactories = mock(AggregatorFactories.class);
        when(subFactories.getFactories()).thenReturn(new AggregatorFactory[] { sumBytes });
        when(termsFactory.getSubFactories()).thenReturn(subFactories);
        when(termsFactory.getField()).thenReturn("service");

        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(deepAggTree, alignedAggTree));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), termsFactory);

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, null);
        assertNotNull(selected);
        assertEquals("z_aligned_agg", selected.fieldType().name());
    }

    public void testDeterministicTieBreakingByName() {
        StarTreeMapper.StarTreeFieldType treeZ = starTree(
            "tree_z",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_a",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Even when tree_z comes first in iteration order, tree_a wins deterministically.
        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(treeZ, treeA));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder query = new TermQueryBuilder("region", "us");

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, query);
        assertNotNull(selected);
        assertEquals("tree_a", selected.fieldType().name());
    }

    public void testReturnsNullWhenNoStarTreeMatches() {
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_a",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(treeA));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder unsupportedQuery = new TermQueryBuilder("tenant", "acme");

        assertNull(StarTreeSelector.selectBest(context, unsupportedQuery));
    }
}
