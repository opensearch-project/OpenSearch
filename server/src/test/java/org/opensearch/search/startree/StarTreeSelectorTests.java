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
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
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
 * Unit tests for {@link StarTreeSelector} and {@link StarTreeQueryContext#create(SearchContext, QueryBuilder)}.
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

    private static MetricAggregatorFactory mockMetricFactory(String field, MetricStat stat) {
        MetricAggregatorFactory metricFactory = mock(MetricAggregatorFactory.class);
        AggregatorFactories emptySub = mock(AggregatorFactories.class);
        when(emptySub.getFactories()).thenReturn(new AggregatorFactory[0]);
        when(metricFactory.getSubFactories()).thenReturn(emptySub);
        when(metricFactory.getField()).thenReturn(field);
        when(metricFactory.getMetricStat()).thenReturn(stat);
        return metricFactory;
    }

    private static MetricAggregatorFactory mockSumBytesFactory() {
        return mockMetricFactory("bytes", MetricStat.SUM);
    }

    private static TermsAggregatorFactory mockTermsFactory(String field, AggregatorFactory... subs) {
        TermsAggregatorFactory termsFactory = mock(TermsAggregatorFactory.class);
        AggregatorFactories subFactories = mock(AggregatorFactories.class);
        when(subFactories.getFactories()).thenReturn(subs);
        when(termsFactory.getSubFactories()).thenReturn(subFactories);
        when(termsFactory.getField()).thenReturn(field);
        return termsFactory;
    }

    private static DateHistogramAggregatorFactory createDateHistogramFactory(
        String field,
        Rounding.DateTimeUnit unit,
        AggregatorFactory... subs
    ) throws IOException {
        AggregatorFactories subFactories = mock(AggregatorFactories.class);
        when(subFactories.getFactories()).thenReturn(subs);
        AggregatorFactories.Builder subBuilder = mock(AggregatorFactories.Builder.class);
        when(subBuilder.build(any(), any())).thenReturn(subFactories);

        QueryShardContext qsc = mock(QueryShardContext.class);
        FieldContext fieldContext = mock(FieldContext.class);
        when(fieldContext.field()).thenReturn(field);
        ValuesSourceConfig dateConfig = mock(ValuesSourceConfig.class);
        when(dateConfig.fieldContext()).thenReturn(fieldContext);
        return new DateHistogramAggregatorFactory(
            "by_date",
            dateConfig,
            BucketOrder.key(true),
            false,
            0L,
            Rounding.builder(unit).build(),
            null,
            null,
            qsc,
            null,
            subBuilder,
            Collections.emptyMap()
        );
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
            new NumberFieldMapper.NumberFieldType("bytes", NumberFieldMapper.NumberType.LONG),
            "@timestamp",
            new DateFieldMapper.DateFieldType("@timestamp")
        );
    }

    public void testEmptyCompositeFieldSetReturnsNull() {
        SearchContext context = mockSearchContext(Collections.emptySet(), defaultFieldTypes(), mockSumBytesFactory());
        assertNull(StarTreeSelector.selectBest(context, new TermQueryBuilder("region", "us")));
        assertNull(StarTreeQueryContext.create(context, new TermQueryBuilder("region", "us")));
    }

    public void testNullAndEmptyAggregationsReturnNullWithoutNpe() {
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_a",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Null aggregations on SearchContext
        SearchContext nullAggsContext = mock(SearchContext.class);
        MapperService mapperService = mock(MapperService.class);
        when(nullAggsContext.mapperService()).thenReturn(mapperService);
        when(mapperService.getCompositeFieldTypes()).thenReturn(Set.of(treeA));
        when(nullAggsContext.aggregations()).thenReturn(null);
        assertNull(StarTreeSelector.selectBest(nullAggsContext, null));
        assertNull(StarTreeQueryContext.create(nullAggsContext, null));

        // Empty factories array
        SearchContext emptyFactoriesContext = mockSearchContext(Set.of(treeA), defaultFieldTypes());
        assertNull(StarTreeSelector.selectBest(emptyFactoriesContext, null));
        assertNull(StarTreeQueryContext.create(emptyFactoriesContext, null));
    }

    public void testAllCandidatesIncompatibleReturnsNull() {
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_a",
            List.of(new OrdinalDimension("region"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType treeB = starTree(
            "tree_b",
            List.of(new OrdinalDimension("service"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Unsupported query filter (field not in any star-tree)
        SearchContext ctx1 = mockSearchContext(new LinkedHashSet<>(List.of(treeA, treeB)), defaultFieldTypes(), mockSumBytesFactory());
        assertNull(StarTreeQueryContext.create(ctx1, new TermQueryBuilder("tenant", "acme")));

        // Unsupported query type (wildcard)
        SearchContext ctx2 = mockSearchContext(new LinkedHashSet<>(List.of(treeA, treeB)), defaultFieldTypes(), mockSumBytesFactory());
        assertNull(StarTreeQueryContext.create(ctx2, new WildcardQueryBuilder("region", "us*")));

        // Unsupported aggregation metric (MAX not in sumBytesMetric)
        SearchContext ctx3 = mockSearchContext(
            new LinkedHashSet<>(List.of(treeA, treeB)),
            defaultFieldTypes(),
            mockMetricFactory("bytes", MetricStat.MAX)
        );
        assertNull(StarTreeQueryContext.create(ctx3, new TermQueryBuilder("status", 200)));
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

        Set<CompositeMappedFieldType> trees = new LinkedHashSet<>(List.of(treeA, treeB));
        SearchContext context = mockSearchContext(trees, defaultFieldTypes(), mockSumBytesFactory());
        QueryBuilder query = new TermQueryBuilder("tenant", "acme");

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, query);
        assertNotNull(selected);
        assertEquals("tree_b", selected.fieldType().name());
        assertNotNull(selected.baseStarTreeFilter());
    }

    public void testPrefersEarlierFilterPrefixDepthIndependentOfInsertionOrder() {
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

        QueryBuilder query = new TermQueryBuilder("tenant", "acme");

        SearchContext forward = mockSearchContext(
            new LinkedHashSet<>(List.of(deepFilterTree, prefixFilterTree)),
            defaultFieldTypes(),
            mockSumBytesFactory()
        );
        SearchContext reversed = mockSearchContext(
            new LinkedHashSet<>(List.of(prefixFilterTree, deepFilterTree)),
            defaultFieldTypes(),
            mockSumBytesFactory()
        );

        StarTreeSelector.SelectedStarTree forwardSelected = StarTreeSelector.selectBest(forward, query);
        StarTreeSelector.SelectedStarTree reversedSelected = StarTreeSelector.selectBest(reversed, query);
        assertNotNull(forwardSelected);
        assertNotNull(reversedSelected);
        assertEquals("z_prefix_filter", forwardSelected.fieldType().name());
        assertEquals("z_prefix_filter", reversedSelected.fieldType().name());
    }

    public void testMultipleFilterDimensionsAtDifferentDepths() {
        // Tree A puts filtered dims (region, status) at levels 0 and 1 (max depth 1).
        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "tree_z_tight_prefix",
            List.of(new OrdinalDimension("region"), new NumericDimension("status"), new OrdinalDimension("tenant")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        // Tree B puts region at level 0 and status at level 2 (max depth 2).
        StarTreeMapper.StarTreeFieldType treeB = starTree(
            "tree_a_split_prefix",
            List.of(new OrdinalDimension("region"), new OrdinalDimension("tenant"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        BoolQueryBuilder multiFilter = new BoolQueryBuilder().filter(new TermQueryBuilder("region", "us"))
            .filter(new TermQueryBuilder("status", 200));

        SearchContext context = mockSearchContext(new LinkedHashSet<>(List.of(treeB, treeA)), defaultFieldTypes(), mockSumBytesFactory());
        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, multiFilter);
        assertNotNull(selected);
        assertEquals("tree_z_tight_prefix", selected.fieldType().name());
    }

    public void testDateDimensionSubDimensionDepthForFollowingNormalDimension() {
        // Tree A: @timestamp expands into 3 sub-dimensions (levels 0=minute, 1=hour, 2=day),
        // pushing "status" to flattened traversal level 3.
        DateDimension threeIntervals = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.HOUR_OF_DAY),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );
        StarTreeMapper.StarTreeFieldType dateFirstTree = starTree(
            "a_date_first",
            List.of(threeIntervals, new NumericDimension("status"), new OrdinalDimension("region")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Tree B: "region" is level 0, "status" is level 1 (shallower flattened depth than level 3).
        StarTreeMapper.StarTreeFieldType regionFirstTree = starTree(
            "z_region_first",
            List.of(new OrdinalDimension("region"), new NumericDimension("status"), threeIntervals),
            sumBytesMetric(),
            Collections.emptySet()
        );

        SearchContext context = mockSearchContext(
            new LinkedHashSet<>(List.of(dateFirstTree, regionFirstTree)),
            defaultFieldTypes(),
            mockSumBytesFactory()
        );
        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, new TermQueryBuilder("status", 200));
        assertNotNull(selected);
        assertEquals("z_region_first", selected.fieldType().name());
    }

    public void testDateDimensionSkipStarNodeOnParentPenalizesSubDimensionPrefix() {
        DateDimension twoIntervals = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );

        // Filtering on @timestamp with day-aligned bounds matches "@timestamp_day" (level 1),
        // leaving "@timestamp_minute" (level 0) unconstrained. Skipping star-node on parent "@timestamp"
        // forces fan-out across level 0.
        StarTreeMapper.StarTreeFieldType skipStarOnDate = starTree(
            "a_skip_star_date",
            List.of(twoIntervals, new NumericDimension("status")),
            sumBytesMetric(),
            Set.of("@timestamp")
        );
        StarTreeMapper.StarTreeFieldType withStarOnDate = starTree(
            "z_with_star_date",
            List.of(twoIntervals, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        RangeQueryBuilder dayRange = new RangeQueryBuilder("@timestamp").gte("2025-01-01T00:00:00Z").lt("2025-01-03T00:00:00Z");
        SearchContext context = mockSearchContext(
            new LinkedHashSet<>(List.of(skipStarOnDate, withStarOnDate)),
            defaultFieldTypes(),
            mockSumBytesFactory()
        );
        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, dayRange);
        assertNotNull(selected);
        assertEquals("z_with_star_date", selected.fieldType().name());
    }

    public void testDateDimensionSubDimensionFilterDepthComparison() {
        // Tree A has [hour, day] so day-aligned range matches "@timestamp_day" at level 1.
        DateDimension twoIntervals = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.HOUR_OF_DAY),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );
        // Tree B has [day] only so day-aligned range matches "@timestamp_day" at level 0.
        DateDimension dayOnly = new DateDimension(
            "@timestamp",
            List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
            DateFieldMapper.Resolution.MILLISECONDS
        );

        StarTreeMapper.StarTreeFieldType treeA = starTree(
            "a_two_intervals",
            List.of(twoIntervals, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType treeB = starTree(
            "z_day_only",
            List.of(dayOnly, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        RangeQueryBuilder dayRange = new RangeQueryBuilder("@timestamp").gte("2025-01-01T00:00:00Z").lt("2025-01-03T00:00:00Z");
        SearchContext context = mockSearchContext(new LinkedHashSet<>(List.of(treeA, treeB)), defaultFieldTypes(), mockSumBytesFactory());
        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, dayRange);
        assertNotNull(selected);
        assertEquals("z_day_only", selected.fieldType().name());
    }

    public void testPenalizesSkippedStarNodeOverShallowerFilterPrefix() {
        // Tree A has filter "status" at level 1, but skips star-node on level 0 ("region") -> fan-out penalty.
        StarTreeMapper.StarTreeFieldType shallowWithSkipStar = starTree(
            "a_shallow_skip",
            List.of(new OrdinalDimension("region"), new NumericDimension("status"), new OrdinalDimension("tenant")),
            sumBytesMetric(),
            Set.of("region")
        );
        // Tree B has filter "status" at level 2, with star-nodes available on levels 0 and 1.
        StarTreeMapper.StarTreeFieldType deeperWithStarNodes = starTree(
            "z_deeper_with_stars",
            List.of(new OrdinalDimension("region"), new OrdinalDimension("tenant"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        SearchContext context = mockSearchContext(
            new LinkedHashSet<>(List.of(shallowWithSkipStar, deeperWithStarNodes)),
            defaultFieldTypes(),
            mockSumBytesFactory()
        );
        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, new TermQueryBuilder("status", 200));
        assertNotNull(selected);
        assertEquals("z_deeper_with_stars", selected.fieldType().name());
    }

    public void testDateHistogramIntervalFitAndIncompatibleCoarserOnlyRejected() throws IOException {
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
        DateDimension tooCoarseForHour = new DateDimension(
            "@timestamp",
            List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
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
        StarTreeMapper.StarTreeFieldType tooCoarseTree = starTree(
            "0_too_coarse",
            List.of(tooCoarseForHour, new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        // Requesting DAY histogram: coarseTree has exact DAY match (0 gap) vs fineTree (minute -> day gap).
        DateHistogramAggregatorFactory dayHist = createDateHistogramFactory(
            "@timestamp",
            Rounding.DateTimeUnit.DAY_OF_MONTH,
            mockSumBytesFactory()
        );
        SearchContext dayCtx = mockSearchContext(new LinkedHashSet<>(List.of(fineTree, coarseTree)), defaultFieldTypes(), dayHist);
        StarTreeSelector.SelectedStarTree daySelected = StarTreeSelector.selectBest(dayCtx, null);
        assertNotNull(daySelected);
        assertEquals("z_coarse_tree", daySelected.fieldType().name());

        // Requesting HOUR histogram when only DAY-only tree exists -> incompatible, returns null.
        DateHistogramAggregatorFactory hourHist = createDateHistogramFactory(
            "@timestamp",
            Rounding.DateTimeUnit.HOUR_OF_DAY,
            mockSumBytesFactory()
        );
        SearchContext hourCtx = mockSearchContext(new LinkedHashSet<>(List.of(tooCoarseTree)), defaultFieldTypes(), hourHist);
        assertNull(StarTreeSelector.selectBest(hourCtx, null));
    }

    public void testNestedAggregationAlignmentAndCompactness() {
        StarTreeMapper.StarTreeFieldType deepAggTree = starTree(
            "a_deep_agg",
            List.of(
                new OrdinalDimension("region"),
                new NumericDimension("status"),
                new OrdinalDimension("tenant"),
                new OrdinalDimension("service")
            ),
            sumBytesMetric(),
            Collections.emptySet()
        );
        StarTreeMapper.StarTreeFieldType alignedAggTree = starTree(
            "z_aligned_agg",
            List.of(new OrdinalDimension("service"), new OrdinalDimension("tenant"), new NumericDimension("status")),
            sumBytesMetric(),
            Collections.emptySet()
        );

        TermsAggregatorFactory nestedTerms = mockTermsFactory("service", mockTermsFactory("tenant", mockSumBytesFactory()));
        SearchContext context = mockSearchContext(
            new LinkedHashSet<>(List.of(deepAggTree, alignedAggTree)),
            defaultFieldTypes(),
            nestedTerms
        );

        StarTreeSelector.SelectedStarTree selected = StarTreeSelector.selectBest(context, null);
        assertNotNull(selected);
        assertEquals("z_aligned_agg", selected.fieldType().name());
    }

    public void testDeterministicTieBreakingByNameInBothOrders() {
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

        QueryBuilder query = new TermQueryBuilder("region", "us");

        SearchContext zFirst = mockSearchContext(new LinkedHashSet<>(List.of(treeZ, treeA)), defaultFieldTypes(), mockSumBytesFactory());
        SearchContext aFirst = mockSearchContext(new LinkedHashSet<>(List.of(treeA, treeZ)), defaultFieldTypes(), mockSumBytesFactory());

        StarTreeSelector.SelectedStarTree selectedZFirst = StarTreeSelector.selectBest(zFirst, query);
        StarTreeSelector.SelectedStarTree selectedAFirst = StarTreeSelector.selectBest(aFirst, query);
        assertNotNull(selectedZFirst);
        assertNotNull(selectedAFirst);
        assertEquals("tree_a", selectedZFirst.fieldType().name());
        assertEquals("tree_a", selectedAFirst.fieldType().name());
        assertEquals(selectedZFirst.cost(), selectedAFirst.cost());
    }
}
