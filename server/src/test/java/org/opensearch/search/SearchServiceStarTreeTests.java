/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search;

import org.apache.lucene.util.FixedBitSet;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.admin.indices.create.CreateIndexRequestBuilder;
import org.opensearch.action.bulk.BulkRequestBuilder;
import org.opensearch.action.index.IndexRequestBuilder;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.Rounding;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.Strings;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.IndexService;
import org.opensearch.index.compositeindex.CompositeIndexSettings;
import org.opensearch.index.compositeindex.datacube.DateDimension;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.Metric;
import org.opensearch.index.compositeindex.datacube.MetricStat;
import org.opensearch.index.compositeindex.datacube.NumericDimension;
import org.opensearch.index.compositeindex.datacube.OrdinalDimension;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeField;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeFieldConfiguration;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeIndexSettings;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitAdapter;
import org.opensearch.index.engine.Segment;
import org.opensearch.index.mapper.CompositeDataCubeFieldType;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.StarTreeMapper;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.indices.IndicesService;
import org.opensearch.plugins.Plugin;
import org.opensearch.script.MockScriptEngine;
import org.opensearch.script.MockScriptPlugin;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.search.aggregations.AbstractAggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregator;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.AggregatorFactory;
import org.opensearch.search.aggregations.SearchContextAggregations;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.MultiTermsAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MedianAbsoluteDeviationAggregationBuilder;
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.opensearch.search.aggregations.startree.DateHistogramAggregatorTests;
import org.opensearch.search.aggregations.startree.NumericTermsAggregatorTests;
import org.opensearch.search.aggregations.startree.StarTreeFilterTests;
import org.opensearch.search.aggregations.support.MultiTermsValuesSourceConfig;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.ReaderContext;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.search.startree.StarTreeQueryContext;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.opensearch.search.aggregations.AggregationBuilders.count;
import static org.opensearch.search.aggregations.AggregationBuilders.dateHistogram;
import static org.opensearch.search.aggregations.AggregationBuilders.max;
import static org.opensearch.search.aggregations.AggregationBuilders.medianAbsoluteDeviation;
import static org.opensearch.search.aggregations.AggregationBuilders.min;
import static org.opensearch.search.aggregations.AggregationBuilders.multiTerms;
import static org.opensearch.search.aggregations.AggregationBuilders.range;
import static org.opensearch.search.aggregations.AggregationBuilders.sum;
import static org.opensearch.search.aggregations.AggregationBuilders.terms;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for validating query shapes which can be resolved using star-tree index
 * For valid resolvable (with star-tree) cases, StarTreeQueryContext is created and populated with the SearchContext
 * For non-resolvable (with star-tree) cases, StarTreeQueryContext is null
 */
public class SearchServiceStarTreeTests extends OpenSearchSingleNodeTestCase {

    private static final String FIELD_NAME = "status";
    private static final String TIMESTAMP_FIELD = "@timestamp";
    private static final String STATUS = "status";
    private static final String SIZE = "size";
    private static final String DATE_SCRIPT = "date_script";

    /**
     * Provides a script, so that a date_histogram on a script can be parsed.
     */
    public static class DateScriptPlugin extends MockScriptPlugin {
        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            return Map.of(DATE_SCRIPT, params -> 0L);
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(DateScriptPlugin.class);
    }

    Settings starStreeEnabledIndexSettings = Settings.builder()
        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
        .put(StarTreeIndexSettings.IS_COMPOSITE_INDEX_SETTING.getKey(), true)
        .put(IndexMetadata.INDEX_APPEND_ONLY_ENABLED_SETTING.getKey(), true)
        .build();

    /**
     * Test query parsing for non-nested metric aggregations, with/without numeric term query
     */
    public void testQueryParsingForMetricAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(
                StarTreeFilterTests.getExpandedMapping(
                    1,
                    false,
                    StarTreeFilterTests.DIMENSION_TYPE_MAP,
                    StarTreeFilterTests.METRIC_TYPE_MAP
                )
            );
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        // Case 1: No query or aggregations, should not use star tree
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 2: MatchAllQuery present but no aggregations, should not use star tree
        sourceBuilder = new SearchSourceBuilder().query(new MatchAllQueryBuilder());
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 3: MatchAllQuery and aggregations present, should use star tree
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(AggregationBuilders.max("test").field("field"));
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree",
                -1,
                List.of(new NumericDimension(STATUS)),
                List.of(new Metric("field", List.of(MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 4: MatchAllQuery and metric aggregations present, but postFilter specified, should not use star tree
        sourceBuilder = new SearchSourceBuilder().size(0)
            .query(new MatchAllQueryBuilder())
            .aggregation(max("test").field("field"))
            .postFilter(new MatchAllQueryBuilder());
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 4b: MatchAllQuery and metric aggregations present, but the request goes through a filtered alias,
        // should not use star tree because the precomputed values do not apply the alias filter
        ShardSearchRequest aliasRequest = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(new TermQueryBuilder("sndv", 1), "filtered"),
            1.0f,
            -1,
            null,
            null
        );
        sourceBuilder = new SearchSourceBuilder().size(0).query(new MatchAllQueryBuilder()).aggregation(max("test").field("field"));
        assertStarTreeContext(aliasRequest, sourceBuilder, null, -1);

        // Case 5: TermQuery and single aggregation, should use star tree, but not initialize query cache
        baseQuery = new TermQueryBuilder("sndv", 1);
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(AggregationBuilders.max("test").field("field"));
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree",
                -1,
                List.of(new OrdinalDimension("sndv")),
                List.of(new Metric("field", List.of(MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 6: TermQuery and multiple aggregations present, should use star tree & initialize cache
        baseQuery = new TermQueryBuilder("sndv", 1);
        sourceBuilder = new SearchSourceBuilder().size(0)
            .query(baseQuery)
            .aggregation(AggregationBuilders.max("test").field("field"))
            .aggregation(AggregationBuilders.sum("test2").field("field"));
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree",
                -1,
                List.of(new OrdinalDimension("sndv")),
                List.of(new Metric("field", List.of(MetricStat.MAX, MetricStat.SUM))),
                baseQuery,
                sourceBuilder,
                true
            ),
            0
        );

        // Case 7: No query, metric aggregations present, should use star tree
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.max("test").field("field"));
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree",
                -1,
                List.of(new OrdinalDimension("sndv")),
                List.of(new Metric("field", List.of(MetricStat.MAX))),
                null,
                sourceBuilder,
                true
            ),
            -1
        );

        setStarTreeIndexSetting(null);
        searchContext.close();
    }

    public void testStarTreeNestedAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .put(StarTreeIndexSettings.IS_COMPOSITE_INDEX_SETTING.getKey(), true)
            .put(IndexMetadata.INDEX_APPEND_ONLY_ENABLED_SETTING.getKey(), true)
            .build();
        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(settings)
            .setMapping(NumericTermsAggregatorTests.getExpandedMapping(1, false));

        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        List<Supplier<ValuesSourceAggregationBuilder<?>>> aggregationSuppliers = getAggregationSuppliers();

        ValuesSourceAggregationBuilder<?>[] aggBuilders = {
            sum("_sum").field(FIELD_NAME),
            max("_max").field(FIELD_NAME),
            min("_min").field(FIELD_NAME),
            count("_count").field(FIELD_NAME), };

        // 3-LEVELS [BUCKET -> BUCKET -> METRIC]
        for (Supplier<ValuesSourceAggregationBuilder<?>> firstSupplier : aggregationSuppliers) {
            for (Supplier<ValuesSourceAggregationBuilder<?>> secondSupplier : aggregationSuppliers) {
                for (ValuesSourceAggregationBuilder<?> metricAgg : aggBuilders) {

                    ValuesSourceAggregationBuilder<?> secondBucket = secondSupplier.get().subAggregation(metricAgg);
                    ValuesSourceAggregationBuilder<?> firstBucket = firstSupplier.get().subAggregation(secondBucket);

                    SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0)
                        .query(new MatchAllQueryBuilder())
                        .aggregation(firstBucket);

                    MetricStat stat = getMetricStatFromAgg(metricAgg);
                    List<Metric> metrics = List.of(new Metric(FIELD_NAME, List.of(stat)));

                    assertStarTreeContext(
                        request,
                        sourceBuilder,
                        getStarTreeQueryContext(
                            searchContext,
                            starTreeFieldConfiguration,
                            "startree1",
                            -1,
                            getDimensions(aggregationSuppliers.indexOf(firstSupplier), aggregationSuppliers.indexOf(secondSupplier)),
                            metrics,
                            new MatchAllQueryBuilder(),
                            sourceBuilder,
                            true
                        ),
                        -1
                    );
                }
            }
        }

        // 4-LEVELS [BUCKET -> BUCKET -> BUCKET -> METRIC]
        for (Supplier<ValuesSourceAggregationBuilder<?>> firstSupplier : aggregationSuppliers) {
            for (Supplier<ValuesSourceAggregationBuilder<?>> secondSupplier : aggregationSuppliers) {
                for (Supplier<ValuesSourceAggregationBuilder<?>> thirdSupplier : aggregationSuppliers) {
                    for (ValuesSourceAggregationBuilder<?> metricAgg : aggBuilders) {

                        ValuesSourceAggregationBuilder<?> thirdBucket = thirdSupplier.get().subAggregation(metricAgg);
                        ValuesSourceAggregationBuilder<?> secondBucket = secondSupplier.get().subAggregation(thirdBucket);
                        ValuesSourceAggregationBuilder<?> firstBucket = firstSupplier.get().subAggregation(secondBucket);

                        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0)
                            .query(new MatchAllQueryBuilder())
                            .aggregation(firstBucket);

                        MetricStat stat = getMetricStatFromAgg(metricAgg);
                        List<Metric> metrics = List.of(new Metric(FIELD_NAME, List.of(stat)));

                        assertStarTreeContext(
                            request,
                            sourceBuilder,
                            getStarTreeQueryContext(
                                searchContext,
                                starTreeFieldConfiguration,
                                "startree1",
                                -1,
                                getDimensions(
                                    aggregationSuppliers.indexOf(firstSupplier),
                                    aggregationSuppliers.indexOf(secondSupplier),
                                    aggregationSuppliers.indexOf(thirdSupplier)
                                ),
                                metrics,
                                new MatchAllQueryBuilder(),
                                sourceBuilder,
                                true
                            ),
                            -1
                        );
                    }
                }
            }
        }

        setStarTreeIndexSetting(null);
    }

    /**
     * Test query parsing for date histogram aggregations, with/without numeric term query
     */
    public void testQueryParsingForDateHistogramAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(DateHistogramAggregatorTests.getExpandedMapping(1, false));
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );

        MaxAggregationBuilder maxAggNoSub = max("max").field(STATUS);
        MaxAggregationBuilder sumAggNoSub = max("sum").field(STATUS);
        SumAggregationBuilder sumAggSub = sum("sum").field(STATUS).subAggregation(maxAggNoSub);
        MedianAbsoluteDeviationAggregationBuilder medianAgg = medianAbsoluteDeviation("median").field(STATUS);

        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        // Case 1: No query or aggregations, should not use star tree
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 2: MatchAllQuery present but no aggregations, should not use star tree
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().query(baseQuery);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 3: MatchAllQuery and non-nested metric aggregations is nested within date-histogram aggregation, should use star tree
        DateHistogramAggregationBuilder dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(dateHistogramAggregationBuilder);

        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(
                    new DateDimension(
                        TIMESTAMP_FIELD,
                        List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
                        DateFieldMapper.Resolution.MILLISECONDS
                    ),
                    new NumericDimension(STATUS)
                ),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 4: MatchAllQuery and nested-metric aggregations is nested within date-histogram aggregation, should not use star tree
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(sumAggSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 5: MatchAllQuery and non-startree supported aggregation nested within date-histogram aggregation, should not use star tree
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(medianAgg);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 6: NumericTermQuery and date-histogram aggregation present, should use star tree
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAggNoSub);
        baseQuery = new TermQueryBuilder(STATUS, 1L);
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(
                    new DateDimension(
                        TIMESTAMP_FIELD,
                        List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
                        DateFieldMapper.Resolution.MILLISECONDS
                    ),
                    new NumericDimension(STATUS)
                ),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 7: Date histogram with non calendar interval: rounding is null for DateHistogramFactory - cannot use star-tree
        dateHistogramAggregationBuilder = dateHistogram("non_cal").field(TIMESTAMP_FIELD)
            .fixedInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 8: Date histogram with no metric aggregation - does not use star-tree
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD).calendarInterval(DateHistogramInterval.DAY);
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 9: Date histogram with no valid time interval to resolve aggregation - should not use star-tree
        dateHistogramAggregationBuilder = dateHistogram("by_sec").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.SECOND)
            .subAggregation(maxAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 10: Date histogram nested with multiple non-nested metric aggregations - should use star-tree
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAggNoSub)
            .subAggregation(sumAggNoSub);
        baseQuery = null;
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(
                    new DateDimension(
                        TIMESTAMP_FIELD,
                        List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
                        DateFieldMapper.Resolution.MILLISECONDS
                    ),
                    new NumericDimension(STATUS)
                ),
                List.of(
                    new Metric(TIMESTAMP_FIELD, List.of(MetricStat.SUM, MetricStat.MAX)),
                    new Metric(STATUS, List.of(MetricStat.MAX, MetricStat.SUM))
                ),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 11: Date histogram with a "missing" default - the star-tree has no such values, so it cannot be used
        dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .missing("2024-01-01")
            .subAggregation(maxAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 12: Date histogram on a script - the star-tree has no such values, so it cannot be used
        dateHistogramAggregationBuilder = dateHistogram("by_day").script(
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, DATE_SCRIPT, Collections.emptyMap())
        ).calendarInterval(DateHistogramInterval.DAY).subAggregation(maxAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        setStarTreeIndexSetting(null);
    }

    /**
     * A date histogram on a date field that is not the star-tree's date dimension must not use the star-tree.
     */
    public void testDateHistogramOnAnotherDateFieldDoesNotUseStarTree() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(DateHistogramAggregatorTests.getExpandedMapping(1, false, List.of("other_date")));
        createIndex("test", builder);
        client().admin()
            .indices()
            .preparePutMapping("test")
            .setSource(
                "{\"properties\":{\"timestamp_alias\":{\"type\":\"alias\",\"path\":\"" + TIMESTAMP_FIELD + "\"}}}",
                MediaTypeRegistry.JSON
            )
            .get();

        IndexService indexService = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );

        MaxAggregationBuilder maxAgg = max("max").field(STATUS);

        // A date field that is not the star-tree's date dimension
        DateHistogramAggregationBuilder otherField = dateHistogram("by_day").field("other_date")
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAgg);
        assertStarTreeContext(request, new SearchSourceBuilder().size(0).aggregation(otherField), null, -1);

        // The star-tree's own date dimension is still used
        DateHistogramAggregationBuilder dimensionField = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAgg);
        assertStarTreeContextPresent(request, new SearchSourceBuilder().size(0).aggregation(dimensionField));

        // So is a field alias of the date dimension, which resolves to the dimension's field
        DateHistogramAggregationBuilder aliasField = dateHistogram("by_day").field("timestamp_alias")
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAgg);
        assertStarTreeContextPresent(request, new SearchSourceBuilder().size(0).aggregation(aliasField));

        setStarTreeIndexSetting(null);
    }

    private void assertStarTreeContextPresent(ShardSearchRequest request, SearchSourceBuilder sourceBuilder) throws IOException {
        request.source(sourceBuilder);
        SearchService searchService = getInstanceFromNode(SearchService.class);
        try (ReaderContext reader = searchService.createOrGetReaderContext(request, false)) {
            SearchContext context = searchService.createContext(reader, request, null, true);
            assertNotNull(context.getQueryShardContext().getStarTreeQueryContext());
            searchService.doStop();
        }
    }

    public void testCacheCreationInStarTreeQueryContext() throws IOException {
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );
        CompositeDataCubeFieldType compositeDataCubeFieldType = new StarTreeMapper.StarTreeFieldType(
            "star_tree",
            new StarTreeField(
                "star_tree",
                List.of(new OrdinalDimension("field")),
                List.of(new Metric("metricField", List.of(MetricStat.SUM, MetricStat.MAX))),
                starTreeFieldConfiguration
            )
        );

        QueryBuilder baseQuery = new MatchAllQueryBuilder();
        SearchContext searchContext = mock(SearchContext.class);
        MapperService mapperService = mock(MapperService.class);
        IndexShard indexShard = mock(IndexShard.class);
        Segment segment = mock(Segment.class);
        SearchContextAggregations searchContextAggregations = mock(SearchContextAggregations.class);
        AggregatorFactories aggregatorFactories = mock(AggregatorFactories.class);

        when(mapperService.getCompositeFieldTypes()).thenReturn(Set.of(compositeDataCubeFieldType));
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(indexShard.segments(false)).thenReturn(List.of(segment, segment));
        when(searchContext.aggregations()).thenReturn(searchContextAggregations);
        when(searchContextAggregations.factories()).thenReturn(aggregatorFactories);

        org.opensearch.search.aggregations.metrics.MetricAggregatorFactory validAgg1 = mock(
            org.opensearch.search.aggregations.metrics.MetricAggregatorFactory.class
        );
        org.opensearch.search.aggregations.metrics.MetricAggregatorFactory validAgg2 = mock(
            org.opensearch.search.aggregations.metrics.MetricAggregatorFactory.class
        );
        AggregatorFactories emptySub = mock(AggregatorFactories.class);
        when(emptySub.getFactories()).thenReturn(new AggregatorFactory[0]);
        when(validAgg1.getSubFactories()).thenReturn(emptySub);
        when(validAgg1.getField()).thenReturn("metricField");
        when(validAgg1.getMetricStat()).thenReturn(MetricStat.SUM);
        when(validAgg2.getSubFactories()).thenReturn(emptySub);
        when(validAgg2.getField()).thenReturn("metricField");
        when(validAgg2.getMetricStat()).thenReturn(MetricStat.MAX);

        when(aggregatorFactories.getFactories()).thenReturn(new AggregatorFactory[] { validAgg1, validAgg2 });
        StarTreeQueryContext starTreeQueryContext = StarTreeQueryContext.create(searchContext, baseQuery);
        assertNotNull(starTreeQueryContext);
        assertEquals(2, starTreeQueryContext.getAllCachedValues().length);

        // Single aggregation does not allocate per-segment cache; null/out-of-bounds setters are ignored.
        when(aggregatorFactories.getFactories()).thenReturn(new AggregatorFactory[] { validAgg1 });
        starTreeQueryContext = StarTreeQueryContext.create(searchContext, baseQuery);
        assertNotNull(starTreeQueryContext);
        starTreeQueryContext.maybeSetCachedNodeIdsForSegment(-1, null);
        assertNull(starTreeQueryContext.getAllCachedValues());
        assertNull(starTreeQueryContext.maybeGetCachedNodeIdsForSegment(0));

        // Empty or incompatible aggregations return null rather than falling back arbitrarily.
        when(aggregatorFactories.getFactories()).thenReturn(new AggregatorFactory[] {});
        assertNull(StarTreeQueryContext.create(searchContext, baseQuery));
        when(aggregatorFactories.getFactories()).thenReturn(new AggregatorFactory[] { null, null });
        assertNull(StarTreeQueryContext.create(searchContext, baseQuery));

        // Assert correct cached value is returned for multiple aggregations.
        when(aggregatorFactories.getFactories()).thenReturn(new AggregatorFactory[] { validAgg1, validAgg2 });
        starTreeQueryContext = StarTreeQueryContext.create(searchContext, baseQuery);
        assertNotNull(starTreeQueryContext);
        FixedBitSet cachedValues = new FixedBitSet(22);
        starTreeQueryContext.maybeSetCachedNodeIdsForSegment(0, cachedValues);
        assertEquals(2, starTreeQueryContext.getAllCachedValues().length);
        assertEquals(22, starTreeQueryContext.maybeGetCachedNodeIdsForSegment(0).length());

        starTreeQueryContext = new StarTreeQueryContext(compositeDataCubeFieldType, new MatchAllQueryBuilder(), 2);
        assertEquals(2, starTreeQueryContext.getAllCachedValues().length);

        mapperService.close();
    }

    /**
     * Test query parsing for date histogram aggregations on star-tree index when @timestamp field does not exist
     */
    public void testInvalidQueryParsingForDateHistogramAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(
                StarTreeFilterTests.getExpandedMapping(
                    1,
                    false,
                    StarTreeFilterTests.DIMENSION_TYPE_MAP,
                    StarTreeFilterTests.METRIC_TYPE_MAP
                )
            );
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );

        MaxAggregationBuilder maxAggNoSub = max("max").field(STATUS);
        DateHistogramAggregationBuilder dateHistogramAggregationBuilder = dateHistogram("by_day").field(TIMESTAMP_FIELD)
            .calendarInterval(DateHistogramInterval.DAY)
            .subAggregation(maxAggNoSub);
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0)
            .query(new MatchAllQueryBuilder())
            .aggregation(dateHistogramAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        setStarTreeIndexSetting(null);
    }

    /**
     * Test query parsing for bucket aggregations, with/without numeric term query
     */
    public void testQueryParsingForBucketAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(NumericTermsAggregatorTests.getExpandedMapping(1, false));
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );
        String KEYWORD_FIELD = "clientip";
        String NUMERIC_FIELD = "size";

        MaxAggregationBuilder maxAggNoSub = max("max").field(STATUS);
        MaxAggregationBuilder sumAggNoSub = max("sum").field(STATUS);
        SumAggregationBuilder sumAggSub = sum("sum").field(STATUS).subAggregation(maxAggNoSub);
        MedianAbsoluteDeviationAggregationBuilder medianAgg = medianAbsoluteDeviation("median").field(STATUS);

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        // Case 1: MatchAllQuery and non-nested metric aggregations is nested within keyword term aggregation, should use star tree
        TermsAggregationBuilder termsAggregationBuilder = terms("term").field(KEYWORD_FIELD).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(termsAggregationBuilder);

        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 2: MatchAllQuery and non-nested metric aggregations is nested within numeric term aggregation, should use star tree
        termsAggregationBuilder = terms("term").field(NUMERIC_FIELD).subAggregation(maxAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new MatchAllQueryBuilder()).aggregation(termsAggregationBuilder);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 3: NumericTermsQuery and non-nested metric aggregations is nested within keyword term aggregation, should use star tree
        termsAggregationBuilder = terms("term").field(KEYWORD_FIELD).subAggregation(maxAggNoSub);
        baseQuery = new TermQueryBuilder(STATUS, 1);
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(termsAggregationBuilder);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD), new NumericDimension(STATUS)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 4: NumericTermsQuery and multiple non-nested metric aggregations is within numeric term aggregation, should use star tree
        termsAggregationBuilder = terms("term").field(NUMERIC_FIELD).subAggregation(maxAggNoSub).subAggregation(sumAggNoSub);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new TermQueryBuilder(STATUS, 1)).aggregation(termsAggregationBuilder);

        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD), new NumericDimension(STATUS)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 5: Nested metric aggregations is nested within numeric term aggregation, should not use star tree
        termsAggregationBuilder = terms("term").field(NUMERIC_FIELD).subAggregation(sumAggSub);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new TermQueryBuilder(STATUS, 1)).aggregation(termsAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 6: Unsupported aggregations is nested within numeric term aggregation, should not use star tree
        termsAggregationBuilder = terms("term").field(NUMERIC_FIELD).subAggregation(medianAgg);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new TermQueryBuilder(STATUS, 1)).aggregation(termsAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        setStarTreeIndexSetting(null);
    }

    /**
     * Test query parsing for range aggregations, with/without numeric term query
     */
    public void testQueryParsingForRangeAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(NumericTermsAggregatorTests.getExpandedMapping(1, false));
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );
        String KEYWORD_FIELD = "clientip";
        String NUMERIC_FIELD = "size";
        String NUMERIC_FIELD_NOT_ORDERED_DIMENSION = "rank";

        MaxAggregationBuilder maxAggNoSub = max("max").field(STATUS);
        SumAggregationBuilder sumAggSub = sum("sum").field(STATUS).subAggregation(maxAggNoSub);
        MedianAbsoluteDeviationAggregationBuilder medianAgg = medianAbsoluteDeviation("median").field(STATUS);

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        // Case 1: MatchAllQuery and non-nested metric aggregations is nested within range aggregation, should use star tree
        RangeAggregationBuilder rangeAggregationBuilder = range("range").field(NUMERIC_FIELD).addRange(0, 10).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(rangeAggregationBuilder);

        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 2: NumericTermsQuery and non-nested metric aggregations is nested within range aggregation, should use star tree
        rangeAggregationBuilder = range("range").field(NUMERIC_FIELD).addRange(0, 100).subAggregation(maxAggNoSub);
        baseQuery = new TermQueryBuilder(STATUS, 1);
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(rangeAggregationBuilder);

        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD), new NumericDimension(STATUS)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 3: Nested metric aggregations within range aggregation, should not use star tree
        rangeAggregationBuilder = range("range").field(NUMERIC_FIELD).addRange(0, 100).subAggregation(sumAggSub);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new TermQueryBuilder(STATUS, 1)).aggregation(rangeAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 4: Unsupported aggregations within range aggregation, should not use star tree
        rangeAggregationBuilder = range("range").field(NUMERIC_FIELD).addRange(0, 100).subAggregation(medianAgg);
        sourceBuilder = new SearchSourceBuilder().size(0).query(new TermQueryBuilder(STATUS, 1)).aggregation(rangeAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 5: Range Aggregation on field not in ordered dimensions, should not use star tree
        rangeAggregationBuilder = range("range").field(NUMERIC_FIELD_NOT_ORDERED_DIMENSION).addRange(0, 100).subAggregation(medianAgg);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(rangeAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 6: Range Aggregation on non-numeric field, should not use star tree
        rangeAggregationBuilder = range("range").field(TIMESTAMP_FIELD).addRange(0, 100).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(rangeAggregationBuilder);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 7: Valid range aggregation and valid metric aggregation, should use star tree & cache
        rangeAggregationBuilder = range("range").field(NUMERIC_FIELD).addRange(0, 100).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(rangeAggregationBuilder).aggregation(maxAggNoSub);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                1,
                List.of(new NumericDimension(NUMERIC_FIELD), new OrdinalDimension(KEYWORD_FIELD)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
                baseQuery,
                sourceBuilder,
                true
            ),
            0
        );

        setStarTreeIndexSetting(null);
    }

    /**
     * Test different aggregations with different combinations of date range query
     */
    public void testDateRangeQuery() throws IOException {
        setStarTreeIndexSetting("true");
        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(DateHistogramAggregatorTests.getExpandedMapping(1, false));
        createIndex("test", builder);
        indexRandomDocuments(100);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        final String DATE_FORMAT = "strict_date_optional_time||epoch_second";

        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        SumAggregationBuilder sumAggNoSub = sum("sum").field(STATUS);

        final long nowMillis = System.currentTimeMillis();
        Instant now = Instant.ofEpochMilli(nowMillis);
        DateTimeFormatter formatter = DateTimeFormatter.ISO_INSTANT;
        Instant startOfTodayUTC = now.truncatedTo(ChronoUnit.DAYS);

        long from = startOfTodayUTC.toEpochMilli() - TimeUnit.DAYS.toMillis(80);
        long to = startOfTodayUTC.toEpochMilli() - TimeUnit.DAYS.toMillis(20);
        String fromDateString = formatter.format(Instant.ofEpochMilli(from));
        String toDateString = formatter.format(Instant.ofEpochMilli(to));

        // valid date-range(gte,lt) query
        QueryBuilder queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, true)
            .to(toDateString, false)
            .format("strict_date_optional_time||epoch_second");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        StarTreeQueryContext expectedContext = getStarTreeQueryContext(
            searchContext,
            starTreeFieldConfiguration,
            "startree1",
            -1,
            List.of(
                new DateDimension(
                    TIMESTAMP_FIELD,
                    List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
                    DateFieldMapper.Resolution.MILLISECONDS
                ),
                new NumericDimension(STATUS)
            ),
            List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX))),
            queryBuilder,
            sourceBuilder,
            true
        );
        assertStarTreeContext(request, sourceBuilder, expectedContext, -1);

        // valid date-range(lt) query
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).to(toDateString, false).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, expectedContext, -1);

        // valid date-range(gte) query
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, true).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, expectedContext, -1);

        // invalid date-range(gte,lte) query
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, true).to(toDateString, true).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Query cannot be resolved by star-tree
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, false).to(toDateString, false).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Query cannot be resolved by star-tree
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, false).to(toDateString, true).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        TermQueryBuilder termQueryBuilder = new TermQueryBuilder(TIMESTAMP_FIELD, fromDateString);
        sourceBuilder = new SearchSourceBuilder().size(0).query(termQueryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        TermsQueryBuilder termsQueryBuilder = new TermsQueryBuilder(TIMESTAMP_FIELD, List.of(fromDateString, toDateString));
        sourceBuilder = new SearchSourceBuilder().size(0).query(termsQueryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        from = startOfTodayUTC.toEpochMilli() - TimeUnit.DAYS.toMillis(240);
        to = startOfTodayUTC.toEpochMilli() - TimeUnit.DAYS.toMillis(200);
        fromDateString = formatter.format(Instant.ofEpochMilli(from));
        toDateString = formatter.format(Instant.ofEpochMilli(to));

        // Query resolves to MatchNoneQuery, star-tree query context will not be created
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, true).to(toDateString, false).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Query resolves to MatchNoneQuery, star-tree query context will not be created
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).to(toDateString, false).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        from = startOfTodayUTC.toEpochMilli() + TimeUnit.DAYS.toMillis(40);
        fromDateString = formatter.format(Instant.ofEpochMilli(from));

        // Query resolves to MatchNoneQuery, star-tree query context will not be created
        queryBuilder = new RangeQueryBuilder(TIMESTAMP_FIELD).from(fromDateString, true).format(DATE_FORMAT);
        sourceBuilder = new SearchSourceBuilder().size(0).query(queryBuilder).aggregation(sumAggNoSub);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        setStarTreeIndexSetting(null);
    }

    /**
     * Star-tree pre-computation covers a whole segment, so it must not run on intra-segment partitions, which would each
     * add the whole segment. The decision depends on the
     * star-tree query context, so the context must already be set when it is made. Segment-level concurrent search is
     * still used, and requests the star-tree cannot resolve are unaffected.
     */
    public void testStarTreeRequestsAreNotPartitioned() throws IOException {
        try {
            setStarTreeIndexSetting("true");
            CreateIndexRequestBuilder builder = client().admin()
                .indices()
                .prepareCreate("test")
                .setSettings(starStreeEnabledIndexSettings)
                .setMapping(
                    StarTreeFilterTests.getExpandedMapping(
                        1,
                        false,
                        StarTreeFilterTests.DIMENSION_TYPE_MAP,
                        StarTreeFilterTests.METRIC_TYPE_MAP
                    )
                );
            createIndex("test", builder);
            IndexShard indexShard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex("test")).getShard(0);
            ShardSearchRequest request = new ShardSearchRequest(
                OriginalIndices.NONE,
                new SearchRequest().allowPartialSearchResults(true),
                indexShard.shardId(),
                1,
                new AliasFilter(null, Strings.EMPTY_ARRAY),
                1.0f,
                -1,
                null,
                null
            );
            // No query and a metric aggregation: eligible for intra-segment search unless the star-tree resolves it
            SearchSourceBuilder starTreeSource = new SearchSourceBuilder().size(0).aggregation(max("test").field("field"));
            // "dv" is a dimension but not a star-tree metric, so the star-tree cannot resolve this one
            SearchSourceBuilder regularSource = new SearchSourceBuilder().size(0).aggregation(max("test").field("dv"));
            for (String mode : List.of(
                SearchService.CONCURRENT_SEGMENT_SEARCH_MODE_AUTO,
                SearchService.CONCURRENT_SEGMENT_SEARCH_MODE_ALL
            )) {
                setConcurrentSearchMode(mode);
                assertSearchDecisions(request, starTreeSource, true, true, false);
                assertSearchDecisions(request, regularSource, false, true, true);
            }
        } finally {
            setConcurrentSearchMode(null);
            setStarTreeIndexSetting(null);
        }
    }

    private void setConcurrentSearchMode(String mode) {
        setTransientSetting(SearchService.CLUSTER_CONCURRENT_SEGMENT_SEARCH_MODE.getKey(), mode);
    }

    /**
     * Bucket aggregations that opt into intra-segment search on their own, a date_histogram that the filter-rewrite path
     * cannot answer (a time zone other than UTC) and a range with overlapping ranges, are not
     * partitioned either when the star-tree resolves them: its pre-computation covers whole segments, so every partition
     * would add the whole segment. The same requests with star-tree search off, which are partitioned, are the control.
     */
    public void testStarTreeBucketRequestsAreNotPartitioned() throws IOException {
        try {
            setStarTreeIndexSetting("true");
            CreateIndexRequestBuilder builder = client().admin()
                .indices()
                .prepareCreate("test")
                .setSettings(starStreeEnabledIndexSettings)
                .setMapping(DateHistogramAggregatorTests.getExpandedMapping(1, false));
            createIndex("test", builder);
            IndexShard indexShard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex("test")).getShard(0);
            ShardSearchRequest request = new ShardSearchRequest(
                OriginalIndices.NONE,
                new SearchRequest().allowPartialSearchResults(true),
                indexShard.shardId(),
                1,
                new AliasFilter(null, Strings.EMPTY_ARRAY),
                1.0f,
                -1,
                null,
                null
            );
            // Each shape takes the metric under its innermost bucket aggregation
            List<Function<AggregationBuilder, AggregationBuilder>> shapes = List.of(
                metric -> dateHistogram("by_day").field("@timestamp")
                    .calendarInterval(DateHistogramInterval.DAY)
                    .timeZone(ZoneId.of("+01:00"))
                    .subAggregation(metric),
                metric -> range("by_status").field("status").addRange(0, 10).addRange(5, 15).subAggregation(metric)
            );
            for (String mode : List.of(
                SearchService.CONCURRENT_SEGMENT_SEARCH_MODE_AUTO,
                SearchService.CONCURRENT_SEGMENT_SEARCH_MODE_ALL
            )) {
                setConcurrentSearchMode(mode);
                for (Function<AggregationBuilder, AggregationBuilder> shape : shapes) {
                    SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(shape.apply(sum("sum").field("size")));
                    assertSearchDecisions(request, source, true, true, false);
                    // The control: the same request with star-tree search off is partitioned
                    setStarTreeIndexSetting("false");
                    assertSearchDecisions(request, source, false, true, true);
                    setStarTreeIndexSetting("true");
                }
            }
        } finally {
            setConcurrentSearchMode(null);
            setStarTreeIndexSetting(null);
        }
    }

    private void assertSearchDecisions(
        ShardSearchRequest request,
        SearchSourceBuilder sourceBuilder,
        boolean expectStarTree,
        boolean expectConcurrent,
        boolean expectIntraSegment
    ) throws IOException {
        request.source(sourceBuilder);
        SearchService searchService = getInstanceFromNode(SearchService.class);
        try (
            ReaderContext reader = searchService.createOrGetReaderContext(request, false);
            SearchContext context = searchService.createContext(reader, request, null, true)
        ) {
            String shape = sourceBuilder.toString();
            assertEquals(shape, expectStarTree, context.getQueryShardContext().getStarTreeQueryContext() != null);
            assertEquals(shape, expectConcurrent, context.shouldUseConcurrentSearch());
            assertEquals(shape, expectIntraSegment, context.shouldUseIntraSegmentSearch());
        }
    }

    private void setStarTreeIndexSetting(String value) {
        setTransientSetting(CompositeIndexSettings.STAR_TREE_INDEX_ENABLED_SETTING.getKey(), value);
    }

    /** Applies a transient cluster setting before returning, so the next search sees it; null resets it. */
    private void setTransientSetting(String key, String value) {
        client().admin().cluster().prepareUpdateSettings().setTransientSettings(Settings.builder().put(key, value).build()).get();
    }

    private void assertStarTreeContext(
        ShardSearchRequest request,
        SearchSourceBuilder sourceBuilder,
        StarTreeQueryContext expectedContext,
        int expectedCacheUsage
    ) throws IOException {
        request.source(sourceBuilder);
        SearchService searchService = getInstanceFromNode(SearchService.class);
        try (ReaderContext reader = searchService.createOrGetReaderContext(request, false)) {
            SearchContext context = searchService.createContext(reader, request, null, true);
            StarTreeQueryContext actualContext = context.getQueryShardContext().getStarTreeQueryContext();

            if (expectedContext == null) {
                assertThat(context.getQueryShardContext().getStarTreeQueryContext(), nullValue());
            } else {
                assertThat(actualContext, notNullValue());
                assertEquals(expectedContext.getStarTree().getType(), actualContext.getStarTree().getType());
                assertEquals(expectedContext.getStarTree().getField(), actualContext.getStarTree().getField());
                assertEquals(
                    expectedContext.getBaseQueryStarTreeFilter().getDimensions(),
                    actualContext.getBaseQueryStarTreeFilter().getDimensions()
                );
                if (expectedCacheUsage > -1) {
                    assertEquals(expectedCacheUsage, actualContext.getAllCachedValues().length);
                } else {
                    assertNull(actualContext.getAllCachedValues());
                }
            }
            searchService.doStop();
        }
    }

    private StarTreeQueryContext getStarTreeQueryContext(
        SearchContext searchContext,
        StarTreeFieldConfiguration starTreeFieldConfiguration,
        String compositeFieldName,
        int cacheSize,
        List<Dimension> dimensions,
        List<Metric> metrics,
        QueryBuilder baseQuery,
        SearchSourceBuilder sourceBuilder,
        boolean assertConsolidation
    ) {
        AggregatorFactories aggregatorFactories = mock(AggregatorFactories.class);
        AggregatorFactory[] aggregatorFactoriesArray = sourceBuilder.aggregations().getAggregatorFactories().stream().map(af -> {
            try {
                return ((AbstractAggregationBuilder<?>) af).build(searchContext.getQueryShardContext(), null);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }).toArray(AggregatorFactory[]::new);
        when(aggregatorFactories.getFactories()).thenReturn(aggregatorFactoriesArray);
        SearchContextAggregations mockAggregations = mock(SearchContextAggregations.class);
        when(mockAggregations.factories()).thenReturn(aggregatorFactories);
        searchContext.aggregations(mockAggregations);
        CompositeDataCubeFieldType compositeDataCubeFieldType = new StarTreeMapper.StarTreeFieldType(
            compositeFieldName,
            new StarTreeField(compositeFieldName, dimensions, metrics, starTreeFieldConfiguration)
        );
        StarTreeQueryContext starTreeQueryContext = new StarTreeQueryContext(compositeDataCubeFieldType, baseQuery, cacheSize);
        boolean consolidated = starTreeQueryContext.consolidateAllFilters(searchContext);
        if (assertConsolidation) {
            assertTrue(consolidated);
            searchContext.getQueryShardContext().setStarTreeQueryContext(starTreeQueryContext);
        }
        return starTreeQueryContext;
    }

    private static List<Dimension> getDimensions(int... indices) {
        return Arrays.stream(indices).mapToObj(SearchServiceStarTreeTests::getDimensionByIndex).toList();
    }

    private static List<Supplier<ValuesSourceAggregationBuilder<?>>> getAggregationSuppliers() {
        String TIMESTAMP_FIELD = "@timestamp"; // mapped in the test index, unlike "timestamp"
        String KEYWORD_FIELD = "clientip";
        String SIZE = "size";
        String STATUS = "status";

        return List.of(
            () -> terms("term_size").field(SIZE),
            () -> terms("term_status").field(STATUS),
            () -> dateHistogram("by_day").field(TIMESTAMP_FIELD).calendarInterval(DateHistogramInterval.DAY),
            () -> range("range").field(STATUS).addRange(0, 10),
            () -> terms("term_keyword").field(KEYWORD_FIELD).collectMode(Aggregator.SubAggCollectionMode.BREADTH_FIRST)
        );
    }

    private static Dimension getDimensionByIndex(int index) {
        String TIMESTAMP_FIELD = "@timestamp"; // mapped in the test index, unlike "timestamp"
        String KEYWORD_FIELD = "clientip";
        String SIZE = "size";
        String STATUS = "status";

        return switch (index) {
            case 0 -> new NumericDimension(SIZE);
            case 2 -> new DateDimension(
                TIMESTAMP_FIELD,
                List.of(new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)),
                DateFieldMapper.Resolution.MILLISECONDS
            );
            case 4 -> new OrdinalDimension(KEYWORD_FIELD);
            default -> new NumericDimension(STATUS);
        };
    }

    private MetricStat getMetricStatFromAgg(ValuesSourceAggregationBuilder<?> agg) {
        String name = agg.getName();
        if (name.contains("sum")) return MetricStat.SUM;
        else if (name.contains("max")) return MetricStat.MAX;
        else if (name.contains("min")) return MetricStat.MIN;
        else if (name.contains("count")) return MetricStat.VALUE_COUNT;
        throw new IllegalArgumentException("Unknown metric aggregation: " + name);
    }

    public void indexRandomDocuments(int totalDocs) throws IOException {

        long nowMillis = Instant.now().toEpochMilli();
        long duration180DaysMillis = TimeUnit.DAYS.toMillis(180);

        BulkRequestBuilder bulkRequest = client().prepareBulk();
        IndexRequestBuilder indexRequest;

        for (int i = 0; i < totalDocs; i++) {
            long date = nowMillis - random().nextLong(duration180DaysMillis); // Random date within last 180 days

            // Create a document
            indexRequest = client().prepareIndex("test")
                .setSource(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .field(TIMESTAMP_FIELD, date) // Random timestamp
                        .field(STATUS, random().nextBoolean() ? random().nextInt(10) : null) // Random status (0-9)
                        .field(SIZE, random().nextBoolean() ? random().nextInt(100) : null) // Random size (0-99)
                        .endObject()
                );

            bulkRequest.add(indexRequest);
        }

        // Adding 2 documents with minimum and maximum timestamp
        indexRequest = client().prepareIndex("test")
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .field(TIMESTAMP_FIELD, nowMillis)
                    .field(STATUS, random().nextBoolean() ? random().nextInt(10) : null) // Random status (0-9)
                    .field(SIZE, random().nextBoolean() ? random().nextInt(100) : null) // Random size (0-99)
                    .endObject()
            );
        bulkRequest.add(indexRequest);

        indexRequest = client().prepareIndex("test")
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .field(TIMESTAMP_FIELD, nowMillis - duration180DaysMillis)
                    .field(STATUS, random().nextBoolean() ? random().nextInt(10) : null) // Random status (0-9)
                    .field(SIZE, random().nextBoolean() ? random().nextInt(100) : null) // Random size (0-99)
                    .endObject()
            );
        bulkRequest.add(indexRequest);
        bulkRequest.get();
        client().admin().indices().prepareRefresh("test").get();
        client().admin().indices().prepareForceMerge("test").setMaxNumSegments(1).get();
    }

    /**
     * Test query parsing for multi-terms aggregations, with/without numeric term query
     */
    public void testQueryParsingForMultiTermsAggregations() throws IOException {
        setStarTreeIndexSetting("true");

        CreateIndexRequestBuilder builder = client().admin()
            .indices()
            .prepareCreate("test")
            .setSettings(starStreeEnabledIndexSettings)
            .setMapping(NumericTermsAggregatorTests.getExpandedMapping(1, false));
        createIndex("test", builder);

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            indexShard.shardId(),
            1,
            new AliasFilter(null, Strings.EMPTY_ARRAY),
            1.0f,
            -1,
            null,
            null
        );
        String KEYWORD_FIELD = "clientip";
        String NUMERIC_FIELD = "size";
        String NUMERIC_FIELD_NOT_ORDERED_DIMENSION = "city_name";

        MaxAggregationBuilder maxAggNoSub = max("max").field(STATUS);
        SumAggregationBuilder sumAggSub = sum("sum").field(STATUS).subAggregation(maxAggNoSub);
        MedianAbsoluteDeviationAggregationBuilder medianAgg = medianAbsoluteDeviation("median").field(STATUS);

        QueryBuilder baseQuery;
        SearchContext searchContext = createSearchContext(indexService);
        StarTreeFieldConfiguration starTreeFieldConfiguration = new StarTreeFieldConfiguration(
            1,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );

        // Case 1: MatchAllQuery and a non-nested metric sub-aggregation, should use star tree
        MultiTermsAggregationBuilder multiTermsAgg = multiTerms("multi_terms").terms(
            List.of(
                new MultiTermsValuesSourceConfig.Builder().setFieldName(KEYWORD_FIELD).build(),
                new MultiTermsValuesSourceConfig.Builder().setFieldName(NUMERIC_FIELD).build()
            )
        ).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(multiTermsAgg);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new OrdinalDimension(KEYWORD_FIELD), new NumericDimension(NUMERIC_FIELD)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX, MetricStat.VALUE_COUNT))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 2: Numeric term query and a non-nested metric sub-aggregation, should use star tree
        baseQuery = new TermQueryBuilder(STATUS, 1);
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(multiTermsAgg);
        assertStarTreeContext(
            request,
            sourceBuilder,
            getStarTreeQueryContext(
                searchContext,
                starTreeFieldConfiguration,
                "startree1",
                -1,
                List.of(new OrdinalDimension(KEYWORD_FIELD), new NumericDimension(NUMERIC_FIELD), new NumericDimension(STATUS)),
                List.of(new Metric(STATUS, List.of(MetricStat.SUM, MetricStat.MAX, MetricStat.VALUE_COUNT))),
                baseQuery,
                sourceBuilder,
                true
            ),
            -1
        );

        // Case 3: One of the terms is not an ordered dimension, should not use star tree
        multiTermsAgg = multiTerms("multi_terms").terms(
            List.of(
                new MultiTermsValuesSourceConfig.Builder().setFieldName(KEYWORD_FIELD).build(),
                new MultiTermsValuesSourceConfig.Builder().setFieldName(NUMERIC_FIELD_NOT_ORDERED_DIMENSION).build()
            )
        ).subAggregation(maxAggNoSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(multiTermsAgg);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 4: Nested metric sub-aggregation, should not use star tree
        multiTermsAgg = multiTerms("multi_terms").terms(
            List.of(
                new MultiTermsValuesSourceConfig.Builder().setFieldName(KEYWORD_FIELD).build(),
                new MultiTermsValuesSourceConfig.Builder().setFieldName(NUMERIC_FIELD).build()
            )
        ).subAggregation(sumAggSub);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(multiTermsAgg);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        // Case 5: Unsupported sub-aggregation, should not use star tree
        multiTermsAgg = multiTerms("multi_terms").terms(
            List.of(
                new MultiTermsValuesSourceConfig.Builder().setFieldName(KEYWORD_FIELD).build(),
                new MultiTermsValuesSourceConfig.Builder().setFieldName(NUMERIC_FIELD).build()
            )
        ).subAggregation(medianAgg);
        baseQuery = new MatchAllQueryBuilder();
        sourceBuilder = new SearchSourceBuilder().size(0).query(baseQuery).aggregation(multiTermsAgg);
        assertStarTreeContext(request, sourceBuilder, null, -1);

        setStarTreeIndexSetting(null);
    }

    public void testMultiStarTreeCostBasedSelection() throws Exception {
        setStarTreeIndexSetting("true");
        try {
            Settings indexSettings = Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(StarTreeIndexSettings.IS_COMPOSITE_INDEX_SETTING.getKey(), true)
                .put(IndexMetadata.INDEX_APPEND_ONLY_ENABLED_SETTING.getKey(), true)
                .put(StarTreeIndexSettings.STAR_TREE_MAX_FIELDS_SETTING.getKey(), 2)
                .build();

            String mapping = """
                {
                  "composite": {
                    "st_status_first": {
                      "type": "star_tree",
                      "config": {
                        "ordered_dimensions": [
                          { "name": "status" },
                          { "name": "size" }
                        ],
                        "metrics": [
                          { "name": "size", "stats": ["sum", "value_count"] }
                        ]
                      }
                    },
                    "st_size_first": {
                      "type": "star_tree",
                      "config": {
                        "ordered_dimensions": [
                          { "name": "size" },
                          { "name": "status" }
                        ],
                        "metrics": [
                          { "name": "size", "stats": ["sum", "value_count"] }
                        ]
                      }
                    }
                  },
                  "properties": {
                    "status": { "type": "integer" },
                    "size": { "type": "long" }
                  }
                }
                """;

            CreateIndexRequestBuilder createBuilder = client().admin()
                .indices()
                .prepareCreate("multi_st_idx")
                .setSettings(indexSettings)
                .setMapping(mapping);
            createIndex("multi_st_idx", createBuilder);
            client().prepareIndex("multi_st_idx").setSource("status", 200, "size", 100L).get();
            client().prepareIndex("multi_st_idx").setSource("status", 200, "size", 250L).get();
            client().prepareIndex("multi_st_idx").setSource("status", 404, "size", 100L).get();
            client().admin().indices().prepareRefresh("multi_st_idx").get();
            client().admin().indices().prepareFlush("multi_st_idx").get();

            IndicesService indicesService = getInstanceFromNode(IndicesService.class);
            IndexService indexService = indicesService.indexServiceSafe(resolveIndex("multi_st_idx"));
            IndexShard indexShard = indexService.getShard(0);
            ShardSearchRequest request = new ShardSearchRequest(
                OriginalIndices.NONE,
                new SearchRequest("multi_st_idx").allowPartialSearchResults(true),
                indexShard.shardId(),
                1,
                new AliasFilter(null, Strings.EMPTY_ARRAY),
                1.0f,
                -1,
                null,
                null
            );

            // Filtering on status should select st_status_first (depth 0 vs depth 1).
            SearchSourceBuilder statusQuery = new SearchSourceBuilder().size(0)
                .query(new TermQueryBuilder("status", 200))
                .aggregation(sum("total_size").field("size"));
            SearchService searchService = getInstanceFromNode(SearchService.class);
            request.source(statusQuery);
            try (ReaderContext readerContext = searchService.createOrGetReaderContext(request, false)) {
                SearchContext context = searchService.createContext(readerContext, request, null, true);
                StarTreeQueryContext stCtx = context.getQueryShardContext().getStarTreeQueryContext();
                assertNotNull(stCtx);
                assertEquals("st_status_first", stCtx.getStarTree().getField());
            }

            // Filtering on size should select st_size_first (depth 0 vs depth 1).
            SearchSourceBuilder sizeQuery = new SearchSourceBuilder().size(0)
                .query(new TermQueryBuilder("size", 100L))
                .aggregation(sum("total_size").field("size"));
            request.source(sizeQuery);
            try (ReaderContext readerContext = searchService.createOrGetReaderContext(request, false)) {
                SearchContext context = searchService.createContext(readerContext, request, null, true);
                StarTreeQueryContext stCtx = context.getQueryShardContext().getStarTreeQueryContext();
                assertNotNull(stCtx);
                assertEquals("st_size_first", stCtx.getStarTree().getField());
            }

            // Verify end-to-end aggregation results are exact for both selected star-trees.
            var statusResp = client().prepareSearch("multi_st_idx").setSource(statusQuery).get();
            org.opensearch.search.aggregations.metrics.Sum statusSum = statusResp.getAggregations().get("total_size");
            assertEquals(350.0, statusSum.getValue(), 0.001);

            var sizeResp = client().prepareSearch("multi_st_idx").setSource(sizeQuery).get();
            org.opensearch.search.aggregations.metrics.Sum sizeSum = sizeResp.getAggregations().get("total_size");
            assertEquals(200.0, sizeSum.getValue(), 0.001);

            // Unsupported aggregation (max not in star-tree metrics) must not select any star-tree
            // and must fall back cleanly to normal Lucene aggregation execution.
            SearchSourceBuilder unsupportedAggQuery = new SearchSourceBuilder().size(0)
                .query(new TermQueryBuilder("status", 200))
                .aggregation(max("max_size").field("size"));
            request.source(unsupportedAggQuery);
            try (ReaderContext readerContext = searchService.createOrGetReaderContext(request, false)) {
                SearchContext context = searchService.createContext(readerContext, request, null, true);
                assertNull(context.getQueryShardContext().getStarTreeQueryContext());
            }
            var maxResp = client().prepareSearch("multi_st_idx").setSource(unsupportedAggQuery).get();
            org.opensearch.search.aggregations.metrics.Max maxSize = maxResp.getAggregations().get("max_size");
            assertEquals(250.0, maxSize.getValue(), 0.001);

            // Default STAR_TREE_MAX_FIELDS_SETTING (1) rejects creating an index with 2 star-trees,
            // and out-of-range setting values (0, 11) are rejected.
            Settings defaultMaxSettings = Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(StarTreeIndexSettings.IS_COMPOSITE_INDEX_SETTING.getKey(), true)
                .put(IndexMetadata.INDEX_APPEND_ONLY_ENABLED_SETTING.getKey(), true)
                .build();
            org.opensearch.index.mapper.MapperParsingException defaultMaxEx = expectThrows(
                org.opensearch.index.mapper.MapperParsingException.class,
                () -> client().admin()
                    .indices()
                    .prepareCreate("default_max_st_idx")
                    .setSettings(defaultMaxSettings)
                    .setMapping(mapping)
                    .get()
            );
            assertTrue(defaultMaxEx.getMessage().contains("Composite fields cannot have more than [1] fields"));

            expectThrows(
                IllegalArgumentException.class,
                () -> StarTreeIndexSettings.STAR_TREE_MAX_FIELDS_SETTING.get(
                    Settings.builder().put(StarTreeIndexSettings.STAR_TREE_MAX_FIELDS_SETTING.getKey(), 0).build()
                )
            );
            expectThrows(
                IllegalArgumentException.class,
                () -> StarTreeIndexSettings.STAR_TREE_MAX_FIELDS_SETTING.get(
                    Settings.builder().put(StarTreeIndexSettings.STAR_TREE_MAX_FIELDS_SETTING.getKey(), 11).build()
                )
            );
        } finally {
            setStarTreeIndexSetting(null);
        }
    }
}
