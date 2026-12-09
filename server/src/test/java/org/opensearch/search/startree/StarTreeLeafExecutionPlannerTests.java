/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.opensearch.common.Rounding;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.codec.composite.CompositeIndexFieldInfo;
import org.opensearch.index.compositeindex.CompositeIndexSettings;
import org.opensearch.index.compositeindex.datacube.DateDimension;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.Metric;
import org.opensearch.index.compositeindex.datacube.MetricStat;
import org.opensearch.index.compositeindex.datacube.NumericDimension;
import org.opensearch.index.compositeindex.datacube.OrdinalDimension;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeField;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeFieldConfiguration;
import org.opensearch.index.compositeindex.datacube.startree.index.StarTreeValues;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitAdapter;
import org.opensearch.index.mapper.CompositeMappedFieldType;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.StarTreeMapper;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.startree.filter.ExactMatchDimFilter;
import org.opensearch.search.startree.filter.StarTreeFilter;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link StarTreeLeafExecutionPlanner} and per-segment hybrid execution settings.
 */
public class StarTreeLeafExecutionPlannerTests extends OpenSearchTestCase {

    private static StarTreeValues mockStarTreeValues(
        List<Dimension> dims,
        int starTreeDocCount,
        int maxLeafDocs,
        Set<String> skipStarDims
    ) {
        StarTreeFieldConfiguration config = new StarTreeFieldConfiguration(
            maxLeafDocs,
            skipStarDims,
            StarTreeFieldConfiguration.StarTreeBuildMode.OFF_HEAP
        );
        StarTreeField field = new StarTreeField(
            "st",
            dims,
            List.of(new Metric("bytes", List.of(MetricStat.SUM, MetricStat.VALUE_COUNT))),
            config
        );
        StarTreeValues values = mock(StarTreeValues.class);
        when(values.getStarTreeField()).thenReturn(field);
        when(values.getStarTreeDocumentCount()).thenReturn(starTreeDocCount);
        return values;
    }

    public void testZeroMatchingDocsPrefersLucene() {
        assertTrue(StarTreeLeafExecutionPlanner.shouldPreferLucene(0L, 100_000, 10_000L, 10_000, false, 0.01));
    }

    public void testHighlySelectiveLeafPrefersLucene() {
        // 5 matching docs out of 100,000 (0.005% <= 1%) and 5 < 10,000 star-tree work.
        assertTrue(StarTreeLeafExecutionPlanner.shouldPreferLucene(5L, 100_000, 10_000L, 10_000, false, 0.01));
    }

    public void testBroadQueryPrefersStarTree() {
        // 50,000 matching docs out of 100,000 (50% > 1%).
        assertFalse(StarTreeLeafExecutionPlanner.shouldPreferLucene(50_000L, 100_000, 10_000L, 10_000, false, 0.01));
    }

    public void testLuceneCostExceedingStarTreeWorkPrefersStarTree() {
        // Even with selectivity <= 0.01 (50 / 100,000 = 0.05%), if star-tree only has 20 entries, stay on star-tree.
        assertFalse(StarTreeLeafExecutionPlanner.shouldPreferLucene(50L, 100_000, 20L, 10_000, false, 0.01));
    }

    public void testUnconstrainedPrefixSmallLuceneCostPrefersLucene() {
        // 500 matching docs out of 20,000 (2.5% > 1% threshold), but deep unconstrained prefix with
        // estimatedStarTreeWork = 30,000 and maxLeafDocs = 10,000 -> 500 <= 2,500 and 2,000 < 30,000.
        assertTrue(StarTreeLeafExecutionPlanner.shouldPreferLucene(500L, 20_000, 30_000L, 10_000, true, 0.01));
        // Without unconstrained prefix, 2.5% > 1% stays on star-tree.
        assertFalse(StarTreeLeafExecutionPlanner.shouldPreferLucene(500L, 20_000, 30_000L, 10_000, false, 0.01));
    }

    private static DirectoryReader createSingleLeafReader() throws IOException {
        Directory dir = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            writer.addDocument(new Document());
            writer.commit();
        }
        return DirectoryReader.open(dir);
    }

    public void testMatchAllQueryAlwaysUsesStarTree() throws IOException {
        SearchContext context = mock(SearchContext.class);
        when(context.query()).thenReturn(new MatchAllDocsQuery());

        CompositeIndexFieldInfo starTree = new CompositeIndexFieldInfo("st", CompositeMappedFieldType.CompositeFieldType.STAR_TREE);
        StarTreeQueryContext stCtx = mock(StarTreeQueryContext.class);

        try (DirectoryReader reader = createSingleLeafReader()) {
            LeafReaderContext ctx = reader.leaves().getFirst();
            assertTrue(StarTreeLeafExecutionPlanner.shouldUseStarTreeForLeaf(context, ctx, starTree, stCtx));
        }
    }

    public void testEstimateStarTreeLeafWorkReflectsPrefixAlignmentAndSkipStar() {
        List<Dimension> dims = List.of(new OrdinalDimension("region"), new OrdinalDimension("tenant"), new NumericDimension("status"));

        // 1. Tight prefix filter on level 0 ("region"): estimated work bounded by maxLeafDocs (10,000).
        StarTreeValues withStars = mockStarTreeValues(dims, 200_000, 10_000, Collections.emptySet());
        StarTreeFilter prefixFilter = new StarTreeFilter(Map.of("region", List.of(new ExactMatchDimFilter("region", List.of("us")))));
        StarTreeLeafExecutionPlanner.StarTreeLeafWorkEstimate prefixEst = StarTreeLeafExecutionPlanner.estimateStarTreeLeafWork(
            withStars,
            prefixFilter
        );
        assertEquals(10_000L, prefixEst.estimatedWork());
        assertFalse(prefixEst.hasUnconstrainedPrefix());

        // 2. Deep filter on level 2 ("status") with star nodes: 2 unconstrained prefix dims -> 3 * maxLeafDocs.
        StarTreeFilter deepFilter = new StarTreeFilter(Map.of("status", List.of(new ExactMatchDimFilter("status", List.of(200)))));
        StarTreeLeafExecutionPlanner.StarTreeLeafWorkEstimate deepEst = StarTreeLeafExecutionPlanner.estimateStarTreeLeafWork(
            withStars,
            deepFilter
        );
        assertEquals(30_000L, deepEst.estimatedWork());
        assertTrue(deepEst.hasUnconstrainedPrefix());

        // 3. Deep filter on level 2 ("status") when "region" skips star-node creation -> full starTreeDocCount (200,000).
        StarTreeValues skipStar = mockStarTreeValues(dims, 200_000, 10_000, Set.of("region"));
        StarTreeLeafExecutionPlanner.StarTreeLeafWorkEstimate skipStarEst = StarTreeLeafExecutionPlanner.estimateStarTreeLeafWork(
            skipStar,
            deepFilter
        );
        assertEquals(200_000L, skipStarEst.estimatedWork());
        assertTrue(skipStarEst.hasUnconstrainedPrefix());
    }

    public void testDateDimensionSubDimensionsExpandUnconstrainedPrefixCount() {
        DateDimension threeIntervals = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.HOUR_OF_DAY),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );
        StarTreeValues values = mockStarTreeValues(
            List.of(threeIntervals, new NumericDimension("status")),
            100_000,
            10_000,
            Collections.emptySet()
        );

        // Filtering on "status" sits at flattened level 3 (3 unconstrained date sub-dims ahead of it).
        StarTreeFilter statusFilter = new StarTreeFilter(Map.of("status", List.of(new ExactMatchDimFilter("status", List.of(200)))));
        StarTreeLeafExecutionPlanner.StarTreeLeafWorkEstimate est = StarTreeLeafExecutionPlanner.estimateStarTreeLeafWork(
            values,
            statusFilter
        );
        assertEquals(40_000L, est.estimatedWork());
        assertTrue(est.hasUnconstrainedPrefix());
    }

    public void testEstimateLuceneLeafCostExactCountAndScorerSupplierFallback() throws IOException {
        try (DirectoryReader reader = createSingleLeafReader()) {
            LeafReaderContext ctx = reader.leaves().getFirst();

            // Exact O(1) count available
            Weight exactWeight = mock(Weight.class);
            when(exactWeight.count(ctx)).thenReturn(42);
            assertEquals(42L, StarTreeLeafExecutionPlanner.estimateLuceneLeafCost(exactWeight, ctx, 10_000));

            // Exact count unavailable, scorerSupplier null -> 0 matches
            Weight emptyWeight = mock(Weight.class);
            when(emptyWeight.count(ctx)).thenReturn(-1);
            when(emptyWeight.scorerSupplier(ctx)).thenReturn(null);
            assertEquals(0L, StarTreeLeafExecutionPlanner.estimateLuceneLeafCost(emptyWeight, ctx, 10_000));

            // Exact count unavailable, scorerSupplier cost capped at numDocs
            Weight costWeight = mock(Weight.class);
            ScorerSupplier supplier = mock(ScorerSupplier.class);
            when(supplier.cost()).thenReturn(50_000L);
            when(costWeight.count(ctx)).thenReturn(-1);
            when(costWeight.scorerSupplier(ctx)).thenReturn(supplier);
            assertEquals(10_000L, StarTreeLeafExecutionPlanner.estimateLuceneLeafCost(costWeight, ctx, 10_000));
        }
    }

    public void testHybridDisabledReturnsStarTreeWithoutLeafPlanning() throws IOException {
        StarTreeFieldConfiguration config = new StarTreeFieldConfiguration(
            10_000,
            Collections.emptySet(),
            StarTreeFieldConfiguration.StarTreeBuildMode.OFF_HEAP
        );
        StarTreeMapper.StarTreeFieldType fieldType = new StarTreeMapper.StarTreeFieldType(
            "st",
            new StarTreeField("st", List.of(new NumericDimension("status")), List.of(new Metric("bytes", List.of(MetricStat.SUM))), config)
        );
        StarTreeQueryContext stCtx = new StarTreeQueryContext(fieldType, new MatchAllQueryBuilder(), -1);
        QueryShardContext qsc = mock(QueryShardContext.class);
        when(qsc.getStarTreeQueryContext()).thenReturn(stCtx);

        SearchContext context = mock(SearchContext.class);
        when(context.getQueryShardContext()).thenReturn(qsc);
        when(context.isStarTreeHybridCostPlanningEnabled()).thenReturn(false);

        try (DirectoryReader reader = createSingleLeafReader()) {
            LeafReaderContext ctx = reader.leaves().getFirst();
            CompositeIndexFieldInfo result = StarTreeQueryHelper.getSupportedStarTree(context, ctx);
            assertNotNull(result);
            assertEquals("st", result.getField());
            assertEquals(StarTreeQueryContext.LEAF_DECISION_UNDECIDED, stCtx.getCachedLeafDecision(0));
        }
    }

    public void testHybridCostPlanningSettingsValidation() {
        assertTrue(CompositeIndexSettings.STAR_TREE_HYBRID_COST_PLANNING_ENABLED_SETTING.get(Settings.EMPTY));
        assertEquals(0.01, CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.get(Settings.EMPTY), 0.0);

        Settings valid = Settings.builder()
            .put(CompositeIndexSettings.STAR_TREE_HYBRID_COST_PLANNING_ENABLED_SETTING.getKey(), false)
            .put(CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.getKey(), 0.05)
            .build();
        assertFalse(CompositeIndexSettings.STAR_TREE_HYBRID_COST_PLANNING_ENABLED_SETTING.get(valid));
        assertEquals(0.05, CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.get(valid), 0.0);

        expectThrows(
            IllegalArgumentException.class,
            () -> CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.get(
                Settings.builder().put(CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.getKey(), -0.01).build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.get(
                Settings.builder().put(CompositeIndexSettings.STAR_TREE_HYBRID_SELECTIVITY_THRESHOLD_SETTING.getKey(), 1.5).build()
            )
        );
    }
}
