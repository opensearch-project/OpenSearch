/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.opensearch.common.Rounding;
import org.opensearch.index.compositeindex.datacube.DateDimension;
import org.opensearch.index.compositeindex.datacube.Dimension;
import org.opensearch.index.compositeindex.datacube.Metric;
import org.opensearch.index.compositeindex.datacube.MetricStat;
import org.opensearch.index.compositeindex.datacube.OrdinalDimension;
import org.opensearch.index.compositeindex.datacube.UnsignedLongDimension;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeField;
import org.opensearch.index.compositeindex.datacube.startree.StarTreeFieldConfiguration;
import org.opensearch.index.compositeindex.datacube.startree.index.StarTreeValues;
import org.opensearch.index.compositeindex.datacube.startree.utils.date.DateTimeUnitAdapter;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.search.startree.filter.DimensionFilter;
import org.opensearch.search.startree.filter.ExactMatchDimFilter;
import org.opensearch.search.startree.filter.StarTreeFilter;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * JMH microbenchmark measuring per-segment planning overhead in {@link StarTreeLeafExecutionPlanner}.
 * <p>
 * Measures the cost of estimating Lucene leaf match cost, estimating star-tree traversal work,
 * and evaluating the Lucene-versus-star-tree decision across representative dimension topologies
 * and selectivity profiles.
 */
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
public class StarTreeLeafExecutionPlannerBenchmark {

    private static final int SEGMENT_DOCS = 2_000;
    private static final int STAR_TREE_DOCS = 50_000;
    private static final int MAX_LEAF_DOCS = 10_000;
    private static final double SELECTIVITY_THRESHOLD = 0.01d;

    @Param({ "prefix_constrained", "unconstrained_prefix", "skipped_star_node", "date_subdimensions" })
    public String topology;

    @Param({ "zero_match", "selective", "broad" })
    public String selectivityProfile;

    private ByteBuffersDirectory directory;
    private DirectoryReader reader;
    private LeafReaderContext leafContext;
    private Weight luceneWeight;
    private StarTreeValues starTreeValues;
    private StarTreeFilter baseStarTreeFilter;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        directory = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
            for (int i = 0; i < SEGMENT_DOCS; i++) {
                Document doc = new Document();
                String statusValue = (i < 5) ? "999" : "200";
                doc.add(new StringField("status", statusValue, Field.Store.NO));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
            writer.commit();
        }
        reader = DirectoryReader.open(directory);
        leafContext = reader.leaves().getFirst();
        IndexSearcher searcher = new IndexSearcher(reader);

        Query query = switch (selectivityProfile) {
            case "zero_match" -> new TermQuery(new Term("status", "503"));
            case "selective" -> new TermQuery(new Term("status", "999"));
            case "broad" -> new TermQuery(new Term("status", "200"));
            default -> throw new IllegalArgumentException("Unknown selectivityProfile: " + selectivityProfile);
        };
        luceneWeight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1.0f);

        List<Dimension> dimensions;
        Set<String> skipStarDims;
        String filterDim;
        switch (topology) {
            case "prefix_constrained":
                dimensions = List.of(
                    new UnsignedLongDimension("status"),
                    new OrdinalDimension("region"),
                    new OrdinalDimension("env"),
                    new OrdinalDimension("host")
                );
                skipStarDims = Collections.emptySet();
                filterDim = "status";
                break;
            case "unconstrained_prefix":
                dimensions = List.of(
                    new OrdinalDimension("region"),
                    new OrdinalDimension("env"),
                    new OrdinalDimension("host"),
                    new UnsignedLongDimension("status")
                );
                skipStarDims = Collections.emptySet();
                filterDim = "status";
                break;
            case "skipped_star_node":
                dimensions = List.of(
                    new OrdinalDimension("region"),
                    new OrdinalDimension("env"),
                    new OrdinalDimension("host"),
                    new UnsignedLongDimension("status")
                );
                skipStarDims = Set.of("region");
                filterDim = "status";
                break;
            case "date_subdimensions":
                dimensions = List.of(
                    new DateDimension(
                        "@timestamp",
                        List.of(
                            new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                            new DateTimeUnitAdapter(Rounding.DateTimeUnit.HOUR_OF_DAY),
                            new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
                        ),
                        DateFieldMapper.Resolution.MILLISECONDS
                    ),
                    new OrdinalDimension("region"),
                    new UnsignedLongDimension("status")
                );
                skipStarDims = Set.of("@timestamp");
                filterDim = "status";
                break;
            default:
                throw new IllegalArgumentException("Unknown topology: " + topology);
        }

        StarTreeFieldConfiguration config = new StarTreeFieldConfiguration(
            MAX_LEAF_DOCS,
            skipStarDims,
            StarTreeFieldConfiguration.StarTreeBuildMode.ON_HEAP
        );
        StarTreeField starTreeField = new StarTreeField(
            "bench_star_tree",
            dimensions,
            List.of(new Metric("size", List.of(MetricStat.SUM, MetricStat.VALUE_COUNT))),
            config
        );
        starTreeValues = new BenchmarkStarTreeValues(starTreeField, STAR_TREE_DOCS);

        Map<String, List<DimensionFilter>> filterMap = new LinkedHashMap<>();
        filterMap.put(filterDim, List.of(new ExactMatchDimFilter(filterDim, List.of(200L))));
        baseStarTreeFilter = new StarTreeFilter(filterMap);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        if (reader != null) {
            reader.close();
        }
        if (directory != null) {
            directory.close();
        }
    }

    @Benchmark
    public void planLeafDecision(Blackhole bh) throws IOException {
        int numDocs = leafContext.reader().numDocs();
        long luceneCost = StarTreeLeafExecutionPlanner.estimateLuceneLeafCost(luceneWeight, leafContext, numDocs);
        if (luceneCost == 0L) {
            bh.consume(false);
            return;
        }
        StarTreeLeafExecutionPlanner.StarTreeLeafWorkEstimate estimate = StarTreeLeafExecutionPlanner.estimateStarTreeLeafWork(
            starTreeValues,
            baseStarTreeFilter
        );
        boolean useStarTree = StarTreeLeafExecutionPlanner.shouldPreferLucene(
            luceneCost,
            numDocs,
            estimate.estimatedWork(),
            estimate.maxLeafDocs(),
            estimate.hasUnconstrainedPrefix(),
            SELECTIVITY_THRESHOLD
        ) == false;
        bh.consume(useStarTree);
    }

    private static final class BenchmarkStarTreeValues extends StarTreeValues {
        private final int starTreeDocCount;

        private BenchmarkStarTreeValues(StarTreeField starTreeField, int starTreeDocCount) {
            super(starTreeField, null, Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), null);
            this.starTreeDocCount = starTreeDocCount;
        }

        @Override
        public int getStarTreeDocumentCount() {
            return starTreeDocCount;
        }
    }
}
