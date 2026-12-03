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
import org.opensearch.index.mapper.CompositeDataCubeFieldType;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.StarTreeMapper;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.startree.filter.DimensionFilter;
import org.opensearch.search.startree.filter.ExactMatchDimFilter;
import org.opensearch.search.startree.filter.RangeMatchDimFilter;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Microbenchmark measuring the structural cost-scoring and deterministic candidate selection loop
 * of {@link StarTreeSelector#computeCost} across 1, 2, 5, and 10 configured star-trees per index.
 * <p>
 * This benchmark isolates pure scoring and tie-breaking overhead (excluding query filter
 * translation and end-to-end search execution).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
@State(Scope.Benchmark)
@SuppressWarnings("unused") // invoked by benchmarking framework
public class StarTreeSelectorBenchmark {

    @Param({ "1", "2", "5", "10" })
    public int numStarTrees;

    private List<CompositeDataCubeFieldType> candidates;
    private StarTreeFilter multiDimFilter;
    private AggregatorFactories factories;

    @Setup(Level.Trial)
    public void setup() {
        DateDimension dateDim = new DateDimension(
            "@timestamp",
            List.of(
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.MINUTES_OF_HOUR),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.HOUR_OF_DAY),
                new DateTimeUnitAdapter(Rounding.DateTimeUnit.DAY_OF_MONTH)
            ),
            DateFieldMapper.Resolution.MILLISECONDS
        );
        List<Metric> metrics = List.of(new Metric("bytes", List.of(MetricStat.SUM, MetricStat.VALUE_COUNT, MetricStat.MAX)));

        List<Dimension> baseDims = List.of(
            dateDim,
            new OrdinalDimension("region"),
            new OrdinalDimension("tenant"),
            new OrdinalDimension("service"),
            new NumericDimension("status")
        );

        candidates = new ArrayList<>(numStarTrees);
        for (int i = 0; i < numStarTrees; i++) {
            List<Dimension> rotated = new ArrayList<>(baseDims.size());
            for (int j = 0; j < baseDims.size(); j++) {
                rotated.add(baseDims.get((i + j) % baseDims.size()));
            }
            Set<String> skipStar = (i % 2 == 0) ? Set.of("region") : Collections.emptySet();
            StarTreeFieldConfiguration config = new StarTreeFieldConfiguration(
                10_000,
                skipStar,
                StarTreeFieldConfiguration.StarTreeBuildMode.OFF_HEAP
            );
            String name = "star_tree_" + i;
            candidates.add(new StarTreeMapper.StarTreeFieldType(name, new StarTreeField(name, rotated, metrics, config)));
        }

        Map<String, List<DimensionFilter>> filterMap = new HashMap<>();
        filterMap.put("tenant", List.of(new ExactMatchDimFilter("tenant", List.of("acme"))));
        filterMap.put("status", List.of(new ExactMatchDimFilter("status", List.of(200))));
        filterMap.put(
            "@timestamp",
            List.of(new RangeMatchDimFilter("@timestamp", 1_700_000_000_000L, 1_700_086_400_000L, true, false, "@timestamp_day"))
        );
        multiDimFilter = new StarTreeFilter(filterMap);
        factories = null;
    }

    @Benchmark
    public void scoreAndSelectBestCandidate(Blackhole bh) {
        CompositeDataCubeFieldType best = null;
        long bestCost = Long.MAX_VALUE;
        for (CompositeDataCubeFieldType candidate : candidates) {
            long cost = StarTreeSelector.computeCost(candidate, multiDimFilter, factories);
            if (best == null || cost < bestCost || (cost == bestCost && candidate.name().compareTo(best.name()) < 0)) {
                best = candidate;
                bestCost = cost;
            }
        }
        bh.consume(best);
        bh.consume(bestCost);
    }
}
