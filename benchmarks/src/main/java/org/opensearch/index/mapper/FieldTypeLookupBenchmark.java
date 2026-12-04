/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.mapper;

import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link FieldTypeLookup#simpleMatchToFullName} on large mappings. Lives in the mapper package because
 * {@link FieldTypeLookup} is package-private.
 */
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@SuppressWarnings("unused") // invoked by benchmarking framework
public class FieldTypeLookupBenchmark {

    /** Fields are named {@code group_<i % GROUPS>.field_<i>}, so each group holds numFields / GROUPS fields. */
    private static final int GROUPS = 100;

    /** A lookup that has already served a lookup since its mapping update. */
    @State(Scope.Benchmark)
    public static class MatchState {
        @Param({ "1000", "10000", "30000" })
        public int numFields;

        /** A prefix pattern, a suffix pattern, and a literal prefix followed by a second wildcard. */
        @Param({ "group_7.*", "*.field_7", "group_7.*_7" })
        public String pattern;

        private FieldTypeLookup lookup;

        @Setup
        public void setup() {
            lookup = new FieldTypeLookup(fieldMappers(numFields), Collections.emptyList());
            lookup.simpleMatchToFullName(pattern);
        }
    }

    /** A new lookup for every invocation, as after a mapping update, constructed outside the measured time. */
    @State(Scope.Thread)
    public static class BuildState {
        @Param({ "1000", "10000", "30000" })
        public int numFields;

        private List<FieldMapper> fieldMappers;
        private FieldTypeLookup lookup;

        @Setup(Level.Trial)
        public void createFieldMappers() {
            fieldMappers = fieldMappers(numFields);
        }

        @Setup(Level.Invocation)
        public void createLookup() {
            lookup = new FieldTypeLookup(fieldMappers, Collections.emptyList());
        }
    }

    @Benchmark
    public Set<String> match(MatchState state) {
        return state.lookup.simpleMatchToFullName(state.pattern);
    }

    /**
     * The first prefix lookup on a new lookup, which sorts every matchable name once. A lookup is replaced only when
     * the mapping changes, so a node pays this once per mapping version of an index, not per request.
     */
    @Benchmark
    public Set<String> build(BuildState state) {
        return state.lookup.simpleMatchToFullName("group_7.*");
    }

    private static List<FieldMapper> fieldMappers(int numFields) {
        Mapper.BuilderContext context = new Mapper.BuilderContext(
            Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT.id).build(),
            new ContentPath()
        );
        List<FieldMapper> fieldMappers = new ArrayList<>(numFields);
        for (int i = 0; i < numFields; i++) {
            fieldMappers.add(new KeywordFieldMapper.Builder("group_" + (i % GROUPS) + ".field_" + i).build(context));
        }
        return fieldMappers;
    }
}
