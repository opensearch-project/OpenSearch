/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.benchmark.search.collapse;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterSortedDocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.grouping.CollapseTopFieldDocs;
import org.apache.lucene.search.grouping.CollapsingTopDocsCollector;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.NumberFieldMapper;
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
import java.io.UncheckedIOException;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Field-collapse collector microbenchmarks.
 * <p>
 * {@link KeywordNumeric} covers keyword vs numeric collapse (keyword caches
 * {@code SortedDocValues#lookupOrd} per segment ordinal). {@link MinCompetitiveScore} compares
 * min-competitive-score pruning ({@code totalHitsThreshold=0}) against the exhaustive path
 * ({@code Integer.MAX_VALUE}).
 *
 * <pre>
 * ./gradlew -p benchmarks run --args ' CollapsingTopDocsCollectorBenchmark'
 * </pre>
 */
public class CollapsingTopDocsCollectorBenchmark {

    @Fork(value = 1)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @State(Scope.Benchmark)
    public static class KeywordNumeric {
        @Param({ "16", "256", "4096" })
        public int cardinality;

        @Param({ "100000" })
        public int numDocs;

        @Param({ "keyword", "numeric" })
        public String collapseType;

        private Directory directory;
        private DirectoryReader reader;
        private IndexSearcher searcher;
        private MappedFieldType fieldType;
        private Sort sort;
        private boolean keyword;
        private int topN;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            keyword = "keyword".equals(collapseType);
            // Heap never fills, so every hit calls currentValue() (the lookupOrd path).
            topN = cardinality + 1;
            directory = new ByteBuffersDirectory();
            IndexWriterConfig iwc = new IndexWriterConfig();
            iwc.setRAMBufferSizeMB(256);
            try (IndexWriter writer = new IndexWriter(directory, iwc)) {
                Random random = new Random(42);
                BytesRef[] keywordValues = null;
                if (keyword) {
                    keywordValues = new BytesRef[cardinality];
                    for (int i = 0; i < cardinality; i++) {
                        // UUID-length values, closer to real collapse keys than "g0"
                        keywordValues[i] = new BytesRef(String.format(Locale.ROOT, "collapse-key-%032d", i));
                    }
                }
                Document doc = new Document();
                NumericDocValuesField sortField = new NumericDocValuesField("sort", 0);
                NumericDocValuesField numericGroup = new NumericDocValuesField("group", 0);
                SortedDocValuesField keywordGroup = new SortedDocValuesField("group", new BytesRef("placeholder"));
                doc.add(sortField);
                if (keyword) {
                    doc.add(keywordGroup);
                } else {
                    doc.add(numericGroup);
                }
                for (int i = 0; i < numDocs; i++) {
                    int group = random.nextInt(cardinality);
                    sortField.setLongValue(random.nextInt());
                    if (keyword) {
                        keywordGroup.setBytesValue(keywordValues[group]);
                    } else {
                        numericGroup.setLongValue(group);
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            reader = DirectoryReader.open(directory);
            if (reader.leaves().size() != 1) {
                throw new IllegalStateException("expected 1 segment after forceMerge, got " + reader.leaves().size());
            }
            searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            sort = new Sort(new SortField("sort", SortField.Type.INT));
            fieldType = keyword
                ? new KeywordFieldMapper.KeywordFieldType("group")
                : new NumberFieldMapper.NumberFieldType("group", NumberFieldMapper.NumberType.LONG);
            if (keyword) {
                verifyLookupOrdCounts();
            }
        }

        private void verifyLookupOrdCounts() throws IOException {
            AtomicInteger lookups = new AtomicInteger();
            DirectoryReader countingReader = new CountingLookupOrdDirectoryReader(reader, lookups, "group");
            IndexSearcher countingSearcher = new IndexSearcher(countingReader);
            countingSearcher.setQueryCache(null);
            CollapsingTopDocsCollector<?> collector = CollapsingTopDocsCollector.createKeyword("group", fieldType, sort, topN);
            countingSearcher.search(new MatchAllDocsQuery(), collector);
            CollapseTopFieldDocs topDocs = collector.getTopDocs();
            if (topDocs.scoreDocs.length != cardinality) {
                throw new IllegalStateException("expected " + cardinality + " collapsed hits, got " + topDocs.scoreDocs.length);
            }
            if (topDocs.totalHits.value() != numDocs) {
                throw new IllegalStateException("expected " + numDocs + " total hits, got " + topDocs.totalHits.value());
            }
            int actual = lookups.get();
            if (actual != cardinality) {
                throw new IllegalStateException(
                    "lookupOrd calls=" + actual + " expected=" + cardinality + " (numDocs=" + numDocs + ", cardinality=" + cardinality + ")"
                );
            }
            // Do not close countingReader: FilterDirectoryReader.close() would close the inner reader.
        }

        @TearDown(Level.Trial)
        public void teardown() throws IOException {
            reader.close();
            directory.close();
        }

        @Benchmark
        public CollapseTopFieldDocs collapse() {
            CollapsingTopDocsCollector<?> collector = keyword
                ? CollapsingTopDocsCollector.createKeyword("group", fieldType, sort, topN)
                : CollapsingTopDocsCollector.createNumeric("group", fieldType, sort, topN);
            try {
                searcher.search(new MatchAllDocsQuery(), collector);
                return collector.getTopDocs();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    @Fork(value = 1)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @State(Scope.Benchmark)
    public static class MinCompetitiveScore {
        @Param({ "100000" })
        public int numDocs;

        @Param({ "100" })
        public int numGroups;

        @Param({ "10" })
        public int topN;

        /**
         * 0 enables min-competitive-score pruning as soon as the group heap is full.
         * {@link Integer#MAX_VALUE} forces an accurate hit count and disables pruning.
         */
        @Param({ "0", "2147483647" })
        public int totalHitsThreshold;

        private Directory directory;
        private DirectoryReader reader;
        private IndexSearcher searcher;
        private Query query;
        private MappedFieldType fieldType;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            directory = new ByteBuffersDirectory();
            IndexWriterConfig iwc = new IndexWriterConfig();
            try (IndexWriter writer = new IndexWriter(directory, iwc)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(new NumericDocValuesField("group", i % numGroups));
                    int tf = (i % 32) + 1;
                    for (int j = 0; j < tf; j++) {
                        doc.add(new TextField("text", "term", Field.Store.NO));
                    }
                    writer.addDocument(doc);
                }
                writer.commit();
            }
            reader = DirectoryReader.open(directory);
            searcher = new IndexSearcher(reader);
            query = new TermQuery(new Term("text", "term"));
            fieldType = new NumberFieldMapper.NumberFieldType("group", NumberFieldMapper.NumberType.LONG);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            reader.close();
            directory.close();
        }

        @Benchmark
        public void collapseByScore(Blackhole bh) throws IOException {
            CollapsingTopDocsCollector<?> collector = CollapsingTopDocsCollector.createNumeric(
                "group",
                fieldType,
                Sort.RELEVANCE,
                topN,
                totalHitsThreshold
            );
            searcher.search(query, collector);
            bh.consume(collector.getTopDocs());
        }
    }

    private static final class CountingLookupOrdDirectoryReader extends FilterDirectoryReader {
        private final AtomicInteger lookupOrdCalls;
        private final String field;

        CountingLookupOrdDirectoryReader(DirectoryReader in, AtomicInteger lookupOrdCalls, String field) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new FilterLeafReader(reader) {
                        @Override
                        public SortedDocValues getSortedDocValues(String fieldName) throws IOException {
                            SortedDocValues dv = super.getSortedDocValues(fieldName);
                            if (dv == null || field.equals(fieldName) == false) {
                                return dv;
                            }
                            return new FilterSortedDocValues(dv) {
                                @Override
                                public BytesRef lookupOrd(int ord) throws IOException {
                                    lookupOrdCalls.incrementAndGet();
                                    return super.lookupOrd(ord);
                                }
                            };
                        }

                        @Override
                        public CacheHelper getCoreCacheHelper() {
                            return in.getCoreCacheHelper();
                        }

                        @Override
                        public CacheHelper getReaderCacheHelper() {
                            return in.getReaderCacheHelper();
                        }
                    };
                }
            });
            this.lookupOrdCalls = lookupOrdCalls;
            this.field = field;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new CountingLookupOrdDirectoryReader(in, lookupOrdCalls, field);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }
}
