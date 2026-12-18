/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.bucket.terms;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.opensearch.index.mapper.HllFieldMapper;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.NumberFieldMapper;
import org.opensearch.search.aggregations.AggregatorTestCase;
import org.opensearch.search.aggregations.support.CoreValuesSourceType;
import org.opensearch.search.aggregations.support.MultiTermsValuesSourceConfig;
import org.opensearch.search.aggregations.support.ValuesSourceType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static java.util.Arrays.asList;

/**
 * End-to-end tests for the packed-ordinal multi_terms path: correctness against the bytes-based
 * path, strategy selection and fallback, and edge cases (multi-valued fields, min_doc_count=0,
 * missing values, include/exclude).
 */
public class MultiTermsOrdinalOptimizationTests extends AggregatorTestCase {

    private static final String KW_FIELD_1 = "kw1";
    private static final String KW_FIELD_2 = "kw2";
    private static final String KW_FIELD_3 = "kw3";
    private static final String INT_FIELD = "int_val";

    private MappedFieldType[] allFieldTypes() {
        return new MappedFieldType[] {
            new KeywordFieldMapper.KeywordFieldType(KW_FIELD_1),
            new KeywordFieldMapper.KeywordFieldType(KW_FIELD_2),
            new KeywordFieldMapper.KeywordFieldType(KW_FIELD_3),
            new NumberFieldMapper.NumberFieldType(INT_FIELD, NumberFieldMapper.NumberType.INTEGER) };
    }

    private MultiTermsValuesSourceConfig kwConfig(String field) {
        return new MultiTermsValuesSourceConfig.Builder().setFieldName(field).build();
    }

    private MultiTermsValuesSourceConfig intConfig() {
        return new MultiTermsValuesSourceConfig.Builder().setFieldName(INT_FIELD).build();
    }

    /**
     * Test with 2 keyword fields — exercises the PackedOrdinalBucketOrds (single-long) path.
     * Indexes random documents with 2 keyword fields, runs multi_terms aggregation,
     * and verifies results match expected bucket keys and doc counts.
     */
    public void testTwoKeywordFieldsPairPackingPath() throws IOException {
        int numDistinctValues = randomIntBetween(3, 15);
        String[] values = new String[numDistinctValues];
        for (int i = 0; i < numDistinctValues; i++) {
            values[i] = randomAlphaOfLength(randomIntBetween(3, 10));
        }

        int numDocs = randomIntBetween(20, 100);
        Map<String, Long> expectedCounts = new HashMap<>();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int i = 0; i < numDocs; i++) {
                String v1 = values[randomIntBetween(0, numDistinctValues - 1)];
                String v2 = values[randomIntBetween(0, numDistinctValues - 1)];
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(v1)));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef(v2)));
                iw.addDocument(doc);
                expectedCounts.merge(v1 + "|" + v2, 1L, Long::sum);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(numDistinctValues * numDistinctValues + 10);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                // Verify every bucket matches expected counts
                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    List<Object> key = bucket.getKey();
                    assertEquals("Each bucket key should have 2 elements", 2, key.size());
                    String compositeKey = key.get(0) + "|" + key.get(1);
                    actualCounts.put(compositeKey, bucket.getDocCount());
                }

                assertEquals("Bucket count mismatch", expectedCounts.size(), actualCounts.size());
                for (Map.Entry<String, Long> entry : expectedCounts.entrySet()) {
                    assertEquals("Doc count mismatch for key " + entry.getKey(), entry.getValue(), actualCounts.get(entry.getKey()));
                }
            }
        }
    }

    /**
     * Test with 3 keyword fields — exercises the PackedOrdinalBucketOrds (single-long) path.
     * Indexes random documents with 3 keyword fields, runs multi_terms aggregation,
     * and verifies results match expected bucket keys and doc counts.
     */
    public void testThreeKeywordFieldsPackedOrdinalsPath() throws IOException {
        int numDistinctValues = randomIntBetween(2, 8);
        String[] values = new String[numDistinctValues];
        for (int i = 0; i < numDistinctValues; i++) {
            values[i] = randomAlphaOfLength(randomIntBetween(3, 10));
        }

        int numDocs = randomIntBetween(20, 80);
        Map<String, Long> expectedCounts = new HashMap<>();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int i = 0; i < numDocs; i++) {
                String v1 = values[randomIntBetween(0, numDistinctValues - 1)];
                String v2 = values[randomIntBetween(0, numDistinctValues - 1)];
                String v3 = values[randomIntBetween(0, numDistinctValues - 1)];
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(v1)));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef(v2)));
                doc.add(new SortedDocValuesField(KW_FIELD_3, new BytesRef(v3)));
                iw.addDocument(doc);
                expectedCounts.merge(v1 + "|" + v2 + "|" + v3, 1L, Long::sum);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2), kwConfig(KW_FIELD_3))
                ).size(numDistinctValues * numDistinctValues * numDistinctValues + 10);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    List<Object> key = bucket.getKey();
                    assertEquals("Each bucket key should have 3 elements", 3, key.size());
                    String compositeKey = key.get(0) + "|" + key.get(1) + "|" + key.get(2);
                    actualCounts.put(compositeKey, bucket.getDocCount());
                }

                assertEquals("Bucket count mismatch", expectedCounts.size(), actualCounts.size());
                for (Map.Entry<String, Long> entry : expectedCounts.entrySet()) {
                    assertEquals("Doc count mismatch for key " + entry.getKey(), entry.getValue(), actualCounts.get(entry.getKey()));
                }
            }
        }
    }

    /**
     * Test with mixed keyword + numeric fields — exercises the BytesKeyedBucketOrds fallback path.
     * Verifies that when not all fields are WithOrdinals, the aggregation still produces correct results.
     */
    public void testMixedKeywordAndNumericFallbackPath() throws IOException {
        int numDistinctKw = randomIntBetween(3, 10);
        String[] kwValues = new String[numDistinctKw];
        for (int i = 0; i < numDistinctKw; i++) {
            kwValues[i] = randomAlphaOfLength(randomIntBetween(3, 8));
        }

        int numDocs = randomIntBetween(20, 80);
        Map<String, Long> expectedCounts = new HashMap<>();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int i = 0; i < numDocs; i++) {
                String kw1 = kwValues[randomIntBetween(0, numDistinctKw - 1)];
                int intVal = randomIntBetween(1, 5);
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(kw1)));
                doc.add(new NumericDocValuesField(INT_FIELD, intVal));
                iw.addDocument(doc);
                expectedCounts.merge(kw1 + "|" + intVal, 1L, Long::sum);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), intConfig())
                ).size(numDistinctKw * 5 + 10);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    List<Object> key = bucket.getKey();
                    assertEquals("Each bucket key should have 2 elements", 2, key.size());
                    String compositeKey = key.get(0) + "|" + key.get(1);
                    actualCounts.put(compositeKey, bucket.getDocCount());
                }

                assertEquals("Bucket count mismatch", expectedCounts.size(), actualCounts.size());
                for (Map.Entry<String, Long> entry : expectedCounts.entrySet()) {
                    assertEquals("Doc count mismatch for key " + entry.getKey(), entry.getValue(), actualCounts.get(entry.getKey()));
                }
            }
        }
    }

    /**
     * Test equivalence between ordinal path (2 keyword fields) and fallback path (keyword + int)
     * using the same underlying data. Indexes documents with both keyword and numeric representations,
     * then compares the sorted bucket results from both paths.
     */
    public void testOrdinalPathEquivalentToFallbackPath() throws IOException {
        // Use deterministic values so we can compare across paths
        String[] kw1Values = { "alpha", "beta", "gamma" };
        String[] kw2Values = { "one", "two", "three" };
        // Map kw2 values to integers for the fallback path
        Map<String, Integer> kw2ToInt = new HashMap<>();
        kw2ToInt.put("one", 1);
        kw2ToInt.put("two", 2);
        kw2ToInt.put("three", 3);

        int numDocs = randomIntBetween(30, 100);
        List<int[]> docChoices = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            docChoices.add(new int[] { randomIntBetween(0, 2), randomIntBetween(0, 2) });
        }

        // Run ordinal path: 2 keyword fields
        List<String> ordinalBuckets;
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int[] choice : docChoices) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(kw1Values[choice[0]])));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef(kw2Values[choice[1]])));
                iw.addDocument(doc);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(100);
                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                ordinalBuckets = bucketsToSortedStrings(result);
            }
        }

        // Run fallback path: keyword + int (forces BytesKeyedBucketOrds)
        List<String> fallbackBuckets;
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int[] choice : docChoices) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(kw1Values[choice[0]])));
                doc.add(new NumericDocValuesField(INT_FIELD, kw2ToInt.get(kw2Values[choice[1]])));
                iw.addDocument(doc);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), intConfig())
                ).size(100);
                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                // Convert int keys to the kw2 equivalent for comparison
                fallbackBuckets = new ArrayList<>();
                Map<Long, String> intToKw2 = new HashMap<>();
                intToKw2.put(1L, "one");
                intToKw2.put(2L, "two");
                intToKw2.put(3L, "three");
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    String kw = (String) bucket.getKey().get(0);
                    String mapped = intToKw2.get(bucket.getKey().get(1));
                    fallbackBuckets.add(kw + "|" + mapped + "=" + bucket.getDocCount());
                }
                fallbackBuckets.sort(Comparator.naturalOrder());
            }
        }

        assertEquals("Ordinal and fallback paths should produce equivalent results", ordinalBuckets, fallbackBuckets);
    }

    /**
     * Test with high-cardinality fields to exercise the ordinal path with many distinct values.
     * Verifies correct results regardless of which internal packing path is used.
     */
    public void testHighCardinalityKeywordFields() throws IOException {
        // Generate enough distinct values to exercise the ordinal path with higher cardinality
        int numDistinct = randomIntBetween(50, 200);
        String[] values = new String[numDistinct];
        for (int i = 0; i < numDistinct; i++) {
            values[i] = String.format(Locale.ROOT, "%05d_%s", i, randomAlphaOfLength(5));
        }

        int numDocs = randomIntBetween(100, 300);
        Map<String, Long> expectedCounts = new HashMap<>();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (int i = 0; i < numDocs; i++) {
                String v1 = values[randomIntBetween(0, numDistinct - 1)];
                String v2 = values[randomIntBetween(0, numDistinct - 1)];
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(v1)));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef(v2)));
                iw.addDocument(doc);
                expectedCounts.merge(v1 + "|" + v2, 1L, Long::sum);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                // Use a large size to capture all buckets
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(expectedCounts.size() + 10);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    List<Object> key = bucket.getKey();
                    assertEquals(2, key.size());
                    String compositeKey = key.get(0) + "|" + key.get(1);
                    actualCounts.put(compositeKey, bucket.getDocCount());
                }

                assertEquals("Bucket count mismatch for high-cardinality test", expectedCounts.size(), actualCounts.size());
                for (Map.Entry<String, Long> entry : expectedCounts.entrySet()) {
                    assertEquals("Doc count mismatch for key " + entry.getKey(), entry.getValue(), actualCounts.get(entry.getKey()));
                }
            }
        }
    }

    /**
     * Test with multi-valued keyword fields (SortedSetDocValuesField) to verify
     * the cartesian product is correctly generated in the ordinal path.
     */
    public void testMultiValuedKeywordFieldsOrdinalPath() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);

            // Doc 1: kw1=[a,b], kw2=[x] → buckets: (a,x), (b,x)
            Document doc1 = new Document();
            doc1.add(new SortedSetDocValuesField(KW_FIELD_1, new BytesRef("a")));
            doc1.add(new SortedSetDocValuesField(KW_FIELD_1, new BytesRef("b")));
            doc1.add(new SortedSetDocValuesField(KW_FIELD_2, new BytesRef("x")));
            iw.addDocument(doc1);

            // Doc 2: kw1=[a], kw2=[x,y] → buckets: (a,x), (a,y)
            Document doc2 = new Document();
            doc2.add(new SortedSetDocValuesField(KW_FIELD_1, new BytesRef("a")));
            doc2.add(new SortedSetDocValuesField(KW_FIELD_2, new BytesRef("x")));
            doc2.add(new SortedSetDocValuesField(KW_FIELD_2, new BytesRef("y")));
            iw.addDocument(doc2);

            // Doc 3: kw1=[b], kw2=[y] → buckets: (b,y)
            Document doc3 = new Document();
            doc3.add(new SortedSetDocValuesField(KW_FIELD_1, new BytesRef("b")));
            doc3.add(new SortedSetDocValuesField(KW_FIELD_2, new BytesRef("y")));
            iw.addDocument(doc3);

            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(100);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    String compositeKey = bucket.getKey().get(0) + "|" + bucket.getKey().get(1);
                    actualCounts.put(compositeKey, bucket.getDocCount());
                }

                // Expected: (a,x)=2, (a,y)=1, (b,x)=1, (b,y)=1
                assertEquals(Long.valueOf(2), actualCounts.get("a|x"));
                assertEquals(Long.valueOf(1), actualCounts.get("a|y"));
                assertEquals(Long.valueOf(1), actualCounts.get("b|x"));
                assertEquals(Long.valueOf(1), actualCounts.get("b|y"));
                assertEquals(4, actualCounts.size());
            }
        }
    }

    /**
     * Verify that 2 keyword fields select the PackedOrdinalBucketOrds strategy (single-long path).
     */
    public void testStrategySelectionTwoKeywordFields() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            Document doc = new Document();
            doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("a")));
            doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("b")));
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                );

                // Assert the packed-ordinal (single-long) strategy is actually selected — result
                // correctness alone would also hold on the byte-key fallback path.
                MultiTermsBucketOrds strategy = ((MultiTermsAggregator) createAggregator(builder, searcher, allFieldTypes()))
                    .getOrdinalBucketOrds();
                assertNotNull("two keyword fields should select the packed-ordinal path", strategy);
                assertTrue(
                    "low-cardinality fields should use the single-long path",
                    ((PackedOrdinalBucketOrds) strategy).isSingleLongPath()
                );

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                // Verify the ordinal path produced correct results (1 bucket with count 1)
                assertEquals(1, result.getBuckets().size());
                InternalMultiTerms.Bucket bucket = result.getBuckets().get(0);
                assertEquals("a", bucket.getKey().get(0));
                assertEquals("b", bucket.getKey().get(1));
                assertEquals(1, bucket.getDocCount());
            }
        }
    }

    /**
     * Verify that 3 keyword fields select the PackedOrdinalBucketOrds strategy (single-long path for low cardinality).
     */
    public void testStrategySelectionThreeKeywordFields() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            Document doc = new Document();
            doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("a")));
            doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("b")));
            doc.add(new SortedDocValuesField(KW_FIELD_3, new BytesRef("c")));
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2), kwConfig(KW_FIELD_3))
                );

                MultiTermsBucketOrds strategy = ((MultiTermsAggregator) createAggregator(builder, searcher, allFieldTypes()))
                    .getOrdinalBucketOrds();
                assertNotNull("three keyword fields should select the packed-ordinal path", strategy);
                assertTrue(
                    "low-cardinality fields should use the single-long path",
                    ((PackedOrdinalBucketOrds) strategy).isSingleLongPath()
                );

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                assertEquals(1, result.getBuckets().size());
                InternalMultiTerms.Bucket bucket = result.getBuckets().get(0);
                assertEquals("a", bucket.getKey().get(0));
                assertEquals("b", bucket.getKey().get(1));
                assertEquals("c", bucket.getKey().get(2));
                assertEquals(1, bucket.getDocCount());
            }
        }
    }

    /**
     * Verify that mixed keyword + numeric fields fall back to the bytes-based path and still produce correct results.
     */
    public void testStrategySelectionMixedFieldsFallback() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            Document doc = new Document();
            doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("a")));
            doc.add(new NumericDocValuesField(INT_FIELD, 42));
            iw.addDocument(doc);
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), intConfig())
                );

                // A non-ordinal (numeric) field must force the byte-key fallback: no ordinal strategy.
                assertNull(
                    "mixed keyword+numeric fields must fall back to the byte-key path",
                    ((MultiTermsAggregator) createAggregator(builder, searcher, allFieldTypes())).getOrdinalBucketOrds()
                );

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                assertEquals(1, result.getBuckets().size());
                InternalMultiTerms.Bucket bucket = result.getBuckets().get(0);
                assertEquals("a", bucket.getKey().get(0));
                assertEquals(42L, bucket.getKey().get(1));
                assertEquals(1, bucket.getDocCount());
            }
        }
    }

    /**
     * Regression test for the include/exclude gate: an all-keyword multi_terms carrying an
     * {@code exclude} filter must fall back to the byte-key path (which applies the filter) instead of
     * the ordinal path (which bypasses per-field filters). Asserts both the strategy fallback and that
     * the excluded term is absent from the results.
     */
    public void testIncludeExcludeForcesByteKeyFallback() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            for (String v1 : new String[] { "alpha", "beta" }) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef(v1)));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("x")));
                iw.addDocument(doc);
            }
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                // Exclude "beta" on the first field.
                MultiTermsValuesSourceConfig kw1WithExclude = new MultiTermsValuesSourceConfig.Builder().setFieldName(KW_FIELD_1)
                    .setIncludeExclude(new IncludeExclude(null, "beta"))
                    .build();
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kw1WithExclude, kwConfig(KW_FIELD_2))
                ).size(100);

                // A field carrying include/exclude must not take the ordinal path.
                assertNull(
                    "include/exclude must force the byte-key fallback",
                    ((MultiTermsAggregator) createAggregator(builder, searcher, allFieldTypes())).getOrdinalBucketOrds()
                );

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());
                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    actualCounts.put(bucket.getKey().get(0) + "|" + bucket.getKey().get(1), bucket.getDocCount());
                }
                // "beta|x" is filtered out; only "alpha|x" survives.
                assertEquals("Excluded term must not appear", 1, actualCounts.size());
                assertEquals(Long.valueOf(1), actualCounts.get("alpha|x"));
                assertNull("beta must be excluded", actualCounts.get("beta|x"));
            }
        }
    }

    /**
     * Test with min_doc_count=0 on the ordinal path. The {@code alpha|y} combination is indexed but
     * excluded from the query, so it collects zero matching docs; {@code collectZeroDocOrdinals} must
     * still surface it as an explicit zero-count bucket (the fill path scans every doc, ignoring the
     * query).
     */
    public void testMinDocCountZeroOrdinalPath() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            // Two docs that match the query (filter=1) and are counted normally.
            Document doc1 = new Document();
            doc1.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("alpha")));
            doc1.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("x")));
            doc1.add(new IntPoint("filter", 1));
            iw.addDocument(doc1);
            Document doc2 = new Document();
            doc2.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("beta")));
            doc2.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("x")));
            doc2.add(new IntPoint("filter", 1));
            iw.addDocument(doc2);
            // The alpha|y combination exists in the index but is excluded by the query (filter=0).
            // With min_doc_count=0 it must still appear as a zero-count bucket via the zero-doc fill.
            Document doc3 = new Document();
            doc3.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("alpha")));
            doc3.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("y")));
            doc3.add(new IntPoint("filter", 0));
            iw.addDocument(doc3);
            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(100).minDocCount(0);

                // Query matches only filter=1 docs, so alpha|y collects no matching documents.
                InternalMultiTerms result = searchAndReduce(searcher, IntPoint.newExactQuery("filter", 1), builder, allFieldTypes());

                Map<String, Long> actualCounts = new HashMap<>();
                for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
                    actualCounts.put(bucket.getKey().get(0) + "|" + bucket.getKey().get(1), bucket.getDocCount());
                }
                assertEquals(Long.valueOf(1), actualCounts.get("alpha|x"));
                assertEquals(Long.valueOf(1), actualCounts.get("beta|x"));
                // The excluded combination must be present as an explicit zero-count bucket.
                assertTrue("Expected zero-doc bucket alpha|y to be present", actualCounts.containsKey("alpha|y"));
                assertEquals("alpha|y must be a zero-count bucket", Long.valueOf(0), actualCounts.get("alpha|y"));
            }
        }
    }

    /**
     * Test that a nested multi_terms (inside a parent terms agg) produces correct per-parent-bucket
     * results. Sub-aggregations have {@code CardinalityUpperBound.MANY}, but the single-long path uses
     * {@link LongKeyedBucketOrds}, which keys by owning bucket, so low-cardinality fields still use the
     * packed-ordinal path here — only the two-long path falls back under MANY (see
     * {@code PackedOrdinalBucketOrdsTests#testCreateTwoLongFallsBackUnderManyCardinality}).
     */
    public void testNestedMultiTermsCorrectPerParentBucket() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);

            // category=tech, kw1=search, kw2=fast
            for (int i = 0; i < 3; i++) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField("category", new BytesRef("tech")));
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("search")));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("fast")));
                iw.addDocument(doc);
            }
            // category=tech, kw1=storage, kw2=large
            for (int i = 0; i < 2; i++) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField("category", new BytesRef("tech")));
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("storage")));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("large")));
                iw.addDocument(doc);
            }
            // category=finance, kw1=search, kw2=fast
            for (int i = 0; i < 4; i++) {
                Document doc = new Document();
                doc.add(new SortedDocValuesField("category", new BytesRef("finance")));
                doc.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("search")));
                doc.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("fast")));
                iw.addDocument(doc);
            }
            iw.close();

            MappedFieldType categoryType = new KeywordFieldMapper.KeywordFieldType("category");
            MappedFieldType[] fieldTypes = new MappedFieldType[] {
                categoryType,
                new KeywordFieldMapper.KeywordFieldType(KW_FIELD_1),
                new KeywordFieldMapper.KeywordFieldType(KW_FIELD_2) };

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);

                // Outer terms agg on "category", inner multi_terms on kw1 × kw2
                TermsAggregationBuilder outer = new TermsAggregationBuilder("outer").field("category")
                    .size(10)
                    .subAggregation(
                        new MultiTermsAggregationBuilder("inner").terms(asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))).size(10)
                    );

                org.opensearch.search.aggregations.bucket.terms.Terms outerResult = searchAndReduce(
                    searcher,
                    MatchAllDocsQuery.INSTANCE,
                    outer,
                    fieldTypes
                );

                // Verify outer buckets
                assertEquals(2, outerResult.getBuckets().size());
                for (org.opensearch.search.aggregations.bucket.terms.Terms.Bucket outerBucket : outerResult.getBuckets()) {
                    InternalMultiTerms innerResult = outerBucket.getAggregations().get("inner");
                    assertNotNull(innerResult);

                    if ("tech".equals(outerBucket.getKeyAsString())) {
                        assertEquals("tech should have 5 docs", 5, outerBucket.getDocCount());
                        assertEquals("tech inner should have 2 buckets", 2, innerResult.getBuckets().size());
                        Map<String, Long> innerCounts = new HashMap<>();
                        for (InternalMultiTerms.Bucket b : innerResult.getBuckets()) {
                            innerCounts.put(b.getKey().get(0) + "|" + b.getKey().get(1), b.getDocCount());
                        }
                        assertEquals(Long.valueOf(3), innerCounts.get("search|fast"));
                        assertEquals(Long.valueOf(2), innerCounts.get("storage|large"));
                    } else {
                        assertEquals("finance", outerBucket.getKeyAsString());
                        assertEquals("finance should have 4 docs", 4, outerBucket.getDocCount());
                        assertEquals("finance inner should have 1 bucket", 1, innerResult.getBuckets().size());
                        InternalMultiTerms.Bucket b = innerResult.getBuckets().get(0);
                        assertEquals("search", b.getKey().get(0));
                        assertEquals("fast", b.getKey().get(1));
                        assertEquals(4, b.getDocCount());
                    }
                }
            }
        }
    }

    /**
     * Test that missing values in a field correctly cause the document to be skipped
     * when using the ordinal collection path.
     */
    public void testMissingValueDocumentSkippedOnOrdinalPath() throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);

            // Doc with both fields present
            Document docComplete = new Document();
            docComplete.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("a")));
            docComplete.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("x")));
            iw.addDocument(docComplete);

            // Doc with only field1 — should be skipped (no kw2 value)
            Document docMissingField2 = new Document();
            docMissingField2.add(new SortedDocValuesField(KW_FIELD_1, new BytesRef("b")));
            iw.addDocument(docMissingField2);

            // Doc with only field2 — should be skipped (no kw1 value)
            Document docMissingField1 = new Document();
            docMissingField1.add(new SortedDocValuesField(KW_FIELD_2, new BytesRef("y")));
            iw.addDocument(docMissingField1);

            iw.close();

            try (DirectoryReader unwrapped = DirectoryReader.open(directory); IndexReader reader = wrapDirectoryReader(unwrapped)) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MultiTermsAggregationBuilder builder = new MultiTermsAggregationBuilder("test_agg").terms(
                    asList(kwConfig(KW_FIELD_1), kwConfig(KW_FIELD_2))
                ).size(10);

                InternalMultiTerms result = searchAndReduce(searcher, MatchAllDocsQuery.INSTANCE, builder, allFieldTypes());

                // Only the complete doc should produce a bucket
                assertEquals("Only 1 bucket for the complete doc", 1, result.getBuckets().size());
                InternalMultiTerms.Bucket bucket = result.getBuckets().get(0);
                assertEquals("a", bucket.getKey().get(0));
                assertEquals("x", bucket.getKey().get(1));
                assertEquals(1, bucket.getDocCount());
            }
        }
    }

    /**
     * Convert InternalMultiTerms buckets to a sorted list of "key=count" strings for comparison.
     */
    private List<String> bucketsToSortedStrings(InternalMultiTerms result) {
        List<String> bucketStrings = new ArrayList<>();
        for (InternalMultiTerms.Bucket bucket : result.getBuckets()) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < bucket.getKey().size(); i++) {
                if (i > 0) {
                    sb.append("|");
                }
                sb.append(bucket.getKey().get(i));
            }
            sb.append("=").append(bucket.getDocCount());
            bucketStrings.add(sb.toString());
        }
        bucketStrings.sort(Comparator.naturalOrder());
        return bucketStrings;
    }

    @Override
    protected List<ValuesSourceType> getSupportedValuesSourceTypes() {
        return List.of(
            CoreValuesSourceType.NUMERIC,
            CoreValuesSourceType.BYTES,
            CoreValuesSourceType.IP,
            CoreValuesSourceType.DATE,
            CoreValuesSourceType.BOOLEAN
        );
    }

    @Override
    protected List<String> unsupportedMappedFieldTypes() {
        return List.of(HllFieldMapper.CONTENT_TYPE);
    }

    @Override
    protected org.opensearch.search.aggregations.AggregationBuilder createAggBuilderForTypeTest(
        MappedFieldType fieldType,
        String fieldName
    ) {
        return new MultiTermsAggregationBuilder("_name").terms(asList(kwConfig(fieldName), kwConfig(fieldName)));
    }
}
