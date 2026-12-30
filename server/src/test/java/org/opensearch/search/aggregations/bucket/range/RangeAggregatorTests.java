/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.search.aggregations.bucket.range;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.opensearch.common.CheckedConsumer;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.NumberFieldMapper.NumberFieldType;
import org.opensearch.index.mapper.NumberFieldMapper.NumberType;
import org.opensearch.index.mapper.ParseContext.Document;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.AggregatorTestCase;
import org.opensearch.search.aggregations.CardinalityUpperBound;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.metrics.AvgAggregationBuilder;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator;
import org.opensearch.search.aggregations.support.AggregationInspectionHelper;

import java.io.IOException;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static java.util.Collections.singleton;
import static org.opensearch.test.InternalAggregationTestCase.DEFAULT_MAX_BUCKETS;
import static org.hamcrest.Matchers.equalTo;

public class RangeAggregatorTests extends AggregatorTestCase {

    private static final String NUMBER_FIELD_NAME = "number";
    private static final String DATE_FIELD_NAME = "date";

    public void testNoMatchingField() throws IOException {
        testCase(MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField("bogus_field_name", 7)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("bogus_field_name", 2)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("bogus_field_name", 3)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(2, ranges.size());
            assertEquals(0, ranges.get(0).getDocCount());
            assertEquals(0, ranges.get(1).getDocCount());
            assertFalse(AggregationInspectionHelper.hasValue(range));
        });
    }

    public void testMatchesSortedNumericDocValues() throws IOException {
        testCase(MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 2)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 3)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(2, ranges.size());
            assertEquals(2, ranges.get(0).getDocCount());
            assertEquals(0, ranges.get(1).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        });
    }

    public void testMatchesNumericDocValues() throws IOException {
        testCase(MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 2)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 3)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(2, ranges.size());
            assertEquals(2, ranges.get(0).getDocCount());
            assertEquals(0, ranges.get(1).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        });
    }

    public void testDateFieldMillisecondResolution() throws IOException {
        DateFieldMapper.DateFieldType fieldType = new DateFieldMapper.DateFieldType(DATE_FIELD_NAME);

        long milli1 = ZonedDateTime.of(2015, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();
        long milli2 = ZonedDateTime.of(2016, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();

        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME)
            .addRange(milli1 - 1, milli1 + 1);

        testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli1)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli2)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(1, ranges.size());
            assertEquals(1, ranges.get(0).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, fieldType);
    }

    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/57651")
    public void testDateFieldNanosecondResolution() throws IOException {
        DateFieldMapper.DateFieldType fieldType = new DateFieldMapper.DateFieldType(
            DATE_FIELD_NAME,
            true,
            false,
            true,
            DateFieldMapper.getDefaultDateTimeFormatter(),
            DateFieldMapper.Resolution.NANOSECONDS,
            null,
            Collections.emptyMap()
        );

        // These values should work because aggs scale nanosecond up to millisecond always.
        long milli1 = ZonedDateTime.of(2015, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();
        long milli2 = ZonedDateTime.of(2016, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();

        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME)
            .addRange(milli1 - 1, milli1 + 1);

        testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli1)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli2)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(1, ranges.size());
            assertEquals(1, ranges.get(0).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, fieldType);
    }

    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/57651")
    public void testMissingDateWithDateField() throws IOException {
        DateFieldMapper.DateFieldType fieldType = new DateFieldMapper.DateFieldType(
            DATE_FIELD_NAME,
            true,
            false,
            true,
            DateFieldMapper.getDefaultDateTimeFormatter(),
            DateFieldMapper.Resolution.NANOSECONDS,
            null,
            Collections.emptyMap()
        );

        // These values should work because aggs scale nanosecond up to millisecond always.
        long milli1 = ZonedDateTime.of(2015, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();
        long milli2 = ZonedDateTime.of(2016, 11, 13, 16, 14, 34, 0, ZoneOffset.UTC).toInstant().toEpochMilli();

        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME)
            .missing("2015-11-13T16:14:34")
            .addRange(milli1 - 1, milli1 + 1);

        testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli1)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(DATE_FIELD_NAME, milli2)));
            // Missing will apply to this document
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 7)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(1, ranges.size());
            assertEquals(2, ranges.get(0).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, fieldType);
    }

    public void testMissingDateWithNumberField() throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(NUMBER_FIELD_NAME)
            .addRange(-2d, 5d)
            .missing("1979-01-01T00:00:00");

        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        expectThrows(NumberFormatException.class, () -> testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 1)));
        }, range -> fail("Should have thrown exception"), fieldType));
    }

    public void testUnmappedWithMissingNumber() throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field("does_not_exist")
            .addRange(-2d, 5d)
            .missing(0L);

        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 1)));
        }, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(1, ranges.size());
            assertEquals(2, ranges.get(0).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, fieldType);
    }

    public void testUnmappedWithMissingDate() throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field("does_not_exist")
            .addRange(-2d, 5d)
            .missing("2020-02-13T10:11:12");

        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        expectThrows(NumberFormatException.class, () -> testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 1)));
        }, range -> fail("Should have thrown exception"), fieldType));
    }

    public void testUnsupportedType() {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field("not_a_number").addRange(-2d, 5d);

        MappedFieldType fieldType = new KeywordFieldMapper.KeywordFieldType("not_a_number");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
                iw.addDocument(singleton(new SortedSetDocValuesField("string", new BytesRef("foo"))));
            }, range -> fail("Should have thrown exception"), fieldType)
        );
        assertEquals("Field [not_a_number] of type [keyword] is not supported for aggregation [range]", e.getMessage());
    }

    public void testBadMissingField() {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(NUMBER_FIELD_NAME)
            .addRange(-2d, 5d)
            .missing("bogus");

        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        expectThrows(NumberFormatException.class, () -> testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 1)));
        }, range -> fail("Should have thrown exception"), fieldType));
    }

    public void testUnmappedWithBadMissingField() {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field("does_not_exist")
            .addRange(-2d, 5d)
            .missing("bogus");

        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        expectThrows(NumberFormatException.class, () -> testCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new NumericDocValuesField(NUMBER_FIELD_NAME, 1)));
        }, range -> fail("Should have thrown exception"), fieldType));
    }

    public void testSubAggCollectsFromSingleBucketIfOneRange() throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 10d)
            .subAggregation(aggCardinality("c"));

        simpleTestCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            InternalAggCardinality pc = ranges.get(0).getAggregations().get("c");
            assertThat(pc.cardinality(), equalTo(CardinalityUpperBound.ONE));
        });
    }

    public void testSubAggCollectsFromManyBucketsIfManyRanges() throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 10d)
            .addRange(10d, 100d)
            .subAggregation(aggCardinality("c"));

        simpleTestCase(aggregationBuilder, MatchAllDocsQuery.INSTANCE, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            InternalAggCardinality pc = ranges.get(0).getAggregations().get("c");
            assertThat(pc.cardinality().map(i -> i), equalTo(2));
            pc = ranges.get(1).getAggregations().get("c");
            assertThat(pc.cardinality().map(i -> i), equalTo(2));
        });
    }

    public void testOverlappingRanges() throws IOException {
        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.DOUBLE.typeName(), NumberType.DOUBLE),
            new double[][] { { 1, 2 }, { 1, 1.5 }, { 0, 0.5 } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0.1, 1.1, 2.1 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(3, ranges.size());
                assertEquals("0.0-0.5", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("1.0-1.5", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertEquals("1.0-2.0", ranges.get(2).getKeyAsString());
                assertEquals(1, ranges.get(2).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            false
        );
    }

    /**
     * @return Map [lower, upper) TO data points
     */
    private Map<double[], double[]> buildRandomRanges(double[][] possibleRanges) {
        Map<double[], double[]> dataSet = new LinkedHashMap<>();
        for (double[] range : possibleRanges) {
            double lower = randomDoubleBetween(range[0], range[1], true);
            double upper = randomDoubleBetween(range[0], range[1], true);
            if (lower > upper) {
                double d = lower;
                lower = upper;
                upper = d;
            }

            int dataNumber = randomInt(200);
            double[] data = new double[dataNumber];
            for (int i = 0; i < dataNumber; i++) {
                data[i] = randomDoubleBetween(lower, upper, true);
            }
            dataSet.put(new double[] { lower, upper }, data);
        }

        return dataSet;
    }

    public void testRandomRanges() throws IOException {
        Map<double[], double[]> dataSet = buildRandomRanges(new double[][] { { 0, 100 }, { 200, 1000 }, { 1000, 3000 } });

        int size = dataSet.size();
        double[][] ranges = new double[size][];
        int[] expected = new int[size];
        List<Number> dataPoints = new LinkedList<>();

        int i = 0;
        for (Map.Entry<double[], double[]> entry : dataSet.entrySet()) {
            ranges[i] = entry.getKey();
            expected[i] = entry.getValue().length;
            for (double dataPoint : entry.getValue()) {
                dataPoints.add(dataPoint);
            }
            i++;
        }

        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.DOUBLE.typeName(), NumberType.DOUBLE),
            ranges,
            MatchAllDocsQuery.INSTANCE,
            dataPoints.toArray(new Number[0]),
            range -> {
                List<? extends InternalRange.Bucket> rangeBuckets = range.getBuckets();
                assertEquals(size, rangeBuckets.size());
                for (int j = 0; j < rangeBuckets.size(); j++) {
                    assertEquals(expected[j], rangeBuckets.get(j).getDocCount());
                }
            },
            true
        );
    }

    public void testDoubleType() throws IOException {
        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.DOUBLE.typeName(), NumberType.DOUBLE),
            new double[][] { { 1, 2 }, { 2, 3 } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0.1, 1.1, 2.1 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("1.0-2.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("2.0-3.0", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            true
        );
    }

    public void testHalfFloatType() throws IOException {
        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.HALF_FLOAT.typeName(), NumberType.HALF_FLOAT),
            new double[][] { { 1, 2 }, { 2, 3 } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0.1, 1.1, 2.1 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("1.0-2.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("2.0-3.0", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            true
        );
    }

    public void testFloatType() throws IOException {
        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.FLOAT.typeName(), NumberType.FLOAT),
            new double[][] { { 1, 2 }, { 2, 3 } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0.1, 1.1, 2.1 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("1.0-2.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("2.0-3.0", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            true
        );
    }

    public void testTopLevelRangeQuery() throws IOException {
        NumberFieldType fieldType = new NumberFieldType(NumberType.INTEGER.typeName(), NumberType.INTEGER);
        String fieldName = fieldType.numberType().typeName();
        Query query = IntPoint.newRangeQuery(fieldName, 5, 20);

        testRewriteOptimizationCase(
            fieldType,
            new double[][] { { 0.0, 10.0 }, { 10.0, 20.0 } },
            query,
            new Number[] { 0.1, 4.0, 9, 11, 12, 19 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("0.0-10.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("10.0-20.0", ranges.get(1).getKeyAsString());
                assertEquals(3, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            false
        );
    }

    public void testUnsignedLongType() throws IOException {
        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.UNSIGNED_LONG.typeName(), NumberType.UNSIGNED_LONG),
            new double[][] { { 1, 2 }, { 2, 3 } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0, 1, 2 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("1.0-2.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("2.0-3.0", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            true
        );

        testRewriteOptimizationCase(
            new NumberFieldType(NumberType.UNSIGNED_LONG.typeName(), NumberType.UNSIGNED_LONG),
            new double[][] { { Double.NEGATIVE_INFINITY, 1 }, { 2, Double.POSITIVE_INFINITY } },
            MatchAllDocsQuery.INSTANCE,
            new Number[] { 0, 1, 2 },
            range -> {
                List<? extends InternalRange.Bucket> ranges = range.getBuckets();
                assertEquals(2, ranges.size());
                assertEquals("*-1.0", ranges.get(0).getKeyAsString());
                assertEquals(1, ranges.get(0).getDocCount());
                assertEquals("2.0-*", ranges.get(1).getKeyAsString());
                assertEquals(1, ranges.get(1).getDocCount());
                assertTrue(AggregationInspectionHelper.hasValue(range));
            },
            true
        );
    }

    /**
     * Expect no optimization as top level query excludes documents.
     */
    public void testTopLevelFilterTermQuery() throws IOException {
        final String KEYWORD_FIELD_NAME = "route";
        final NumberFieldType NUM_FIELD_TYPE = new NumberFieldType(NumberType.DOUBLE.typeName(), NumberType.DOUBLE);
        final NumberType numType = NUM_FIELD_TYPE.numberType();

        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.setMinimumNumberShouldMatch(0);
        builder.add(new TermQuery(new Term(KEYWORD_FIELD_NAME, "route1")), BooleanClause.Occur.MUST);
        Query boolQuery = builder.build();

        List<Document> docList = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            docList.add(new Document());

        docList.get(0).addAll(numType.createFields(numType.typeName(), 3.0, true, true, false, false));
        docList.get(1).addAll(numType.createFields(numType.typeName(), 11.0, true, true, false, false));
        docList.get(2).addAll(numType.createFields(numType.typeName(), 15.0, true, true, false, false));
        docList.get(0).add(new KeywordField(KEYWORD_FIELD_NAME, "route1", Field.Store.NO));
        docList.get(1).add(new KeywordField(KEYWORD_FIELD_NAME, "route1", Field.Store.NO));
        docList.get(2).add(new KeywordField(KEYWORD_FIELD_NAME, "route2", Field.Store.NO));

        testRewriteOptimizationCase(NUM_FIELD_TYPE, new double[][] { { 0.0, 10.0 }, { 10.0, 20.0 } }, boolQuery, docList, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(2, ranges.size());
            assertEquals("0.0-10.0", ranges.get(0).getKeyAsString());
            assertEquals(1, ranges.get(0).getDocCount());
            assertEquals("10.0-20.0", ranges.get(1).getKeyAsString());
            assertEquals(1, ranges.get(1).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, false);
    }

    /**
     * Expect optimization as top level query is effective match all.
     */
    public void testTopLevelEffectiveMatchAll() throws IOException {
        final String KEYWORD_FIELD_NAME = "route";
        final NumberFieldType NUM_FIELD_TYPE = new NumberFieldType(NumberType.DOUBLE.typeName(), NumberType.DOUBLE);
        final NumberType numType = NUM_FIELD_TYPE.numberType();

        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.setMinimumNumberShouldMatch(0);
        builder.add(new TermQuery(new Term(KEYWORD_FIELD_NAME, "route1")), BooleanClause.Occur.MUST);
        Query boolQuery = builder.build();

        List<Document> docList = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            docList.add(new Document());

        docList.get(0).addAll(numType.createFields(numType.typeName(), 3.0, true, true, false, false));
        docList.get(1).addAll(numType.createFields(numType.typeName(), 11.0, true, true, false, false));
        docList.get(2).addAll(numType.createFields(numType.typeName(), 15.0, true, true, false, false));
        docList.get(0).add(new KeywordField(KEYWORD_FIELD_NAME, "route1", Field.Store.NO));
        docList.get(1).add(new KeywordField(KEYWORD_FIELD_NAME, "route1", Field.Store.NO));
        docList.get(2).add(new KeywordField(KEYWORD_FIELD_NAME, "route1", Field.Store.NO));

        testRewriteOptimizationCase(NUM_FIELD_TYPE, new double[][] { { 0.0, 10.0 }, { 10.0, 20.0 } }, boolQuery, docList, range -> {
            List<? extends InternalRange.Bucket> ranges = range.getBuckets();
            assertEquals(2, ranges.size());
            assertEquals("0.0-10.0", ranges.get(0).getKeyAsString());
            assertEquals(1, ranges.get(0).getDocCount());
            assertEquals("10.0-20.0", ranges.get(1).getKeyAsString());
            assertEquals(2, ranges.get(1).getDocCount());
            assertTrue(AggregationInspectionHelper.hasValue(range));
        }, true);
    }

    private void testCase(
        Query query,
        CheckedConsumer<RandomIndexWriter, IOException> buildIndex,
        Consumer<InternalRange<? extends InternalRange.Bucket, ? extends InternalRange>> verify
    ) throws IOException {
        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("test_range_agg");
        aggregationBuilder.field(NUMBER_FIELD_NAME);
        aggregationBuilder.addRange(0d, 5d);
        aggregationBuilder.addRange(10d, 20d);
        testCase(aggregationBuilder, query, buildIndex, verify, fieldType);
    }

    private void simpleTestCase(
        RangeAggregationBuilder aggregationBuilder,
        Query query,
        Consumer<InternalRange<? extends InternalRange.Bucket, ? extends InternalRange>> verify
    ) throws IOException {
        MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);

        testCase(aggregationBuilder, query, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 2)));
            iw.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 3)));
        }, verify, fieldType);
    }

    private void testCase(
        RangeAggregationBuilder aggregationBuilder,
        Query query,
        CheckedConsumer<RandomIndexWriter, IOException> buildIndex,
        Consumer<InternalRange<? extends InternalRange.Bucket, ? extends InternalRange>> verify,
        MappedFieldType fieldType
    ) throws IOException {
        try (Directory directory = newDirectory()) {
            RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory);
            buildIndex.accept(indexWriter);
            indexWriter.close();

            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);

                InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> agg = searchAndReduce(
                    indexSearcher,
                    query,
                    aggregationBuilder,
                    fieldType
                );
                verify.accept(agg);
            }
        }
    }

    private void testRewriteOptimizationCase(
        NumberFieldType fieldType,
        double[][] ranges,
        Query query,
        Number[] dataPoints,
        Consumer<InternalRange<? extends InternalRange.Bucket, ? extends InternalRange>> verify,
        boolean optimized
    ) throws IOException {
        NumberType numberType = fieldType.numberType();
        String fieldName = numberType.typeName();
        List<Document> docs = new ArrayList<>();

        for (Number dataPoint : dataPoints) {
            Document doc = new Document();
            List<Field> fieldList = numberType.createFields(fieldName, dataPoint, true, true, false, false);
            for (Field fld : fieldList)
                doc.add(fld);
            docs.add(doc);
        }

        testRewriteOptimizationCase(fieldType, ranges, query, docs, verify, optimized);
    }

    private void testRewriteOptimizationCase(
        NumberFieldType fieldType,
        double[][] ranges,
        Query query,
        List<Document> documents,
        Consumer<InternalRange<? extends InternalRange.Bucket, ? extends InternalRange>> verify,
        boolean optimized
    ) throws IOException {
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(fieldType.numberType().typeName());
        for (double[] range : ranges) {
            aggregationBuilder.addRange(range[0], range[1]);
        }
        verify.accept(executeRangeAggregation(aggregationBuilder, fieldType, query, documents, optimized));
    }

    /**
     * Runs the aggregation over the documents and asserts whether the filter rewrite fast path produced the
     * result: when it does, no document is collected.
     */
    private InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> executeRangeAggregation(
        AggregationBuilder aggregationBuilder,
        MappedFieldType fieldType,
        Query query,
        List<Document> documents,
        boolean optimized
    ) throws IOException {
        try (Directory directory = newDirectory()) {
            try (IndexWriter indexWriter = new IndexWriter(directory, new IndexWriterConfig().setCodec(TestUtil.getDefaultCodec()))) {
                for (Document doc : documents) {
                    indexWriter.addDocument(doc);
                }
            }

            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);

                CountingAggregator aggregator = createCountingAggregator(query, aggregationBuilder, indexSearcher, fieldType);
                aggregator.preCollection();
                indexSearcher.search(query, aggregator);
                aggregator.postCollection();

                MultiBucketConsumerService.MultiBucketConsumer reduceBucketConsumer = new MultiBucketConsumerService.MultiBucketConsumer(
                    Integer.MAX_VALUE,
                    new NoneCircuitBreakerService().getBreaker(CircuitBreaker.REQUEST)
                );
                InternalAggregation.ReduceContext context = InternalAggregation.ReduceContext.forFinalReduction(
                    aggregator.context().bigArrays(),
                    getMockScriptService(),
                    reduceBucketConsumer,
                    PipelineAggregator.PipelineTree.EMPTY
                );
                InternalRange topLevel = (InternalRange) aggregator.buildTopLevel();
                InternalRange agg = (InternalRange) topLevel.reduce(Collections.singletonList(topLevel), context);
                doAssertReducedMultiBucketConsumer(agg, reduceBucketConsumer);

                if (optimized) {
                    assertEquals(0, aggregator.getCollectCount().get());
                } else {
                    assertTrue(aggregator.getCollectCount().get() > 0);
                }
                return agg;
            }
        }
    }

    public void testDateNanosBoundedRange() throws IOException {
        long jan15 = millis(2024, 1, 15);
        long jan20 = millis(2024, 1, 20);
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(millis(2024, 1, 1), millis(2024, 2, 1)),
            new long[] { nanos(jan15, 123_456_789), nanos(jan20, 456_789_012) },
            2
        );
    }

    public void testDateNanosFromOnlyRange() throws IOException {
        long[] docs = new long[] { nanos(millis(2024, 1, 15), 123_456_789), nanos(millis(2024, 1, 20), 456_789_012) };
        assertDateNanosDocCounts(new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedFrom(millis(2025, 1, 1)), docs, 0);
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedFrom(millis(2024, 1, 16)),
            docs,
            1
        );
    }

    public void testDateNanosToOnlyRange() throws IOException {
        long[] docs = new long[] { nanos(millis(2024, 1, 15), 123_456_789), nanos(millis(2024, 1, 20), 456_789_012) };
        assertDateNanosDocCounts(new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedTo(millis(2024, 1, 16)), docs, 1);
    }

    public void testDateNanosSeparatedRanges() throws IOException {
        long[] docs = new long[] {
            nanos(millis(2024, 1, 5), 1),
            nanos(millis(2024, 1, 15), 2),
            nanos(millis(2024, 1, 16), 3),
            nanos(millis(2024, 1, 25), 4),
            nanos(millis(2024, 2, 10), 5) };
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME)
                .addRange(millis(2024, 1, 1), millis(2024, 1, 10))
                .addRange(millis(2024, 1, 14), millis(2024, 1, 20))
                .addRange(millis(2024, 2, 1), millis(2024, 2, 5)),
            docs,
            1,
            2,
            0
        );
    }

    public void testDateNanosSubMillisecondBounds() throws IOException {
        long base = millis(2024, 1, 15);
        // The doc-by-doc path truncates doc values to milliseconds, so a value within base's millisecond
        // belongs to [base, base + 1)
        long[] docs = new long[] { nanos(base, 0), nanos(base, 999_999), nanos(base + 1, 0), nanos(base + 2, 0) };
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(base, base + 1).addRange(base + 1, base + 2),
            docs,
            2,
            1
        );
    }

    public void testDateNanosFractionalBounds() throws IOException {
        long base = millis(2024, 1, 15);
        // A fractional bound rounds up to the next whole millisecond, as in the doc-by-doc path
        long[] docs = new long[] { nanos(base, 999_999), nanos(base + 1, 0), nanos(base + 2, 0) };
        assertDateNanosDocCounts(new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(base + 0.5, base + 1.5), docs, 1);
    }

    public void testDateNanosBoundsOutsideNanosecondRange() throws IOException {
        long jan15 = millis(2024, 1, 15);
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(millis(1960, 1, 1), millis(2300, 1, 1)),
            new long[] { nanos(jan15, 0), nanos(jan15, 1) },
            2
        );
    }

    public void testDateNanosDateRange() throws IOException {
        assertDateNanosDocCounts(
            new DateRangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange("2024-01-01T00:00:00Z", "2024-02-01T00:00:00Z"),
            new long[] { nanos(millis(2024, 1, 15), 123_456_789), nanos(millis(2024, 3, 1), 0) },
            1
        );
    }

    public void testDateNanosWithSubAggregation() throws IOException {
        long jan15 = millis(2024, 1, 15);
        long jan20 = millis(2024, 1, 20);
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME)
            .addRange(millis(2024, 1, 1), millis(2024, 1, 18))
            .addRange(millis(2024, 1, 18), millis(2024, 2, 1))
            .subAggregation(new MaxAggregationBuilder("max").field(DATE_FIELD_NAME));
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> range = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            new MatchAllDocsQuery(),
            dateNanosDocs(true, nanos(jan15, 123_456_789), nanos(jan20, 456_789_012)),
            true
        );
        assertEquals(1, range.getBuckets().get(0).getDocCount());
        assertEquals(1, range.getBuckets().get(1).getDocCount());
        assertEquals(jan15 + 123, ((InternalMax) range.getBuckets().get(0).getAggregations().get("max")).getValue(), 0d);
        assertEquals(jan20 + 456, ((InternalMax) range.getBuckets().get(1).getAggregations().get("max")).getValue(), 0d);
    }

    /**
     * The fast path must produce the same buckets as the doc-by-doc path, which runs when the values are
     * indexed as doc values only.
     */
    public void testDateNanosMatchesDocByDocPath() throws IOException {
        long base = millis(2024, 1, 15);
        long[] values = new long[randomIntBetween(1, 200)];
        for (int i = 0; i < values.length; i++) {
            values[i] = nanos(base, 0) + randomLongBetween(0, 100_000_000L);
        }
        double[] edges = new double[randomIntBetween(2, 6)];
        for (int i = 0; i < edges.length; i++) {
            edges[i] = base - 5 + randomDoubleBetween(0, 110, true);
        }
        Arrays.sort(edges);
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME);
        for (int i = 0; i + 1 < edges.length; i++) {
            aggregationBuilder.addRange(edges[i], edges[i + 1]);
        }

        Query query = new MatchAllDocsQuery();
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> fastPath = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            query,
            dateNanosDocs(true, values),
            true
        );
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> docByDoc = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            query,
            dateNanosDocs(false, values),
            false
        );
        assertEquals(docByDoc.getBuckets().size(), fastPath.getBuckets().size());
        for (int i = 0; i < docByDoc.getBuckets().size(); i++) {
            assertEquals(docByDoc.getBuckets().get(i).getDocCount(), fastPath.getBuckets().get(i).getDocCount());
        }
    }

    public void testDateNanosMaxValueDocument() throws IOException {
        // Long.MAX_VALUE nanos is 2262-04-11T23:47:16.854775807Z, the max date_nanos value, used in practice
        // as a "never expires" marker. An upper bound clamped down to it must count it, as doc-by-doc does.
        long[] docs = new long[] { nanos(millis(2024, 1, 15), 123_456_789), Long.MAX_VALUE };
        assertDateNanosDocCounts(new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedFrom(millis(2024, 1, 1)), docs, 2);
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(millis(2024, 1, 1), millis(2300, 1, 1)),
            docs,
            2
        );
        // A range entirely past the max date matches nothing on either path
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addRange(millis(2300, 1, 1), millis(2400, 1, 1)),
            docs,
            0
        );
        // An upper bound at exactly the max millisecond does not clamp and stays exclusive on both paths
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedTo(Long.MAX_VALUE / 1_000_000),
            docs,
            1
        );
    }

    public void testDateNanosSegmentOfOnlyMaxValueDocuments() throws IOException {
        // Exercises Ranges#firstRangeIndex when the segment minimum already equals the clamped upper bound
        assertDateNanosDocCounts(
            new RangeAggregationBuilder("range").field(DATE_FIELD_NAME).addUnboundedFrom(millis(2024, 1, 1)),
            new long[] { Long.MAX_VALUE },
            1
        );
    }

    /**
     * Like {@link #testDateNanosMatchesDocByDocPath}, but with values and bounds around the max date_nanos
     * value, where upper bounds clamp.
     */
    public void testDateNanosMaxRegionMatchesDocByDocPath() throws IOException {
        long maxMillis = Long.MAX_VALUE / 1_000_000;
        long[] values = new long[randomIntBetween(1, 100)];
        values[0] = Long.MAX_VALUE; // always index at least one document at the max value
        for (int i = 1; i < values.length; i++) {
            if (randomBoolean()) {
                values[i] = Long.MAX_VALUE;
            } else if (randomBoolean()) {
                values[i] = nanos(maxMillis, randomLongBetween(0, Long.MAX_VALUE % 1_000_000));
            } else {
                values[i] = nanos(maxMillis - randomLongBetween(1, 10), randomLongBetween(0, 999_999));
            }
        }
        double[] edges = new double[randomIntBetween(2, 5)];
        for (int i = 0; i < edges.length; i++) {
            edges[i] = maxMillis + randomDoubleBetween(-12, 5, true);
        }
        Arrays.sort(edges);
        RangeAggregationBuilder aggregationBuilder = new RangeAggregationBuilder("range").field(DATE_FIELD_NAME);
        for (int i = 0; i + 1 < edges.length; i++) {
            aggregationBuilder.addRange(edges[i], edges[i + 1]);
        }
        if (randomBoolean()) {
            aggregationBuilder.addUnboundedFrom(edges[edges.length - 1]);
        }

        Query query = new MatchAllDocsQuery();
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> fastPath = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            query,
            dateNanosDocs(true, values),
            true
        );
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> docByDoc = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            query,
            dateNanosDocs(false, values),
            false
        );
        assertEquals(docByDoc.getBuckets().size(), fastPath.getBuckets().size());
        for (int i = 0; i < docByDoc.getBuckets().size(); i++) {
            assertEquals("bucket " + i, docByDoc.getBuckets().get(i).getDocCount(), fastPath.getBuckets().get(i).getDocCount());
        }
    }

    private void assertDateNanosDocCounts(AggregationBuilder aggregationBuilder, long[] nanosValues, long... expectedDocCounts)
        throws IOException {
        InternalRange<? extends InternalRange.Bucket, ? extends InternalRange> range = executeRangeAggregation(
            aggregationBuilder,
            dateNanosFieldType(),
            new MatchAllDocsQuery(),
            dateNanosDocs(true, nanosValues),
            true
        );
        assertEquals(expectedDocCounts.length, range.getBuckets().size());
        for (int i = 0; i < expectedDocCounts.length; i++) {
            assertEquals("bucket " + i, expectedDocCounts[i], range.getBuckets().get(i).getDocCount());
        }
    }

    private static DateFieldMapper.DateFieldType dateNanosFieldType() {
        return new DateFieldMapper.DateFieldType(
            DATE_FIELD_NAME,
            true,
            false,
            true,
            DateFieldMapper.getDefaultDateTimeFormatter(),
            DateFieldMapper.Resolution.NANOSECONDS,
            null,
            Collections.emptyMap()
        );
    }

    /**
     * Indexes date_nanos values the way {@link DateFieldMapper} does: a point and a doc value per document.
     * Without the point the filter rewrite fast path cannot apply.
     */
    private static List<Document> dateNanosDocs(boolean indexPoints, long... nanosValues) {
        List<Document> docs = new ArrayList<>();
        for (long value : nanosValues) {
            Document doc = new Document();
            if (indexPoints) {
                doc.add(new LongPoint(DATE_FIELD_NAME, value));
            }
            doc.add(new SortedNumericDocValuesField(DATE_FIELD_NAME, value));
            docs.add(doc);
        }
        return docs;
    }

    private static long millis(int year, int month, int day) {
        return ZonedDateTime.of(year, month, day, 0, 0, 0, 0, ZoneOffset.UTC).toInstant().toEpochMilli();
    }

    private static long nanos(long millis, long nanosOfMilli) {
        return millis * 1_000_000 + nanosOfMilli;
    }

    protected CountingAggregator createCountingAggregator(
        Query query,
        AggregationBuilder builder,
        IndexSearcher searcher,
        MappedFieldType... fieldTypes
    ) throws IOException {
        return new CountingAggregator(
            new AtomicInteger(),
            createAggregator(
                query,
                builder,
                searcher,
                new MultiBucketConsumerService.MultiBucketConsumer(
                    DEFAULT_MAX_BUCKETS,
                    new NoneCircuitBreakerService().getBreaker(CircuitBreaker.REQUEST)
                ),
                fieldTypes
            )
        );
    }

    /**
     * The intra-segment gate for range (no sub-agg): partition only when the filter-rewrite O(1) fast path can
     * NOT apply upfront. Fast path applies for a searchable numeric field with non-overlapping ranges → do not
     * partition (false). It declines for overlapping ranges → partition (true). With a sub-agg it always opts in.
     */
    public void testSupportsIntraSegmentSearch() throws IOException {
        // non-overlapping ranges, no sub-agg: fast path applies -> NOT intra-eligible
        RangeAggregationBuilder nonOverlapping = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 5d)
            .addRange(10d, 20d);
        assertFalse(supportsIntraSegmentSearch(nonOverlapping));

        // overlapping ranges, no sub-agg: fast path declines -> intra-eligible
        RangeAggregationBuilder overlapping = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 12d)
            .addRange(10d, 20d);
        assertTrue(supportsIntraSegmentSearch(overlapping));

        // sub-agg but fast path applies (non-overlapping): NOT intra-eligible (BKD walk would duplicate per partition)
        RangeAggregationBuilder withSubFastPath = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 5d)
            .addRange(10d, 20d)
            .subAggregation(new AvgAggregationBuilder("avg").field(NUMBER_FIELD_NAME));
        assertFalse(supportsIntraSegmentSearch(withSubFastPath));

        // with a sub-aggregation AND fast path declines (overlapping ranges): intra-eligible (doc-by-doc parallelizes)
        RangeAggregationBuilder withSubDeclines = new RangeAggregationBuilder("test").field(NUMBER_FIELD_NAME)
            .addRange(0d, 12d)
            .addRange(10d, 20d)
            .subAggregation(new AvgAggregationBuilder("avg").field(NUMBER_FIELD_NAME));
        assertTrue(supportsIntraSegmentSearch(withSubDeclines));
    }

    private boolean supportsIntraSegmentSearch(RangeAggregationBuilder builder) throws IOException {
        try (Directory directory = newDirectory(); RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
            indexWriter.addDocument(singleton(new SortedNumericDocValuesField(NUMBER_FIELD_NAME, 7)));
            try (IndexReader reader = indexWriter.getReader()) {
                IndexSearcher searcher = newIndexSearcher(reader);
                MappedFieldType fieldType = new NumberFieldType(NUMBER_FIELD_NAME, NumberType.INTEGER);
                AggregatorFactories factories = AggregatorFactories.builder()
                    .addAggregator(builder)
                    .build(
                        createSearchContext(searcher, createIndexSettings(), MatchAllDocsQuery.INSTANCE, null, fieldType)
                            .getQueryShardContext(),
                        null
                    );
                return factories.allFactoriesSupportIntraSegmentSearch();
            }
        }
    }
}
