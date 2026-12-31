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

package org.opensearch.search.aggregations.bucket.terms;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.ParsedMultiBucketAggregation;
import org.opensearch.search.aggregations.bucket.terms.heuristic.JLHScore;
import org.opensearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SignificantLongTermsTests extends InternalSignificantTermsTestCase {

    private DocValueFormat format;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        format = randomNumericDocValueFormat();
    }

    @Override
    protected InternalSignificantTerms createTestInstance(
        String name,
        Map<String, Object> metadata,
        InternalAggregations aggs,
        int requiredSize,
        int numBuckets,
        long subsetSize,
        int[] subsetDfs,
        long supersetSize,
        int[] supersetDfs,
        SignificanceHeuristic significanceHeuristic
    ) {

        List<SignificantLongTerms.Bucket> buckets = new ArrayList<>(numBuckets);
        Set<Long> terms = new HashSet<>();
        for (int i = 0; i < numBuckets; ++i) {
            long term = randomValueOtherThanMany(l -> terms.add(l) == false, random()::nextLong);
            SignificantLongTerms.Bucket bucket = new SignificantLongTerms.Bucket(
                subsetDfs[i],
                subsetSize,
                supersetDfs[i],
                supersetSize,
                term,
                aggs,
                format,
                0
            );
            bucket.updateScore(significanceHeuristic);
            buckets.add(bucket);
        }

        return new SignificantLongTerms(
            name,
            metadata,
            format,
            subsetSize,
            supersetSize,
            significanceHeuristic,
            buckets,
            new TermsAggregator.BucketCountThresholds(1L, 0, requiredSize, 0)
        );
    }

    @Override
    protected Class<? extends ParsedMultiBucketAggregation> implementationClass() {
        return ParsedSignificantLongTerms.class;
    }

    @Override
    protected InternalSignificantTerms<?, ?> mutateInstance(InternalSignificantTerms<?, ?> instance) {
        if (instance instanceof SignificantLongTerms) {
            SignificantLongTerms longTerms = (SignificantLongTerms) instance;
            String name = longTerms.getName();
            int requiredSize = longTerms.requiredSize;
            long minDocCount = longTerms.minDocCount;
            DocValueFormat format = longTerms.format;
            long subsetSize = longTerms.getSubsetSize();
            long supersetSize = longTerms.getSupersetSize();
            List<SignificantLongTerms.Bucket> buckets = longTerms.getBuckets();
            SignificanceHeuristic significanceHeuristic = longTerms.significanceHeuristic;
            Map<String, Object> metadata = longTerms.getMetadata();
            switch (between(0, 5)) {
                case 0:
                    name += randomAlphaOfLength(5);
                    break;
                case 1:
                    requiredSize += between(1, 100);
                    break;
                case 2:
                    minDocCount += between(1, 100);
                    break;
                case 3:
                    subsetSize += between(1, 100);
                    break;
                case 4:
                    supersetSize += between(1, 100);
                    break;
                case 5:
                    buckets = new ArrayList<>(buckets);
                    buckets.add(
                        new SignificantLongTerms.Bucket(
                            randomLong(),
                            randomNonNegativeLong(),
                            randomNonNegativeLong(),
                            randomNonNegativeLong(),
                            randomNonNegativeLong(),
                            InternalAggregations.EMPTY,
                            format,
                            0
                        )
                    );
                    break;
                case 8:
                    if (metadata == null) {
                        metadata = new HashMap<>(1);
                    } else {
                        metadata = new HashMap<>(instance.getMetadata());
                    }
                    metadata.put(randomAlphaOfLength(15), randomInt());
                    break;
                default:
                    throw new AssertionError("Illegal randomisation branch");
            }
            return new SignificantLongTerms(
                name,
                metadata,
                format,
                subsetSize,
                supersetSize,
                significanceHeuristic,
                buckets,
                new TermsAggregator.BucketCountThresholds(minDocCount, 0, requiredSize, 0)
            );
        } else {
            String name = instance.getName();
            int requiredSize = instance.requiredSize;
            long minDocCount = instance.minDocCount;
            Map<String, Object> metadata = instance.getMetadata();
            switch (between(0, 3)) {
                case 0:
                    name += randomAlphaOfLength(5);
                    break;
                case 1:
                    requiredSize += between(1, 100);
                    break;
                case 2:
                    minDocCount += between(1, 100);
                    break;
                case 3:
                    if (metadata == null) {
                        metadata = new HashMap<>(1);
                    } else {
                        metadata = new HashMap<>(instance.getMetadata());
                    }
                    metadata.put(randomAlphaOfLength(15), randomInt());
                    break;
                default:
                    throw new AssertionError("Illegal randomisation branch");
            }
            return new UnmappedSignificantTerms(name, new TermsAggregator.BucketCountThresholds(minDocCount, 0, requiredSize, 0), metadata);
        }
    }

    public void testBooleanKeyAsStringSerializedAsString() throws IOException {
        for (long term : new long[] { 0L, 1L }) {
            SignificantLongTerms.Bucket bucket = new SignificantLongTerms.Bucket(
                1,
                1,
                1,
                2,
                term,
                InternalAggregations.EMPTY,
                DocValueFormat.BOOLEAN,
                1.0
            );
            XContentBuilder builder = JsonXContent.contentBuilder();
            bucket.toXContent(builder, ToXContent.EMPTY_PARAMS);
            Map<String, Object> parsed = XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
            assertEquals(term == 0L ? 0 : 1, parsed.get("key"));
            assertEquals(term == 0L ? "false" : "true", parsed.get("key_as_string"));
        }
    }

    public void testUnsignedLongKeyToXContentAndParse() throws IOException {
        long[] terms = new long[] { 0L, Long.MAX_VALUE, Long.MIN_VALUE, -1L };
        BigInteger[] expectedKeys = new BigInteger[] {
            BigInteger.ZERO,
            BigInteger.valueOf(Long.MAX_VALUE),
            BigInteger.ONE.shiftLeft(63),
            DocValueFormat.BIGINTEGER_2_64_MINUS_ONE };

        List<SignificantLongTerms.Bucket> buckets = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            SignificantLongTerms.Bucket bucket = new SignificantLongTerms.Bucket(
                1,
                4,
                1,
                5,
                terms[i],
                InternalAggregations.EMPTY,
                DocValueFormat.UNSIGNED_LONG,
                1.0
            );
            assertEquals(expectedKeys[i], bucket.getKey());
            assertEquals(expectedKeys[i], bucket.getKeyAsNumber());
            assertEquals(expectedKeys[i].toString(), bucket.getKeyAsString());

            XContentBuilder builder = JsonXContent.contentBuilder();
            bucket.toXContent(builder, ToXContent.EMPTY_PARAMS);
            Map<String, Object> parsed = XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
            assertEquals(expectedKeys[i].toString(), parsed.get("key").toString());
            assertFalse(parsed.containsKey("key_as_string"));
            buckets.add(bucket);
        }

        SignificantLongTerms agg = new SignificantLongTerms(
            "sig",
            null,
            DocValueFormat.UNSIGNED_LONG,
            4,
            5,
            new JLHScore(),
            buckets,
            new TermsAggregator.BucketCountThresholds(1L, 0, 10, 0)
        );
        XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        agg.doXContentBody(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();

        try (XContentParser parser = createParser(JsonXContent.jsonXContent, BytesReference.bytes(builder))) {
            ParsedSignificantLongTerms parsedAgg = ParsedSignificantLongTerms.fromXContent(parser, "sig");
            assertEquals(terms.length, parsedAgg.getBuckets().size());
            for (int i = 0; i < terms.length; i++) {
                SignificantTerms.Bucket parsedBucket = parsedAgg.getBuckets().get(i);
                assertEquals(expectedKeys[i].toString(), parsedBucket.getKeyAsString());
                assertEquals(expectedKeys[i].toString(), parsedBucket.getKey().toString());
            }
        }
    }

    public void testUnsignedLongShiftedKeyToXContent() throws IOException {
        long[] unsignedRawValues = new long[] { 0L, Long.MAX_VALUE, Long.MIN_VALUE, -1L };
        BigInteger[] expectedKeys = new BigInteger[] {
            BigInteger.ZERO,
            BigInteger.valueOf(Long.MAX_VALUE),
            BigInteger.ONE.shiftLeft(63),
            DocValueFormat.BIGINTEGER_2_64_MINUS_ONE };

        for (int i = 0; i < unsignedRawValues.length; i++) {
            long shiftedTerm = unsignedRawValues[i] ^ DocValueFormat.MASK_2_63;
            SignificantLongTerms.Bucket bucket = new SignificantLongTerms.Bucket(
                1,
                4,
                1,
                5,
                shiftedTerm,
                InternalAggregations.EMPTY,
                DocValueFormat.UNSIGNED_LONG_SHIFTED,
                1.0
            );
            assertEquals(expectedKeys[i].toString(), bucket.getKey().toString());
            assertEquals(expectedKeys[i].toString(), bucket.getKeyAsNumber().toString());
            assertEquals(expectedKeys[i].toString(), bucket.getKeyAsString());

            XContentBuilder builder = JsonXContent.contentBuilder();
            bucket.toXContent(builder, ToXContent.EMPTY_PARAMS);
            Map<String, Object> parsed = XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
            assertEquals(expectedKeys[i].toString(), parsed.get("key").toString());
            assertFalse(parsed.containsKey("key_as_string"));
        }
    }

    public void testParsedBucketWithNullKeyReturnsNullKeyAsString() throws IOException {
        ParsedSignificantLongTerms.ParsedBucket emptyBucket = new ParsedSignificantLongTerms.ParsedBucket();
        assertNull(emptyBucket.getKey());
        assertNull(emptyBucket.getKeyAsNumber());
        assertNull(emptyBucket.getKeyAsString());

        String json = "{\"doc_count\": 1, \"score\": 1.0, \"bg_count\": 2}";
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            ParsedSignificantLongTerms.ParsedBucket parsedBucket = ParsedSignificantLongTerms.ParsedBucket.fromXContent(parser);
            assertNull(parsedBucket.getKey());
            assertNull(parsedBucket.getKeyAsNumber());
            assertNull(parsedBucket.getKeyAsString());
        }
    }
}
