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

import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.ParsedMultiBucketAggregation;
import org.opensearch.search.aggregations.bucket.terms.heuristic.JLHScore;
import org.opensearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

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

    @SuppressWarnings("unchecked")
    public void testUnsignedLongKeyRendering() throws IOException {
        // bit patterns of 2^63 and 2^64-1 as signed longs, and their shifted equivalents
        Map<DocValueFormat, long[]> terms = Map.of(
            DocValueFormat.UNSIGNED_LONG,
            new long[] { Long.MIN_VALUE, -1L },
            DocValueFormat.UNSIGNED_LONG_SHIFTED,
            new long[] { 0L, Long.MAX_VALUE }
        );
        for (Map.Entry<DocValueFormat, long[]> entry : terms.entrySet()) {
            List<SignificantLongTerms.Bucket> buckets = new ArrayList<>();
            for (long term : entry.getValue()) {
                buckets.add(new SignificantLongTerms.Bucket(1, 2, 1, 4, term, InternalAggregations.EMPTY, entry.getKey(), 1.0));
            }
            SignificantLongTerms agg = new SignificantLongTerms(
                "sig",
                null,
                entry.getKey(),
                2,
                4,
                new JLHScore(),
                buckets,
                new TermsAggregator.BucketCountThresholds(1L, 0, 10, 0)
            );
            List<Map<String, Object>> rendered = (List<Map<String, Object>>) renderToMap(agg).get("buckets");
            assertThat(entry.getKey().toString(), rendered.get(0).get("key").toString(), equalTo("9223372036854775808"));
            assertThat(entry.getKey().toString(), rendered.get(1).get("key").toString(), equalTo("18446744073709551615"));
            for (Map<String, Object> bucket : rendered) {
                assertFalse(entry.getKey().toString(), bucket.containsKey("key_as_string"));
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void testKeyAsStringIsString() throws IOException {
        SignificantLongTerms.Bucket bucket = new SignificantLongTerms.Bucket(
            1,
            2,
            1,
            4,
            1,
            InternalAggregations.EMPTY,
            DocValueFormat.BOOLEAN,
            1.0
        );
        SignificantLongTerms agg = new SignificantLongTerms(
            "sig",
            null,
            DocValueFormat.BOOLEAN,
            2,
            4,
            new JLHScore(),
            List.of(bucket),
            new TermsAggregator.BucketCountThresholds(1L, 0, 10, 0)
        );
        List<Map<String, Object>> rendered = (List<Map<String, Object>>) renderToMap(agg).get("buckets");
        assertThat(rendered.get(0).get("key_as_string"), equalTo("true"));
    }
}
