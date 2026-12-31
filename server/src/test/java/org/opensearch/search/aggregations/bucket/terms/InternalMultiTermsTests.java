/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.bucket.terms;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.ParsedMultiBucketAggregation;
import org.opensearch.search.aggregations.support.CoreValuesSourceType;
import org.opensearch.search.aggregations.support.ValuesSourceType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static java.util.Arrays.asList;

public class InternalMultiTermsTests extends InternalTermsTestCase {

    /**
     * terms count and type should consistent across entire test.
     */
    private final List<ValuesSourceType> types = getSupportedValuesSourceTypes();

    @Override
    protected InternalTerms<?, ?> createTestInstance(
        String name,
        Map<String, Object> metadata,
        InternalAggregations aggregations,
        boolean showTermDocCountError,
        long docCountError
    ) {
        BucketOrder order = BucketOrder.count(false);
        long minDocCount = 1;
        int requiredSize = 3;
        int shardSize = requiredSize + 2;
        long otherDocCount = 0;
        TermsAggregator.BucketCountThresholds bucketCountThresholds = new TermsAggregator.BucketCountThresholds(
            minDocCount,
            0,
            requiredSize,
            shardSize
        );

        final int numBuckets = randomNumberOfBuckets();

        List<InternalMultiTerms.Bucket> buckets = new ArrayList<>();
        List<DocValueFormat> formats = types.stream().map(type -> type.getFormatter(null, null)).collect(Collectors.toList());

        for (int i = 0; i < numBuckets; i++) {
            buckets.add(
                new InternalMultiTerms.Bucket(
                    types.stream().map(this::value).collect(Collectors.toList()),
                    minDocCount,
                    aggregations,
                    showTermDocCountError,
                    docCountError,
                    formats
                )
            );
        }
        BucketOrder reduceOrder = rarely() ? order : BucketOrder.key(true);
        // mimic per-shard bucket sort operation, which is required by bucket reduce phase.
        Collections.sort(buckets, reduceOrder.comparator());
        return new InternalMultiTerms(
            name,
            reduceOrder,
            order,
            metadata,
            shardSize,
            showTermDocCountError,
            otherDocCount,
            docCountError,
            formats,
            buckets,
            bucketCountThresholds
        );
    }

    /**
     * The per-bucket doc count error of a reduced bucket must only add up the errors of the shards that did not return the bucket,
     * the same way the other terms aggregations compute it.
     */
    public void testReduceComputesPerBucketDocCountError() {
        int shardSize = 2;
        List<InternalAggregation> shardResults = List.of(
            createShardResult(shardSize, new TreeMap<>(Map.of("x", 10L, "y", 5L))), // shard doc count error: 5
            createShardResult(shardSize, new TreeMap<>(Map.of("x", 8L, "z", 4L))), // shard doc count error: 4
            createShardResult(shardSize, new TreeMap<>(Map.of("y", 7L, "z", 6L))) // shard doc count error: 6
        );

        InternalMultiTerms reduced = (InternalMultiTerms) shardResults.get(0)
            .reduce(shardResults, emptyReduceContextBuilder().forFinalReduction());

        assertEquals(15, reduced.getDocCountError());
        List<InternalMultiTerms.Bucket> buckets = reduced.getBuckets();
        assertEquals(3, buckets.size());
        assertBucket(buckets.get(0), "x", 18, 6);
        assertBucket(buckets.get(1), "y", 12, 4);
        assertBucket(buckets.get(2), "z", 10, 5);
    }

    private static InternalMultiTerms createShardResult(int shardSize, Map<String, Long> docCountsByTerm) {
        List<DocValueFormat> formats = List.of(DocValueFormat.RAW, DocValueFormat.RAW);
        List<InternalMultiTerms.Bucket> buckets = new ArrayList<>();
        // shard results are sorted by key
        docCountsByTerm.forEach(
            (term, docCount) -> buckets.add(
                new InternalMultiTerms.Bucket(
                    List.of(new BytesRef(term), new BytesRef("a")),
                    docCount,
                    InternalAggregations.EMPTY,
                    true,
                    0,
                    formats
                )
            )
        );
        return new InternalMultiTerms(
            "multi_terms",
            BucketOrder.key(true),
            BucketOrder.count(false),
            Collections.emptyMap(),
            shardSize,
            true,
            0,
            0,
            formats,
            buckets,
            new TermsAggregator.BucketCountThresholds(1, 0, 3, shardSize)
        );
    }

    private static void assertBucket(InternalMultiTerms.Bucket bucket, String term, long docCount, long docCountError) {
        assertEquals(List.of(term, "a"), bucket.getKey());
        assertEquals(docCount, bucket.getDocCount());
        assertEquals("doc count error of bucket [" + term + "]", docCountError, bucket.getDocCountError());
    }

    @Override
    protected Class<? extends ParsedMultiBucketAggregation> implementationClass() {
        return ParsedMultiTerms.class;
    }

    private static List<ValuesSourceType> getSupportedValuesSourceTypes() {
        return Collections.unmodifiableList(
            asList(
                CoreValuesSourceType.NUMERIC,
                CoreValuesSourceType.BYTES,
                CoreValuesSourceType.IP,
                CoreValuesSourceType.DATE,
                CoreValuesSourceType.BOOLEAN
            )
        );
    }

    private Object value(ValuesSourceType type) {
        if (CoreValuesSourceType.NUMERIC.equals(type)) {
            return randomInt();
        } else if (CoreValuesSourceType.DATE.equals(type)) {
            return randomNonNegativeLong();
        } else if (CoreValuesSourceType.BOOLEAN.equals(type)) {
            return randomBoolean();
        } else if (CoreValuesSourceType.BYTES.equals(type)) {
            return new BytesRef(randomAlphaOfLength(10));
        } else if (CoreValuesSourceType.IP.equals(type)) {
            return new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
        }
        throw new IllegalArgumentException("unexpected type [" + type.typeName() + "]");
    }
}
