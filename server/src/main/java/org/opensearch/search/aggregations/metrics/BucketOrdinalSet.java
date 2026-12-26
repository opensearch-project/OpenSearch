/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.metrics;

import org.apache.lucene.index.SortedSetDocValues;
import org.opensearch.common.Nullable;
import org.opensearch.common.lease.Releasable;

import java.io.IOException;

/**
 * The distinct ordinals of each bucket, as bits or as bitmaps.
 *
 * @opensearch.internal
 */
interface BucketOrdinalSet extends Releasable {
    /**
     * Hashing all the ordinals of a shard can take long after collection, where the searcher no longer checks for
     * cancellation, so it checks every this many buckets.
     */
    int BUCKETS_BETWEEN_CANCELLATION_CHECKS = 4096;
    /** And every this many values hashed. */
    int VALUES_BETWEEN_CANCELLATION_CHECKS = 1 << 16;

    /**
     * Number of distinct ordinals of {@code bucket}.
     */
    long cardinality(long bucket);

    /**
     * Hashes the ordinals of {@code buckets}, or of every bucket if {@code null}, into the same buckets of {@code counts},
     * looking each distinct ordinal up once.
     *
     * @param values resolves the ordinals to their values
     * @param buckets distinct buckets
     */
    void collectInto(AbstractHyperLogLogPlusPlus counts, SortedSetDocValues values, @Nullable long[] buckets) throws IOException;
}
