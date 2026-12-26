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

import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.LongArray;
import org.opensearch.common.util.LongLongHash;
import org.opensearch.common.util.ReorganizingLongHash;
import org.opensearch.search.aggregations.CardinalityUpperBound;

/**
 * Maps long bucket keys to bucket ordinals.
 *
 * @opensearch.internal
 */
public abstract class LongKeyedBucketOrds implements Releasable {
    /**
     * Build a {@link LongKeyedBucketOrds}.
     */
    public static LongKeyedBucketOrds build(BigArrays bigArrays, CardinalityUpperBound cardinality) {
        return cardinality.map(estimate -> estimate < 2 ? new FromSingle(bigArrays) : new FromMany(bigArrays));
    }

    private LongKeyedBucketOrds() {}

    /**
     * Add the {@code owningBucketOrd, value} pair. Return the ord for
     * their bucket if they have yet to be added, or {@code -1-ord}
     * if they were already present.
     */
    public abstract long add(long owningBucketOrd, long value);

    /**
     * Count the buckets in {@code owningBucketOrd}.
     * <p>
     * Some aggregations expect this to be fast but most wouldn't
     * mind particularly if it weren't.
     */
    public abstract long bucketsInOrd(long owningBucketOrd);

    /**
     * Find the {@code owningBucketOrd, value} pair. Return the ord for
     * their bucket if they have been added or {@code -1} if they haven't.
     */
    public abstract long find(long owningBucketOrd, long value);

    /**
     * Returns the value currently associated with the bucket ordinal
     */
    public abstract long get(long ordinal);

    /**
     * The number of collected buckets.
     */
    public abstract long size();

    /**
     * The maximum possible used {@code owningBucketOrd}.
     */
    public abstract long maxOwningBucketOrd();

    /**
     * Build an iterator for buckets inside {@code owningBucketOrd} in order
     * of increasing ord.
     * <p>
     * When this is first returns it is "unpositioned" and you must call
     * {@link BucketOrdsEnum#next()} to move it to the first value.
     */
    public abstract BucketOrdsEnum ordsEnum(long owningBucketOrd);

    /**
     * An iterator for buckets inside a particular {@code owningBucketOrd}.
     *
     * @opensearch.internal
     */
    public interface BucketOrdsEnum {
        /**
         * Advance to the next value.
         *
         * @return {@code true} if there *is* a next value,
         *         {@code false} if there isn't
         */
        boolean next();

        /**
         * The ordinal of the current value.
         */
        long ord();

        /**
         * The current value.
         */
        long value();

        /**
         * An {@linkplain BucketOrdsEnum} that is empty.
         */
        BucketOrdsEnum EMPTY = new BucketOrdsEnum() {
            @Override
            public boolean next() {
                return false;
            }

            @Override
            public long ord() {
                return 0;
            }

            @Override
            public long value() {
                return 0;
            }
        };
    }

    /**
     * Implementation that only works if it is collecting from a single bucket.
     *
     * @opensearch.internal
     */
    public static class FromSingle extends LongKeyedBucketOrds {
        private final ReorganizingLongHash ords;

        public FromSingle(BigArrays bigArrays) {
            ords = new ReorganizingLongHash(bigArrays);
        }

        @Override
        public long add(long owningBucketOrd, long value) {
            // This is in the critical path for collecting most aggs. Be careful of
            // performance.
            assert owningBucketOrd == 0;
            return ords.add(value);
        }

        @Override
        public long find(long owningBucketOrd, long value) {
            assert owningBucketOrd == 0;
            return ords.find(value);
        }

        @Override
        public long get(long ordinal) {
            return ords.get(ordinal);
        }

        @Override
        public long bucketsInOrd(long owningBucketOrd) {
            assert owningBucketOrd == 0;
            return ords.size();
        }

        @Override
        public long size() {
            return ords.size();
        }

        @Override
        public long maxOwningBucketOrd() {
            return 0;
        }

        @Override
        public BucketOrdsEnum ordsEnum(long owningBucketOrd) {
            assert owningBucketOrd == 0;
            return new BucketOrdsEnum() {
                private long ord = -1;
                private long value;

                @Override
                public boolean next() {
                    ord++;
                    if (ord >= ords.size()) {
                        return false;
                    }
                    value = ords.get(ord);
                    return true;
                }

                @Override
                public long value() {
                    return value;
                }

                @Override
                public long ord() {
                    return ord;
                }
            };
        }

        @Override
        public void close() {
            ords.close();
        }
    }

    /**
     * Implementation that works properly when collecting from many buckets.
     *
     * @opensearch.internal
     */
    public static class FromMany extends LongKeyedBucketOrds {
        private final BigArrays bigArrays;
        private final LongLongHash ords;
        private long maxOwningBucketOrd = -1;
        private LongArray bucketOrdsCounts;
        private boolean hasEnumerated;
        // Lazily-built intrusive per-owningBucketOrd singly-linked list storing (ord + 1) so 0 marks empty/end.
        private LongArray headOrd;
        private LongArray tailOrd;
        private LongArray nextOrd;

        public FromMany(BigArrays bigArrays) {
            this.bigArrays = bigArrays;
            ords = new LongLongHash(2, bigArrays);
            bucketOrdsCounts = bigArrays.newLongArray(1, true);
        }

        @Override
        public long add(long owningBucketOrd, long value) {
            // This is in the critical path for collecting most aggs. Be careful of
            // performance.
            long ord = ords.add(owningBucketOrd, value);
            if (ord >= 0) {
                if (owningBucketOrd > maxOwningBucketOrd) {
                    maxOwningBucketOrd = owningBucketOrd;
                    bucketOrdsCounts = bigArrays.grow(bucketOrdsCounts, owningBucketOrd + 1);
                }
                bucketOrdsCounts.increment(owningBucketOrd, 1);
                if (headOrd != null) {
                    appendToOwningBucketIndex(owningBucketOrd, ord);
                }
            }
            return ord;
        }

        @Override
        public long find(long owningBucketOrd, long value) {
            return ords.find(owningBucketOrd, value);
        }

        @Override
        public long get(long ordinal) {
            return ords.getKey2(ordinal);
        }

        @Override
        public long bucketsInOrd(long owningBucketOrd) {
            if (owningBucketOrd < 0 || owningBucketOrd >= bucketOrdsCounts.size()) {
                return 0;
            }
            return bucketOrdsCounts.get(owningBucketOrd);
        }

        @Override
        public long size() {
            return ords.size();
        }

        @Override
        public long maxOwningBucketOrd() {
            return maxOwningBucketOrd;
        }

        @Override
        public BucketOrdsEnum ordsEnum(long owningBucketOrd) {
            if (bucketsInOrd(owningBucketOrd) == 0) {
                return BucketOrdsEnum.EMPTY;
            }
            if (maxOwningBucketOrd == 0) {
                return new BucketOrdsEnum() {
                    private long ord = -1;
                    private long value;

                    @Override
                    public boolean next() {
                        ord++;
                        if (ord >= ords.size()) {
                            return false;
                        }
                        value = ords.getKey2(ord);
                        return true;
                    }

                    @Override
                    public long value() {
                        return value;
                    }

                    @Override
                    public long ord() {
                        return ord;
                    }
                };
            }
            if (headOrd == null) {
                if (hasEnumerated == false) {
                    hasEnumerated = true;
                    return linearOrdsEnum(owningBucketOrd);
                }
                buildOwningBucketIndex();
            }
            final long firstEncodedOrd = headOrd.get(owningBucketOrd);
            return new BucketOrdsEnum() {
                private long nextEncodedOrd = firstEncodedOrd;
                private long ord = -1;
                private long value;

                @Override
                public boolean next() {
                    if (nextEncodedOrd == 0) {
                        return false;
                    }
                    ord = nextEncodedOrd - 1;
                    value = ords.getKey2(ord);
                    nextEncodedOrd = nextOrd.get(ord);
                    return true;
                }

                @Override
                public long value() {
                    return value;
                }

                @Override
                public long ord() {
                    return ord;
                }
            };
        }

        private BucketOrdsEnum linearOrdsEnum(long owningBucketOrd) {
            return new BucketOrdsEnum() {
                private long ord = -1;
                private long value;

                @Override
                public boolean next() {
                    while (true) {
                        ord++;
                        if (ord >= ords.size()) {
                            return false;
                        }
                        if (ords.getKey1(ord) == owningBucketOrd) {
                            value = ords.getKey2(ord);
                            return true;
                        }
                    }
                }

                @Override
                public long value() {
                    return value;
                }

                @Override
                public long ord() {
                    return ord;
                }
            };
        }

        private void buildOwningBucketIndex() {
            long size = ords.size();
            long owningSize = maxOwningBucketOrd + 1;
            LongArray newHeadOrd = null;
            LongArray newTailOrd = null;
            LongArray newNextOrd = null;
            boolean success = false;
            try {
                newHeadOrd = bigArrays.newLongArray(owningSize, true);
                newTailOrd = bigArrays.newLongArray(owningSize, true);
                newNextOrd = bigArrays.newLongArray(size, true);
                for (long ord = 0; ord < size; ord++) {
                    long owningOrd = ords.getKey1(ord);
                    long encodedOrd = ord + 1;
                    long prevTail = newTailOrd.get(owningOrd);
                    if (prevTail == 0) {
                        newHeadOrd.set(owningOrd, encodedOrd);
                    } else {
                        newNextOrd.set(prevTail - 1, encodedOrd);
                    }
                    newTailOrd.set(owningOrd, encodedOrd);
                }
                this.headOrd = newHeadOrd;
                this.tailOrd = newTailOrd;
                this.nextOrd = newNextOrd;
                success = true;
            } finally {
                if (success == false) {
                    Releasables.close(newHeadOrd, newTailOrd, newNextOrd);
                }
            }
        }

        private void appendToOwningBucketIndex(long owningBucketOrd, long ord) {
            if (owningBucketOrd >= headOrd.size()) {
                headOrd = bigArrays.grow(headOrd, owningBucketOrd + 1);
                tailOrd = bigArrays.grow(tailOrd, owningBucketOrd + 1);
            }
            if (ord >= nextOrd.size()) {
                nextOrd = bigArrays.grow(nextOrd, ord + 1);
            }
            long encodedOrd = ord + 1;
            long prevTail = tailOrd.get(owningBucketOrd);
            if (prevTail == 0) {
                headOrd.set(owningBucketOrd, encodedOrd);
            } else {
                nextOrd.set(prevTail - 1, encodedOrd);
            }
            tailOrd.set(owningBucketOrd, encodedOrd);
        }

        @Override
        public void close() {
            Releasables.close(ords, bucketOrdsCounts, headOrd, tailOrd, nextOrd);
        }
    }
}
