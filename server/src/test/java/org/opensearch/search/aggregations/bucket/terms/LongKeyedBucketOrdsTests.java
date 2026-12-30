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

import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.BigArrays;
import org.opensearch.common.util.MockBigArrays;
import org.opensearch.common.util.MockPageCacheRecycler;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.search.aggregations.CardinalityUpperBound;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class LongKeyedBucketOrdsTests extends OpenSearchTestCase {
    private final MockBigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());

    public void testExplicitCollectsFromSingleBucket() {
        collectsFromSingleBucketCase(LongKeyedBucketOrds.build(bigArrays, CardinalityUpperBound.ONE));
    }

    public void testSurpriseCollectsFromSingleBucket() {
        collectsFromSingleBucketCase(LongKeyedBucketOrds.build(bigArrays, CardinalityUpperBound.MANY));
    }

    private void collectsFromSingleBucketCase(LongKeyedBucketOrds ords) {
        try {
            // Test a few explicit values
            assertThat(ords.add(0, 0), equalTo(0L));
            assertThat(ords.add(0, 1000), equalTo(1L));
            assertThat(ords.add(0, 0), equalTo(-1L));
            assertThat(ords.add(0, 1000), equalTo(-2L));
            assertThat(ords.find(0, 0), equalTo(0L));
            assertThat(ords.find(0, 1000), equalTo(1L));

            // And some random values
            Set<Long> seen = new HashSet<>();
            seen.add(0L);
            seen.add(1000L);
            assertThat(ords.size(), equalTo(2L));
            long[] values = new long[scaledRandomIntBetween(1, 10000)];
            for (int i = 0; i < values.length; i++) {
                values[i] = randomValueOtherThanMany(seen::contains, OpenSearchTestCase::randomLong);
                seen.add(values[i]);
            }
            for (int i = 0; i < values.length; i++) {
                assertThat(ords.find(0, values[i]), equalTo(-1L));
                assertThat(ords.add(0, values[i]), equalTo(i + 2L));
                assertThat(ords.find(0, values[i]), equalTo(i + 2L));
                assertThat(ords.size(), equalTo(i + 3L));
                if (randomBoolean()) {
                    assertThat(ords.add(0, 0), equalTo(-1L));
                }
            }
            for (int i = 0; i < values.length; i++) {
                assertThat(ords.add(0, values[i]), equalTo(-1 - (i + 2L)));
            }

            // And the explicit values are still ok
            assertThat(ords.add(0, 0), equalTo(-1L));
            assertThat(ords.add(0, 1000), equalTo(-2L));

            // Check counting values
            assertThat(ords.bucketsInOrd(0), equalTo(values.length + 2L));

            // Check iteration
            LongKeyedBucketOrds.BucketOrdsEnum ordsEnum = ords.ordsEnum(0);
            assertTrue(ordsEnum.next());
            assertThat(ordsEnum.ord(), equalTo(0L));
            assertThat(ordsEnum.value(), equalTo(0L));
            assertTrue(ordsEnum.next());
            assertThat(ordsEnum.ord(), equalTo(1L));
            assertThat(ordsEnum.value(), equalTo(1000L));
            for (int i = 0; i < values.length; i++) {
                assertTrue(ordsEnum.next());
                assertThat(ordsEnum.ord(), equalTo(i + 2L));
                assertThat(ordsEnum.value(), equalTo(values[i]));
            }
            assertFalse(ordsEnum.next());

            assertThat(ords.maxOwningBucketOrd(), equalTo(0L));
        } finally {
            ords.close();
        }
    }

    public void testCollectsFromManyBuckets() {
        try (LongKeyedBucketOrds ords = LongKeyedBucketOrds.build(bigArrays, CardinalityUpperBound.MANY)) {
            // Test a few explicit values
            assertThat(ords.add(0, 0), equalTo(0L));
            assertThat(ords.add(1, 0), equalTo(1L));
            assertThat(ords.add(0, 0), equalTo(-1L));
            assertThat(ords.add(1, 0), equalTo(-2L));
            assertThat(ords.size(), equalTo(2L));
            assertThat(ords.find(0, 0), equalTo(0L));
            assertThat(ords.find(1, 0), equalTo(1L));

            // And some random values
            Set<OwningBucketOrdAndValue> seen = new HashSet<>();
            seen.add(new OwningBucketOrdAndValue(0, 0));
            seen.add(new OwningBucketOrdAndValue(1, 0));
            OwningBucketOrdAndValue[] values = new OwningBucketOrdAndValue[scaledRandomIntBetween(1, 10000)];
            long maxAllowedOwningBucketOrd = scaledRandomIntBetween(0, values.length);
            long maxOwningBucketOrd = Long.MIN_VALUE;
            for (int i = 0; i < values.length; i++) {
                values[i] = randomValueOtherThanMany(
                    seen::contains,
                    () -> new OwningBucketOrdAndValue(randomLongBetween(0, maxAllowedOwningBucketOrd), randomLong())
                );
                seen.add(values[i]);
                maxOwningBucketOrd = Math.max(maxOwningBucketOrd, values[i].owningBucketOrd);
            }
            for (int i = 0; i < values.length; i++) {
                assertThat(ords.find(values[i].owningBucketOrd, values[i].value), equalTo(-1L));
                assertThat(ords.add(values[i].owningBucketOrd, values[i].value), equalTo(i + 2L));
                assertThat(ords.find(values[i].owningBucketOrd, values[i].value), equalTo(i + 2L));
                assertThat(ords.size(), equalTo(i + 3L));
                if (randomBoolean()) {
                    assertThat(ords.add(0, 0), equalTo(-1L));
                }
            }
            for (int i = 0; i < values.length; i++) {
                assertThat(ords.add(values[i].owningBucketOrd, values[i].value), equalTo(-1 - (i + 2L)));
            }

            // And the explicit values are still ok
            assertThat(ords.add(0, 0), equalTo(-1L));
            assertThat(ords.add(1, 0), equalTo(-2L));

            for (long owningBucketOrd = 0; owningBucketOrd <= maxAllowedOwningBucketOrd; owningBucketOrd++) {
                long expectedCount = 0;
                LongKeyedBucketOrds.BucketOrdsEnum ordsEnum = ords.ordsEnum(owningBucketOrd);
                if (owningBucketOrd <= 1) {
                    expectedCount++;
                    assertTrue(ordsEnum.next());
                    assertThat(ordsEnum.ord(), equalTo(owningBucketOrd));
                    assertThat(ordsEnum.value(), equalTo(0L));
                }
                for (int i = 0; i < values.length; i++) {
                    if (values[i].owningBucketOrd == owningBucketOrd) {
                        expectedCount++;
                        assertTrue(ordsEnum.next());
                        assertThat(ordsEnum.ord(), equalTo(i + 2L));
                        assertThat(ordsEnum.value(), equalTo(values[i].value));
                    }
                }
                assertFalse(ordsEnum.next());

                assertThat(ords.bucketsInOrd(owningBucketOrd), equalTo(expectedCount));
            }
            assertFalse(ords.ordsEnum(randomLongBetween(maxOwningBucketOrd + 1, Long.MAX_VALUE)).next());
            assertThat(ords.bucketsInOrd(randomLongBetween(maxOwningBucketOrd + 1, Long.MAX_VALUE)), equalTo(0L));

            assertThat(ords.maxOwningBucketOrd(), greaterThanOrEqualTo(maxOwningBucketOrd));
        }
    }

    public void testFromManyInterleavedAddAndOrdsEnum() {
        try (LongKeyedBucketOrds ords = LongKeyedBucketOrds.build(bigArrays, CardinalityUpperBound.MANY)) {
            assertThat(ords.add(0, 10), equalTo(0L));
            assertThat(ords.add(2, 20), equalTo(1L));
            assertThat(ords.add(0, 30), equalTo(2L));
            assertThat(ords.add(2, 40), equalTo(3L));

            // 1st non-empty ordsEnum uses linear scan; 2nd builds the lazy index
            assertOrdsEnum(ords.ordsEnum(0), new long[][] { { 0, 10 }, { 2, 30 } });
            assertOrdsEnum(ords.ordsEnum(2), new long[][] { { 1, 20 }, { 3, 40 } });
            assertFalse(ords.ordsEnum(1).next());
            assertFalse(ords.ordsEnum(-1).next());
            assertThat(ords.bucketsInOrd(-1), equalTo(0L));

            // Interleaved adds after index is built:
            // 1) existing owner, 2) previously empty owner (< max), 3) new owner (> max), 4) duplicate
            assertThat(ords.add(0, 50), equalTo(4L));
            assertThat(ords.add(1, 60), equalTo(5L));
            assertThat(ords.add(5, 70), equalTo(6L));
            assertThat(ords.add(0, 10), equalTo(-1L)); // duplicate must not alter chain

            assertOrdsEnum(ords.ordsEnum(0), new long[][] { { 0, 10 }, { 2, 30 }, { 4, 50 } });
            assertOrdsEnum(ords.ordsEnum(1), new long[][] { { 5, 60 } });
            assertOrdsEnum(ords.ordsEnum(2), new long[][] { { 1, 20 }, { 3, 40 } });
            assertFalse(ords.ordsEnum(3).next());
            assertOrdsEnum(ords.ordsEnum(5), new long[][] { { 6, 70 } });
            assertThat(ords.bucketsInOrd(0), equalTo(3L));
            assertThat(ords.bucketsInOrd(1), equalTo(1L));
            assertThat(ords.bucketsInOrd(5), equalTo(1L));
            assertThat(ords.maxOwningBucketOrd(), equalTo(5L));
        }
    }

    public void testFromManyIndexCircuitBreakerCleanup() {
        AtomicInteger failOnAlloc = new AtomicInteger(-1);
        AtomicLong usedBytes = new AtomicLong();
        NoneCircuitBreakerService trackingService = new NoneCircuitBreakerService() {
            private final CircuitBreaker trackingBreaker = new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
                @Override
                public double addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                    if (bytes > 0 && failOnAlloc.get() > 0 && failOnAlloc.decrementAndGet() == 0) {
                        throw new CircuitBreakingException(
                            "trip on index alloc",
                            usedBytes.get() + bytes,
                            usedBytes.get(),
                            CircuitBreaker.Durability.TRANSIENT
                        );
                    }
                    return usedBytes.addAndGet(bytes);
                }

                @Override
                public long addWithoutBreaking(long bytes) {
                    return usedBytes.addAndGet(bytes);
                }

                @Override
                public long getUsed() {
                    return usedBytes.get();
                }
            };

            @Override
            public CircuitBreaker getBreaker(String name) {
                return trackingBreaker;
            }
        };
        BigArrays trackedBigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), trackingService).withCircuitBreaking();

        // Normal path: index allocates extra bytes and close() releases everything back to 0
        try (LongKeyedBucketOrds ords = LongKeyedBucketOrds.build(trackedBigArrays, CardinalityUpperBound.MANY)) {
            for (int b = 0; b < 5; b++) {
                for (int p = 0; p < 50; p++) {
                    ords.add(p, b * 100L + p);
                }
            }
            long beforeIndexUsed = usedBytes.get();
            assertTrue(ords.ordsEnum(0).next());
            assertThat(usedBytes.get(), equalTo(beforeIndexUsed)); // 1st enum stays linear, 0 extra bytes
            assertTrue(ords.ordsEnum(1).next());
            assertTrue(usedBytes.get() > beforeIndexUsed); // 2nd enum builds index
        }
        assertThat(usedBytes.get(), equalTo(0L));

        // Failure path: breaker trips on 2nd array allocation inside buildOwningBucketIndex() -> no leaked bytes
        try (LongKeyedBucketOrds ords = LongKeyedBucketOrds.build(trackedBigArrays, CardinalityUpperBound.MANY)) {
            for (int b = 0; b < 2; b++) {
                for (int p = 0; p < 2100; p++) {
                    ords.add(p, b * 4000L + p);
                }
            }
            assertTrue(ords.ordsEnum(0).next());
            long beforeFailUsed = usedBytes.get();
            failOnAlloc.set(2);
            expectThrows(CircuitBreakingException.class, () -> ords.ordsEnum(1));
            assertThat(usedBytes.get(), equalTo(beforeFailUsed));
        }
        assertThat(usedBytes.get(), equalTo(0L));
    }

    private static void assertOrdsEnum(LongKeyedBucketOrds.BucketOrdsEnum ordsEnum, long[][] expectedOrdAndValue) {
        List<long[]> actual = new ArrayList<>();
        while (ordsEnum.next()) {
            actual.add(new long[] { ordsEnum.ord(), ordsEnum.value() });
        }
        assertThat(actual.size(), equalTo(expectedOrdAndValue.length));
        for (int i = 0; i < expectedOrdAndValue.length; i++) {
            assertThat(actual.get(i)[0], equalTo(expectedOrdAndValue[i][0]));
            assertThat(actual.get(i)[1], equalTo(expectedOrdAndValue[i][1]));
        }
        assertFalse(ordsEnum.next());
    }

    private class OwningBucketOrdAndValue {
        private final long owningBucketOrd;
        private final long value;

        OwningBucketOrdAndValue(long owningBucketOrd, long value) {
            this.owningBucketOrd = owningBucketOrd;
            this.value = value;
        }

        @Override
        public String toString() {
            return owningBucketOrd + "/" + value;
        }

        @Override
        public boolean equals(Object obj) {
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            OwningBucketOrdAndValue other = (OwningBucketOrdAndValue) obj;
            return owningBucketOrd == other.owningBucketOrd && value == other.value;
        }

        @Override
        public int hashCode() {
            return Objects.hash(owningBucketOrd, value);
        }
    }
}
