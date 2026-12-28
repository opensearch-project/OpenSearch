/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store.remote.utils.cache;

public class SegmentedCacheTests extends RefCountedCacheTestCase {
    public SegmentedCacheTests() {
        super(
            SegmentedCache.<String, Long>builder().capacity(CAPACITY).weigher(value -> value).listener(n -> {}).concurrencyLevel(1).build()
        );
    }

    public void testExpansionRetainsEntriesAndChangesEvictionThreshold() {
        var cache = SegmentedCache.<String, Long>builder().capacity(100).concurrencyLevel(1).weigher(weight -> weight).build();
        cache.put("pinned", 40L);
        cache.pin("pinned");
        cache.decRef("pinned");
        cache.put("referenced", 40L);
        assertTrue(cache.increaseCapacity(160, 200));
        assertFalse(cache.increaseCapacity(150, 200));
        assertEquals(160, cache.capacity());
        assertEquals(1, (int) cache.getRef("referenced"));
        assertEquals(40L, cache.pinnedUsage());
        cache.put("idle", 30L);
        cache.decRef("idle");
        assertEquals(110L, cache.usage());
        cache.put("new", 60L);
        assertNull(cache.getRef("idle"));
        assertEquals(140L, cache.usage());
    }

    public void testExpansionRespectsSegmentRoundingAtDiskLimit() {
        var cache = SegmentedCache.<String, Long>builder().capacity(16).concurrencyLevel(4).build();
        assertTrue(cache.increaseCapacity(17, 32));
        assertEquals(20, cache.capacity());
        assertTrue(cache.increaseCapacity(31, 31));
        assertEquals(28, cache.capacity());
        assertFalse(cache.increaseCapacity(31, 31));
        assertTrue(cache.increaseCapacity(Long.MAX_VALUE, Long.MAX_VALUE));
        assertEquals(Long.MAX_VALUE - 3, cache.capacity());
    }
}
