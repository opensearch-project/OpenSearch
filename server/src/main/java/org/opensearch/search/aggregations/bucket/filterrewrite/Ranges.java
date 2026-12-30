/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.bucket.filterrewrite;

import org.apache.lucene.util.ArrayUtil;

/**
 * Internal ranges representation for the filter rewrite optimization
 */
public final class Ranges {
    byte[][] lowers; // inclusive
    byte[][] uppers; // exclusive, except the range at inclusiveUpperIndex
    // Index of the single range whose upper bound is inclusive, or -1. An upper bound clamped down to the
    // field type's max value must include it: the doc-by-doc path compares against the unclamped bound. At
    // most one range can have such a bound, since ranges do not overlap.
    final int inclusiveUpperIndex;
    int size;
    int byteLen;
    ArrayUtil.ByteArrayComparator comparator;

    Ranges(byte[][] lowers, byte[][] uppers) {
        this(lowers, uppers, -1);
    }

    Ranges(byte[][] lowers, byte[][] uppers, int inclusiveUpperIndex) {
        this.lowers = lowers;
        this.uppers = uppers;
        this.inclusiveUpperIndex = inclusiveUpperIndex;
        assert lowers.length == uppers.length;
        this.size = lowers.length;
        this.byteLen = lowers[0].length;
        comparator = ArrayUtil.getUnsignedComparator(byteLen);
    }

    public int getSize() {
        return size;
    }

    public byte[][] getLowers() {
        return lowers;
    }

    public int firstRangeIndex(byte[] globalMin, byte[] globalMax) {
        if (compareByteValue(lowers[0], globalMax) > 0) {
            return -1;
        }
        int i = 0;
        while (rangeEndsBefore(i, globalMin)) {
            i++;
            if (i >= size) {
                return -1;
            }
        }
        return i;
    }

    private boolean rangeEndsBefore(int index, byte[] value) {
        int cmp = compareByteValue(uppers[index], value);
        return index == inclusiveUpperIndex ? cmp < 0 : cmp <= 0;
    }

    public int compareByteValue(byte[] value1, byte[] value2) {
        return comparator.compare(value1, 0, value2, 0);
    }

    public boolean withinLowerBound(byte[] value, byte[] lowerBound) {
        return compareByteValue(value, lowerBound) >= 0;
    }

    public boolean withinUpperBound(byte[] value, int index) {
        int cmp = compareByteValue(value, uppers[index]);
        return index == inclusiveUpperIndex ? cmp <= 0 : cmp < 0;
    }
}
