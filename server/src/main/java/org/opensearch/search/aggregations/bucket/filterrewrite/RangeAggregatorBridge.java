/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.aggregations.bucket.filterrewrite;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.opensearch.index.mapper.DateFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.NumericPointEncoder;
import org.opensearch.search.aggregations.bucket.range.RangeAggregator;
import org.opensearch.search.aggregations.support.ValuesSource;
import org.opensearch.search.aggregations.support.ValuesSourceConfig;

import java.io.IOException;
import java.time.Instant;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * For range aggregation
 */
public abstract class RangeAggregatorBridge extends AggregatorBridge {

    private static final long MAX_NANOSECONDS_MILLIS = DateFieldMapper.Resolution.NANOSECONDS.clampToValidRange(Instant.MAX).toEpochMilli();

    protected boolean canOptimize(ValuesSourceConfig config, RangeAggregator.Range[] ranges) {
        // Runtime path: FilterRewriteOptimizationContext#canOptimize already gates on parent == null before
        // reaching here, so parent is passed as null.
        if (filterRewriteFastPathApplies(null, config, ranges)) {
            this.fieldType = config.fieldType();
            return true;
        }
        return false;
    }

    /**
     * Whether the range filter-rewrite fast path applies for this aggregation. The single source of truth for
     * the fast-path preconditions — top-level only ({@code parent == null}), searchable numeric field, no
     * script/missing, and non-overlapping ranges. Used both at runtime ({@link #canOptimize}) and by the range
     * aggregator factory to decide intra-segment eligibility: intra-segment search is used only when this
     * returns false (the fast path is unavailable and the doc-by-doc fallback, which parallelizes, runs).
     */
    public static boolean filterRewriteFastPathApplies(Object parent, ValuesSourceConfig config, RangeAggregator.Range[] ranges) {
        // The fast path (BKD point-tree precompute) only runs for a top-level agg; nested aggs collect
        // doc-by-doc under their parent's buckets.
        if (parent != null) {
            return false;
        }
        MappedFieldType fieldType = config.fieldType();
        if (fieldType == null || fieldType.isSearchable() == false || !(fieldType instanceof NumericPointEncoder)) {
            return false;
        }
        if (config.script() != null || config.missing() != null) {
            return false;
        }
        if ((config.getValuesSource() instanceof ValuesSource.Numeric.FieldData) == false) {
            return false;
        }
        // ranges are already sorted by from and then to; the fast path requires non-overlapping ranges
        double prevTo = ranges[0].getTo();
        for (int i = 1; i < ranges.length; i++) {
            if (prevTo > ranges[i].getFrom()) {
                return false;
            }
            prevTo = ranges[i].getTo();
        }
        return true;
    }

    protected void buildRanges(RangeAggregator.Range[] ranges) {
        assert fieldType instanceof NumericPointEncoder;
        NumericPointEncoder numericPointEncoder = (NumericPointEncoder) fieldType;
        byte[][] lowers = new byte[ranges.length][];
        byte[][] uppers = new byte[ranges.length][];
        int inclusiveUpperIndex = -1;
        for (int i = 0; i < ranges.length; i++) {
            byte[] lower = numericPointEncoder.encodePoint(toPointValue(ranges[i].getFrom()));
            byte[] upper = numericPointEncoder.encodePoint(toPointValue(ranges[i].getTo()));
            lowers[i] = lower;
            uppers[i] = upper;
            if (upperBoundClampedToMax(ranges[i])) {
                assert inclusiveUpperIndex == -1
                    : "non-overlapping ranges allow at most one clamped upper bound with an unclamped lower one";
                inclusiveUpperIndex = i;
            }
        }

        setRanges.accept(new Ranges(lowers, uppers, inclusiveUpperIndex));
    }

    /**
     * Range bounds are in milliseconds for date fields, while date_nanos points are indexed in nanoseconds.
     * Rounding up matches the doc-by-doc path, which compares whole-millisecond values against the bounds,
     * and clamping covers unbounded ranges and bounds outside the date_nanos range.
     */
    private Number toPointValue(double bound) {
        if (isDateNanos()) {
            DateFieldMapper.Resolution nanos = DateFieldMapper.Resolution.NANOSECONDS;
            return nanos.convert(nanos.clampToValidRange(Instant.ofEpochMilli((long) Math.ceil(bound))));
        }
        return bound;
    }

    /**
     * Whether the range's upper bound lies beyond the date_nanos range, so {@link #toPointValue} clamped it
     * down to the max nanosecond value. The doc-by-doc path compares millisecond values against the unclamped
     * bound and counts a document stored at that max value, so the clamped bound must be treated as inclusive.
     * Not the case when the lower bound clamps down too: such a range matches nothing on the doc-by-doc path.
     */
    private boolean upperBoundClampedToMax(RangeAggregator.Range range) {
        return isDateNanos() && Math.ceil(range.getTo()) > MAX_NANOSECONDS_MILLIS && Math.ceil(range.getFrom()) <= MAX_NANOSECONDS_MILLIS;
    }

    private boolean isDateNanos() {
        return fieldType instanceof DateFieldMapper.DateFieldType dateFieldType
            && dateFieldType.resolution() == DateFieldMapper.Resolution.NANOSECONDS;
    }

    @Override
    final Ranges tryBuildRangesFromSegment(LeafReaderContext leaf) {
        throw new UnsupportedOperationException("Range aggregation should not build ranges at segment level");
    }

    @Override
    final FilterRewriteOptimizationContext.OptimizeResult tryOptimize(
        PointValues values,
        BiConsumer<Long, Long> incrementDocCount,
        Ranges ranges,
        FilterRewriteOptimizationContext.SubAggCollectorParam subAggCollectorParam
    ) throws IOException {
        int size = Integer.MAX_VALUE;

        Function<Integer, Long> getBucketOrd = (activeIndex) -> bucketOrdProducer().apply(activeIndex);

        return getResult(values, incrementDocCount, ranges, getBucketOrd, size, subAggCollectorParam);
    }

    /**
     * Provides a function to produce bucket ordinals from index of the corresponding range in the range array
     */
    protected abstract Function<Object, Long> bucketOrdProducer();
}
