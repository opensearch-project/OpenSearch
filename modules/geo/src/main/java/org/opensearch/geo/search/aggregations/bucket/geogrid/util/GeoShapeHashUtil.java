/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.geo.search.aggregations.bucket.geogrid.util;

import org.apache.lucene.util.BitUtil;
import org.opensearch.common.geo.GeoBoundingBox;
import org.opensearch.common.geo.GeoShapeDocValue;
import org.opensearch.geometry.Rectangle;
import org.opensearch.geometry.utils.Geohash;

import java.util.ArrayList;
import java.util.List;

/**
 * We have a {@link Geohash} class present at the libs level, not using that because while encoding the shapes we need
 * {@link GeoShapeDocValue}. This class provided the utilities encode the shape as GeoHashes
 */
public class GeoShapeHashUtil {
    private static final int DIRECT_SCAN_LIMIT = 64;
    private static final int PRECISION_BITS = 4;
    private static final int BITS_PER_CHARACTER = 5;

    /**
     * The function encodes the shape provided as {@link GeoShapeDocValue} to a {@link List} of {@link Long} values
     * (representing the GeoHashes) which are intersecting with the shapes at a given precision.
     *
     * @param geoShapeDocValue {@link GeoShapeDocValue}
     * @param precision int
     * @return {@link List} containing encoded {@link Long} values
     */
    public static List<Long> encodeShape(final GeoShapeDocValue geoShapeDocValue, final int precision) {
        return encodeShape(geoShapeDocValue, precision, null);
    }

    public static List<Long> encodeShape(final GeoShapeDocValue geoShapeDocValue, final int precision, final Rectangle bounds) {
        final GeoShapeDocValue.BoundingRectangle shapeBounds = geoShapeDocValue.getBoundingRectangle();
        final Rectangle boundingRectangle = bounds == null ? shapeBounds.toRectangle() : shapeBounds.intersect(bounds);
        if (boundingRectangle.isEmpty()) {
            return List.of();
        }
        final List<Long> encodedValues = new ArrayList<>();
        long topLeftGeoHash = Geohash.longEncode(boundingRectangle.getMinX(), boundingRectangle.getMaxY(), precision);
        long topRightGeoHash = Geohash.longEncode(boundingRectangle.getMaxX(), boundingRectangle.getMaxY(), precision);
        long bottomRightGeoHash = Geohash.longEncode(boundingRectangle.getMaxX(), boundingRectangle.getMinY(), precision);

        if (bounds != null) {
            final HashRange range = new HashRange(
                column(topLeftGeoHash),
                column(bottomRightGeoHash),
                row(bottomRightGeoHash),
                row(topLeftGeoHash)
            );
            if (range.cellCount() > DIRECT_SCAN_LIMIT) {
                collectShapeHashes(geoShapeDocValue, precision, range, bounds, "", encodedValues);
                return encodedValues;
            }
        }

        long currentValue = topLeftGeoHash;
        long rightMax = topRightGeoHash;
        long tempCurrent = currentValue;
        while (true) {
            // Check if the cell overlaps the bounds, if supplied, and intersects the shape.
            final String hash = Geohash.stringEncode(tempCurrent);
            final Rectangle geohashRectangle = bounds == null ? Geohash.toBoundingBox(hash) : nonWrappingCellBounds(hash);
            if ((bounds == null || GeoBoundingBox.cellOverlapsBounds(geohashRectangle, bounds))
                && geoShapeDocValue.isIntersectingRectangle(geohashRectangle)) {
                encodedValues.add(tempCurrent);
            }

            // Breaking condition
            if (tempCurrent == bottomRightGeoHash) {
                break;
            }
            // now change the iterator => tempCurrent
            if (tempCurrent == rightMax) {
                // move to next row
                tempCurrent = Geohash.longEncode(Geohash.getNeighbor(Geohash.stringEncode(currentValue), precision, 0, -1));
                currentValue = tempCurrent;
                // update right max
                rightMax = Geohash.longEncode(Geohash.getNeighbor(Geohash.stringEncode(rightMax), precision, 0, -1));
            } else {
                // move to next column
                tempCurrent = Geohash.longEncode(Geohash.getNeighbor(Geohash.stringEncode(tempCurrent), precision, 1, 0));
            }
        }
        return encodedValues;
    }

    private static long column(long hash) {
        // Lon-first 5-bit characters end on a longitude bit only at odd levels; the level's low bit gives that parity.
        boolean oddPrecision = (hash & 1) != 0;
        return BitUtil.deinterleave(hash >>> (PRECISION_BITS + (oddPrecision ? 0 : 1)));
    }

    private static long row(long hash) {
        boolean oddPrecision = (hash & 1) != 0;
        return BitUtil.deinterleave(hash >>> (PRECISION_BITS + (oddPrecision ? 1 : 0)));
    }

    private static Rectangle nonWrappingCellBounds(String hash) {
        Rectangle bounds = Geohash.toBoundingBox(hash);
        return bounds.getMaxX() < bounds.getMinX() ? new Rectangle(bounds.getMinX(), 180, bounds.getMaxY(), bounds.getMinY()) : bounds;
    }

    private record HashRange(long minColumn, long maxColumn, long minRow, long maxRow) {
        long cellCount() {
            return (maxColumn - minColumn + 1) * (maxRow - minRow + 1);
        }

        boolean overlapsDescendants(long hash, int level, int precision) {
            int targetBits = precision * BITS_PER_CHARACTER;
            int prefixBits = level * BITS_PER_CHARACTER;
            long width = 1L << ((targetBits + 1) / 2 - (prefixBits + 1) / 2);
            long height = 1L << (targetBits / 2 - prefixBits / 2);
            long firstColumn = column(hash) * width;
            long firstRow = row(hash) * height;
            return firstColumn <= maxColumn && firstColumn + width > minColumn && firstRow <= maxRow && firstRow + height > minRow;
        }
    }

    private static void collectShapeHashes(
        final GeoShapeDocValue geoShapeDocValue,
        int precision,
        HashRange range,
        Rectangle bounds,
        String prefix,
        List<Long> cells
    ) {
        for (String hash : Geohash.getSubGeohashes(prefix)) {
            long key = Geohash.longEncode(hash);
            int level = hash.length();
            if (range.overlapsDescendants(key, level, precision) == false) {
                continue;
            }
            Rectangle cell = nonWrappingCellBounds(hash);
            if (GeoBoundingBox.cellOverlapsBounds(cell, bounds) == false || geoShapeDocValue.isIntersectingRectangle(cell) == false) {
                continue;
            }
            if (level == precision) {
                cells.add(key);
            } else {
                collectShapeHashes(geoShapeDocValue, precision, range, bounds, hash, cells);
            }
        }
    }
}
