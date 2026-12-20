/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.geo.search.aggregations.bucket.geogrid.util;

import org.opensearch.common.Nullable;
import org.opensearch.common.geo.GeoBoundingBox;
import org.opensearch.common.geo.GeoShapeDocValue;
import org.opensearch.common.geo.GeoUtils;
import org.opensearch.geometry.Rectangle;
import org.opensearch.geometry.utils.Geohash;

import java.util.ArrayList;
import java.util.List;

/**
 * We have a {@link Geohash} class present at the libs level, not using that because while encoding the shapes we need
 * {@link GeoShapeDocValue}. This class provided the utilities encode the shape as GeoHashes
 */
public class GeoShapeHashUtil {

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

    /**
     * Same as {@link #encodeShape(GeoShapeDocValue, int)}, but returns only the cells that overlap the bounds.
     *
     * @param bounds {@link Rectangle} that may cross the dateline, or {@code null} for no bounds
     */
    public static List<Long> encodeShape(final GeoShapeDocValue geoShapeDocValue, final int precision, @Nullable final Rectangle bounds) {
        final GeoShapeDocValue.BoundingRectangle shapeBounds = geoShapeDocValue.getBoundingRectangle();
        double minX = shapeBounds.getMinX();
        double maxX = shapeBounds.getMaxX();
        double minY = shapeBounds.getMinY();
        double maxY = shapeBounds.getMaxY();
        final List<Long> encodedValues = new ArrayList<>();
        if (bounds != null) {
            // Walk only the cells inside the bounds. A shape outside them is clamped to their edge: a cell there may still intersect it.
            minY = clamp(minY, bounds.getMinY(), bounds.getMaxY());
            maxY = clamp(maxY, bounds.getMinY(), bounds.getMaxY());
            // Bounds that cross the dateline reach both ends of the longitude range, so the shape's longitudes are kept.
            if (bounds.getMinX() <= bounds.getMaxX()) {
                minX = clamp(minX, bounds.getMinX(), bounds.getMaxX());
                maxX = clamp(maxX, bounds.getMinX(), bounds.getMaxX());
            }
        }
        long topLeftGeoHash = Geohash.longEncode(minX, maxY, precision);
        long topRightGeoHash = Geohash.longEncode(maxX, maxY, precision);
        long bottomRightGeoHash = Geohash.longEncode(maxX, minY, precision);

        long currentValue = topLeftGeoHash;
        long rightMax = topRightGeoHash;
        long tempCurrent = currentValue;
        while (true) {
            // Check if the cell overlaps the bounds, if supplied, and intersects the shape.
            final Rectangle geohashRectangle = Geohash.toBoundingBox(Geohash.stringEncode(tempCurrent));
            if ((bounds == null || overlapsBounds(geohashRectangle, bounds))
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

    private static double clamp(double value, double min, double max) {
        return Math.max(min, Math.min(value, max));
    }

    private static boolean overlapsBounds(Rectangle cell, Rectangle bounds) {
        if (cell.getMaxX() < cell.getMinX()) {
            // At the maximum precision Geohash.toBoundingBox ends the easternmost cells at -180 instead of 180.
            cell = new Rectangle(cell.getMinX(), GeoUtils.MAX_LON, cell.getMaxY(), cell.getMinY());
        }
        return GeoBoundingBox.cellOverlapsBounds(cell, bounds);
    }
}
