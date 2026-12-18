/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.geo.search.aggregations.bucket.geogrid;

import org.opensearch.common.geo.GeoShapeDocValue;
import org.opensearch.geo.search.aggregations.bucket.geogrid.util.GeoShapeHashUtil;
import org.opensearch.geometry.Line;
import org.opensearch.geometry.Point;
import org.opensearch.geometry.Rectangle;
import org.opensearch.geometry.utils.Geohash;
import org.opensearch.search.aggregations.bucket.GeoTileUtils;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class GeoShapeGridTraversalTests extends OpenSearchTestCase {
    public void testGeotilePrunesEmptyCells() {
        GeoShapeDocValue shape = diagonalShapeSpy();
        List<Long> cells = GeoTileUtils.encodeShape(shape, 12, new Rectangle(7.3, 12.7, 12.7, 7.3));
        assertFalse(cells.isEmpty());
        verify(shape, atMost(800)).isIntersectingRectangle(any(Rectangle.class));
    }

    public void testGeohashPrunesEmptyCells() {
        GeoShapeDocValue shape = diagonalShapeSpy();
        List<Long> cells = GeoShapeHashUtil.encodeShape(shape, 5, new Rectangle(7.3, 12.7, 12.7, 7.3));
        assertFalse(cells.isEmpty());
        verify(shape, atMost(2_500)).isIntersectingRectangle(any(Rectangle.class));
    }

    public void testGeohashPrunesNearEasternDatelineAtMaximumPrecision() {
        GeoShapeDocValue shape = spy(GeoShapeDocValue.createGeometryDocValue(new Point(179.9999999, 0.0000501)));
        List<Long> cells = GeoShapeHashUtil.encodeShape(shape, 12, new Rectangle(179.9999, 180, 0.0001, 0));
        assertEquals(List.of(Geohash.longEncode(179.9999999, 0.0000501, 12)), cells);
        verify(shape, atMost(256)).isIntersectingRectangle(any(Rectangle.class));
    }

    public void testGeotileChecksLongitudeNextToCellEdge() {
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(new Line(new double[] { 89, 91 }, new double[] { 0, 0 }));
        double edge = Math.nextDown(90.0);
        long west = GeoTileUtils.longEncode(89.99, 0, 12);
        long east = GeoTileUtils.longEncode(90.01, 0, 12);
        assertFalse(GeoTileUtils.encodeShape(shape, 12, new Rectangle(89, edge, 1, -1)).contains(east));
        assertTrue(GeoTileUtils.encodeShape(shape, 12, new Rectangle(edge, 91, 1, -1)).contains(west));
    }

    public void testBothGridsExcludeCellsThatOnlyTouchBounds() {
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(new Line(new double[] { -1, 1 }, new double[] { 0.1, 0.1 }));
        Rectangle west = new Rectangle(-0.75, 0, 0.5, -0.5);
        Rectangle east = new Rectangle(0, 0.75, 0.5, -0.5);
        assertFalse(GeoTileUtils.encodeShape(shape, 8, east).contains(GeoTileUtils.longEncode(-0.1, 0.1, 8)));
        for (int precision : new int[] { 4, 5 }) {
            long eastCell = Geohash.longEncode(0, 0.1, precision);
            assertFalse(GeoShapeHashUtil.encodeShape(shape, precision, west).contains(eastCell));
            assertTrue(GeoShapeHashUtil.encodeShape(shape, precision, east).contains(eastCell));
        }
    }

    public void testBoundedTraversalMatchesDirectScan() {
        for (double lon : new double[] { -180, -12, 8, 168 }) {
            for (double lat : new double[] { -90, -12, 8, 78 }) {
                GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(
                    new Line(new double[] { lon + 0.25, lon + 11.75 }, new double[] { lat + 0.25, lat + 11.75 })
                );
                Rectangle bounds = new Rectangle(lon + 1.15, lon + 10.85, lat + 10.85, lat + 1.15);
                assertSameCells(
                    GeoTileUtils.encodeShape(shape, 10),
                    GeoTileUtils.encodeShape(shape, 10, bounds),
                    bounds,
                    GeoTileUtils::toBoundingBox
                );
                assertSameCells(
                    GeoShapeHashUtil.encodeShape(shape, 4),
                    GeoShapeHashUtil.encodeShape(shape, 4, bounds),
                    bounds,
                    key -> Geohash.toBoundingBox(Geohash.stringEncode(key))
                );
            }
        }
    }

    private void assertSameCells(List<Long> full, List<Long> bounded, Rectangle extent, LongFunction<Rectangle> decode) {
        Set<Long> expected = full.stream().filter(key -> {
            Rectangle cell = decode.apply(key);
            return cell.getMinX() < extent.getMaxX()
                && cell.getMaxX() > extent.getMinX()
                && cell.getMinY() < extent.getMaxY()
                && cell.getMaxY() > extent.getMinY();
        }).collect(Collectors.toSet());
        assertEquals(expected, Set.copyOf(bounded));
        assertEquals(expected.size(), bounded.size());
    }

    private GeoShapeDocValue diagonalShapeSpy() {
        return spy(GeoShapeDocValue.createGeometryDocValue(new Line(new double[] { 5, 15 }, new double[] { 5, 15 })));
    }
}
