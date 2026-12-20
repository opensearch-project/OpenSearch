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
import org.opensearch.geometry.MultiLine;
import org.opensearch.geometry.Point;
import org.opensearch.geometry.Rectangle;
import org.opensearch.geometry.utils.Geohash;
import org.opensearch.search.aggregations.bucket.GeoTileUtils;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

public class GeoShapeGridBoundsTests extends OpenSearchTestCase {
    public void testGeohashKeepsEasternmostCellAtMaximumPrecision() {
        Rectangle bounds = new Rectangle(179.9999, 180, 0.0001, 0);
        Point point = new Point(179.9999999, 0.0000501);
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(point);
        long easternmostCell = Geohash.longEncode(point.getX(), point.getY(), 12);
        assertEquals(List.of(easternmostCell), GeoShapeHashUtil.encodeShape(shape, 12, bounds));
    }

    public void testGeohashKeepsCellOfPointAtLongitude180OrLatitude90WhenBoundsStartJustBelowIt() {
        // 180 and 90 degrees are stored as the largest values below them.
        GeoShapeDocValue east = GeoShapeDocValue.createGeometryDocValue(new Point(180, 0.00005));
        Rectangle eastBounds = new Rectangle(Math.nextDown(180.0), 180, 0.0001, 0);
        assertTrue(east.isIntersectingRectangle(eastBounds));
        assertEquals(List.of(Geohash.longEncode(180, 0.00005, 12)), GeoShapeHashUtil.encodeShape(east, 12, eastBounds));

        GeoShapeDocValue north = GeoShapeDocValue.createGeometryDocValue(new Point(0.00005, 90));
        Rectangle northBounds = new Rectangle(0, 0.0001, 90, Math.nextDown(90.0));
        assertTrue(north.isIntersectingRectangle(northBounds));
        assertEquals(List.of(Geohash.longEncode(0.00005, 90, 12)), GeoShapeHashUtil.encodeShape(north, 12, northBounds));
    }

    public void testGeotilePlacesBoundJustWestOfTileEdgeInWestTile() {
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(new Line(new double[] { 89, 91 }, new double[] { 0, 0 }));
        // Rounding gives a bound just west of a tile edge the number of the tile east of it.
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
        long eastCell = Geohash.longEncode(0, 0.1, 4);
        assertFalse(GeoShapeHashUtil.encodeShape(shape, 4, west).contains(eastCell));
        assertTrue(GeoShapeHashUtil.encodeShape(shape, 4, east).contains(eastCell));
    }

    public void testBothGridsReturnNoCellsForShapeOutsideBounds() {
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(new Line(new double[] { 100, 110 }, new double[] { 50, 60 }));
        Rectangle bounds = new Rectangle(-10, 10, 10, -10);
        assertEquals(List.of(), GeoShapeHashUtil.encodeShape(shape, 4, bounds));
        assertEquals(List.of(), GeoTileUtils.encodeShape(shape, 10, bounds));
    }

    public void testBothGridsKeepExactlyTheCellsOverlappingBounds() {
        // A cross that extends beyond the bounds on every side.
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(
            new MultiLine(
                List.of(
                    new Line(new double[] { 10, 22 }, new double[] { 16, 16 }),
                    new Line(new double[] { 16, 16 }, new double[] { 10, 22 })
                )
            )
        );
        Rectangle bounds = new Rectangle(11, 21, 21, 11);
        assertKeepsExactlyTheCellsOverlappingBounds(
            GeoTileUtils.encodeShape(shape, 10),
            GeoTileUtils.encodeShape(shape, 10, bounds),
            bounds,
            GeoTileUtils::toBoundingBox
        );
        assertKeepsExactlyTheCellsOverlappingBounds(
            GeoShapeHashUtil.encodeShape(shape, 4),
            GeoShapeHashUtil.encodeShape(shape, 4, bounds),
            bounds,
            GeoShapeGridBoundsTests::geohashCell
        );
    }

    public void testBothGridsKeepExactlyTheCellsOverlappingBoundsThatCrossDateline() {
        GeoShapeDocValue shape = GeoShapeDocValue.createGeometryDocValue(
            new MultiLine(
                List.of(
                    new Line(new double[] { 170, 179.9 }, new double[] { 10, 12 }),
                    new Line(new double[] { 0, 1 }, new double[] { 10, 12 }),
                    new Line(new double[] { -179.9, -170 }, new double[] { 10, 12 })
                )
            )
        );
        Rectangle bounds = new Rectangle(172, -172, 15, 5);
        List<Long> tiles = GeoTileUtils.encodeShape(shape, 10, bounds);
        assertFalse(tiles.isEmpty());
        assertKeepsExactlyTheCellsOverlappingBounds(GeoTileUtils.encodeShape(shape, 10), tiles, bounds, GeoTileUtils::toBoundingBox);
        List<Long> hashes = GeoShapeHashUtil.encodeShape(shape, 4, bounds);
        assertFalse(hashes.isEmpty());
        assertKeepsExactlyTheCellsOverlappingBounds(
            GeoShapeHashUtil.encodeShape(shape, 4),
            hashes,
            bounds,
            GeoShapeGridBoundsTests::geohashCell
        );
    }

    private void assertKeepsExactlyTheCellsOverlappingBounds(
        List<Long> unbounded,
        List<Long> bounded,
        Rectangle bounds,
        LongFunction<Rectangle> decode
    ) {
        Set<Long> expected = unbounded.stream().filter(key -> overlaps(decode.apply(key), bounds)).collect(Collectors.toSet());
        assertEquals(expected, Set.copyOf(bounded));
        assertEquals("a cell is returned more than once", expected.size(), bounded.size());
    }

    private static Rectangle geohashCell(long key) {
        return Geohash.toBoundingBox(Geohash.stringEncode(key));
    }

    private static boolean overlaps(Rectangle cell, Rectangle bounds) {
        if (bounds.getMinX() > bounds.getMaxX()) {
            return overlaps(cell, new Rectangle(bounds.getMinX(), 180, bounds.getMaxY(), bounds.getMinY()))
                || overlaps(cell, new Rectangle(-180, bounds.getMaxX(), bounds.getMaxY(), bounds.getMinY()));
        }
        return cell.getMinX() < bounds.getMaxX()
            && cell.getMaxX() > bounds.getMinX()
            && cell.getMinY() < bounds.getMaxY()
            && cell.getMaxY() > bounds.getMinY();
    }
}
