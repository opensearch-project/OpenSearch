/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.search.Query;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.test.OpenSearchTestCase;

import java.nio.ByteBuffer;

public class IndexOffsetTests extends OpenSearchTestCase {

    public void testGetter() {
        assertEquals(12345L, new IndexOffset(12345L).getSeqNo());
    }

    public void testNegativeSeqNoRejected() {
        expectThrows(IllegalArgumentException.class, () -> new IndexOffset(-1));
    }

    public void testEqualsAndHashCode() {
        IndexOffset a = new IndexOffset(7);
        IndexOffset b = new IndexOffset(7);
        IndexOffset c = new IndexOffset(8);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
        assertNotEquals(a, null);
    }

    public void testSerializeAndAsString() {
        IndexOffset offset = new IndexOffset(12345L);
        assertArrayEquals(ByteBuffer.allocate(Long.BYTES).putLong(12345L).array(), offset.serialize());
        assertEquals("12345", offset.asString());
    }

    public void testAsPointField() {
        LongPoint field = (LongPoint) new IndexOffset(42).asPointField("_offset");
        assertEquals("_offset", field.name());
        assertEquals(42L, field.numericValue().longValue());
    }

    public void testRangeQueryGreaterThan() {
        Query expected = LongPoint.newRangeQuery("_offset", 42, Long.MAX_VALUE);
        assertEquals(expected, new IndexOffset(42).newRangeQueryGreaterThan("_offset"));
    }

    public void testCompareTo() {
        assertTrue(new IndexOffset(1).compareTo(new IndexOffset(2)) < 0);
        assertTrue(new IndexOffset(2).compareTo(new IndexOffset(1)) > 0);
        assertEquals(0, new IndexOffset(2).compareTo(new IndexOffset(2)));
    }

    public void testCompareToRejectsNullAndForeignPointers() {
        expectThrows(IllegalArgumentException.class, () -> new IndexOffset(1).compareTo(null));
        IngestionShardPointer foreign = new IngestionShardPointer() {
            public byte[] serialize() {
                return new byte[0];
            }

            public String asString() {
                return "";
            }

            public org.apache.lucene.document.Field asPointField(String fieldName) {
                return null;
            }

            public Query newRangeQueryGreaterThan(String fieldName) {
                return null;
            }

            public int compareTo(IngestionShardPointer o) {
                return 0;
            }
        };
        expectThrows(IllegalArgumentException.class, () -> new IndexOffset(1).compareTo(foreign));
    }

    public void testToString() {
        assertEquals("IndexOffset{seqNo=5}", new IndexOffset(5).toString());
    }
}
