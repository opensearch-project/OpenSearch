/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.search.Query;
import org.opensearch.index.IngestionShardPointer;

import java.nio.ByteBuffer;

/**
 * Pointer into a source index shard: the {@code _seq_no} of a document. This is the only state kept per target shard.
 */
public class IndexOffset implements IngestionShardPointer {

    private final long seqNo;

    /**
     * Constructor
     * @param seqNo the sequence number of the source shard operation
     */
    public IndexOffset(long seqNo) {
        if (seqNo < 0) {
            throw new IllegalArgumentException("seqNo must be non-negative, got: " + seqNo);
        }
        this.seqNo = seqNo;
    }

    /**
     * Returns the sequence number this pointer refers to.
     *
     * @return the sequence number
     */
    public long getSeqNo() {
        return seqNo;
    }

    @Override
    public byte[] serialize() {
        return ByteBuffer.allocate(Long.BYTES).putLong(seqNo).array();
    }

    @Override
    public String asString() {
        return Long.toString(seqNo);
    }

    @Override
    public Field asPointField(String fieldName) {
        return new LongPoint(fieldName, seqNo);
    }

    @Override
    public Query newRangeQueryGreaterThan(String fieldName) {
        return LongPoint.newRangeQuery(fieldName, seqNo, Long.MAX_VALUE);
    }

    @Override
    public int compareTo(IngestionShardPointer o) {
        if (o == null) {
            throw new IllegalArgumentException("the pointer is null");
        }
        if (!(o instanceof IndexOffset other)) {
            throw new IllegalArgumentException("the pointer is of type " + o.getClass() + " and not IndexOffset");
        }
        return Long.compare(seqNo, other.seqNo);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof IndexOffset that)) return false;
        return seqNo == that.seqNo;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(seqNo);
    }

    @Override
    public String toString() {
        return "IndexOffset{seqNo=" + seqNo + '}';
    }
}
