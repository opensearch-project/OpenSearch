/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.index.Message;

/**
 * A document read from the source index, encoded as an ingestion payload.
 */
public class IndexMessage implements Message<byte[]> {
    private final byte[] payload;
    private final Long timestamp;

    /**
     * Constructor
     * @param payload the JSON payload ({@code _id}, {@code _op_type}, {@code _source})
     * @param timestamp the time the document was read, in milliseconds
     */
    public IndexMessage(byte[] payload, Long timestamp) {
        this.payload = payload;
        this.timestamp = timestamp;
    }

    @Override
    public byte[] getPayload() {
        return payload;
    }

    @Override
    public Long getTimestamp() {
        return timestamp;
    }
}
