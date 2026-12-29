/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.test.OpenSearchTestCase;

public class IndexMessageTests extends OpenSearchTestCase {
    public void testGetters() {
        byte[] payload = new byte[] { 1, 2, 3 };
        IndexMessage message = new IndexMessage(payload, 99L);
        assertArrayEquals(payload, message.getPayload());
        assertEquals(Long.valueOf(99L), message.getTimestamp());
    }
}
