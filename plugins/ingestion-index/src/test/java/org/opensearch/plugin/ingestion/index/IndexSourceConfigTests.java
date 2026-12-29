/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.OpenSearchParseException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

public class IndexSourceConfigTests extends OpenSearchTestCase {

    public void testDefaults() {
        IndexSourceConfig config = new IndexSourceConfig(100, Map.of("source_index", "src"));
        assertEquals("src", config.getSourceIndex());
        assertEquals(100, config.getMaxBatchSize());
    }

    public void testSourceIndexRequired() {
        expectThrows(OpenSearchParseException.class, () -> new IndexSourceConfig(100, Map.of()));
        expectThrows(IllegalArgumentException.class, () -> new IndexSourceConfig(100, Map.of("source_index", " ")));
    }

    public void testBatchSizeIsCapped() {
        assertEquals(IndexSourceConfig.MAX_BATCH_SIZE, new IndexSourceConfig(1_000_000, Map.of("source_index", "src")).getMaxBatchSize());
        assertEquals(IndexSourceConfig.MAX_BATCH_SIZE, new IndexSourceConfig(-1, Map.of("source_index", "src")).getMaxBatchSize());
    }

    public void testBatchSizeOfAHugePollSizeDoesNotOverflow() {
        // a narrowing cast would turn 2^32 + 5 into 5, and 2^31 into a negative size
        assertEquals(
            IndexSourceConfig.MAX_BATCH_SIZE,
            new IndexSourceConfig((1L << 32) + 5, Map.of("source_index", "src")).getMaxBatchSize()
        );
        assertEquals(IndexSourceConfig.MAX_BATCH_SIZE, new IndexSourceConfig(1L << 31, Map.of("source_index", "src")).getMaxBatchSize());
        assertEquals(
            IndexSourceConfig.MAX_BATCH_SIZE,
            new IndexSourceConfig(Long.MAX_VALUE, Map.of("source_index", "src")).getMaxBatchSize()
        );
    }

    public void testBatchSizeIsCappedByTheResultWindowOfTheSource() {
        assertEquals(50, new IndexSourceConfig(100, 50, Map.of("source_index", "src")).getMaxBatchSize());
        assertEquals(50, new IndexSourceConfig(-1, 50, Map.of("source_index", "src")).getMaxBatchSize());
        assertEquals(100, new IndexSourceConfig(100, 1_000_000, Map.of("source_index", "src")).getMaxBatchSize());
        assertEquals(
            IndexSourceConfig.MAX_BATCH_SIZE,
            new IndexSourceConfig(-1, 1_000_000, Map.of("source_index", "src")).getMaxBatchSize()
        );
        // a window of 0 still allows progress one document at a time
        assertEquals(1, new IndexSourceConfig(100, 0, Map.of("source_index", "src")).getMaxBatchSize());
    }

    public void testIdlePollInterval() {
        assertEquals(TimeValue.timeValueSeconds(1), new IndexSourceConfig(100, Map.of("source_index", "src")).getIdlePollInterval());
        assertEquals(
            TimeValue.ZERO,
            new IndexSourceConfig(100, Map.of("source_index", "src", "idle_poll_interval", "0ms")).getIdlePollInterval()
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new IndexSourceConfig(100, Map.of("source_index", "src", "idle_poll_interval", "-5s"))
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new IndexSourceConfig(100, Map.of("source_index", "src", "idle_poll_interval", "soon"))
        );
    }
}
