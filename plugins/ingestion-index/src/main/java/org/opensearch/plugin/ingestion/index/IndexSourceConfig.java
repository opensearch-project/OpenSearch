/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.ingestion.index;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.util.ConfigurationUtils;

import java.util.Map;

/**
 * Configuration of an index ingestion source, read from {@code index.ingestion_source.param.*}.
 */
public class IndexSourceConfig {
    static final String PROP_SOURCE_INDEX = "source_index";
    static final String PROP_IDLE_POLL_INTERVAL = "idle_poll_interval";
    static final TimeValue DEFAULT_IDLE_POLL_INTERVAL = TimeValue.timeValueSeconds(1);
    /** Largest page a single search can return with the default {@code index.max_result_window}. */
    static final int MAX_BATCH_SIZE = 10_000;

    private final String sourceIndex;
    private final int maxBatchSize;
    private final TimeValue idlePollInterval;

    /**
     * Reads and validates the configuration.
     *
     * @param maxPollSize the maximum batch size to read in a single poll; zero or negative means the default
     * @param params the configuration parameters
     */
    public IndexSourceConfig(long maxPollSize, Map<String, Object> params) {
        this(maxPollSize, MAX_BATCH_SIZE, params);
    }

    /**
     * Reads and validates the configuration.
     *
     * @param maxPollSize the maximum batch size to read in a single poll; zero or negative means the default
     * @param maxResultWindow the {@code index.max_result_window} of the source index; a single search cannot return more
     * @param params the configuration parameters
     */
    IndexSourceConfig(long maxPollSize, int maxResultWindow, Map<String, Object> params) {
        this.sourceIndex = ConfigurationUtils.readStringProperty(params, PROP_SOURCE_INDEX);
        if (sourceIndex == null || sourceIndex.isBlank()) {
            throw new IllegalArgumentException("[" + PROP_SOURCE_INDEX + "] is required");
        }
        // compared as long: the poll size is a long and a narrowing cast could turn it into a small or negative number
        long cap = Math.max(1, Math.min(MAX_BATCH_SIZE, maxResultWindow));
        this.maxBatchSize = (int) (maxPollSize <= 0 ? cap : Math.min(maxPollSize, cap));
        String idle = ConfigurationUtils.readStringProperty(params, PROP_IDLE_POLL_INTERVAL, DEFAULT_IDLE_POLL_INTERVAL.getStringRep());
        this.idlePollInterval = TimeValue.parseTimeValue(idle, PROP_IDLE_POLL_INTERVAL);
        if (idlePollInterval.millis() < 0) {
            throw new IllegalArgumentException("[" + PROP_IDLE_POLL_INTERVAL + "] must not be negative");
        }
    }

    /**
     * Returns how long a read that found the source fully consumed suppresses further requests to the source.
     *
     * @return the idle poll interval; zero reads the source on every poll
     */
    public TimeValue getIdlePollInterval() {
        return idlePollInterval;
    }

    /**
     * Returns the name of the source index.
     *
     * @return the name of the source index
     */
    public String getSourceIndex() {
        return sourceIndex;
    }

    /**
     * Returns the maximum number of documents read per search.
     *
     * @return the maximum batch size
     */
    public int getMaxBatchSize() {
        return maxBatchSize;
    }
}
