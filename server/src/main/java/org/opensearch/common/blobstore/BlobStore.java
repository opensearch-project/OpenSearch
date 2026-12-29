/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.common.blobstore;

import org.opensearch.cluster.metadata.RepositoryMetadata;

import java.io.Closeable;
import java.util.Collections;
import java.util.Map;

/**
 * An interface for storing blobs.
 *
 * @opensearch.internal
 */
public interface BlobStore extends Closeable {

    /**
     * Get a blob container instance for storing blobs at the given {@link BlobPath}.
     */
    BlobContainer blobContainer(BlobPath path);

    /** Returns whether the repository explicitly rejected this operation due to throttling. */
    default boolean isThrottlingException(Exception failure) {
        return false;
    }

    /**
     * Returns statistics on the count of operations that have been performed on this blob store
     */
    /**
     * Returns statistics on the count of operations that have been performed on this blob store
     */
    default Map<String, Long> stats() {
        return Collections.emptyMap();
    }

    /**
     * Returns details statistics of operations that have been performed on this blob store
     */
    default Map<Metric, Map<String, Long>> extendedStats() {
        return Collections.emptyMap();
    }

    /**
     * Reload the blob store inplace
     */
    default void reload(RepositoryMetadata repositoryMetadata) {}

    /**
     * Returns a boolean indicating if blobStore has object metadata support enabled
     */
    default boolean isBlobMetadataEnabled() {
        return false;
    }

    /**
     * Metrics for BlobStore interactions
     */
    enum Metric {
        GENERIC_STATS("generic_stats"),
        REQUEST_SUCCESS("request_success_total"),
        REQUEST_FAILURE("request_failures_total"),
        REQUEST_LATENCY("request_time_in_millis"),
        RETRY_COUNT("request_retry_count_total");

        private String metricName;

        Metric(String name) {
            this.metricName = name;
        }

        public String metricName() {
            return this.metricName;
        }
    }

}
