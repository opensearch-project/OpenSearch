/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.service;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterState;
import org.opensearch.core.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Objects;

/**
 * Computes the size of the serialized (uncompressed) form of a {@link ClusterState}.
 * <p>
 * The state is serialized into a stream which only counts the bytes, so no memory is allocated for the serialized content. As
 * serializing a large cluster state is not free, the last computed result is cached and only recomputed when the state changes.
 *
 * @opensearch.internal
 */
public class ClusterStateSizeCalculator {

    private static final Logger logger = LogManager.getLogger(ClusterStateSizeCalculator.class);

    private volatile CachedSize cachedSize = null;

    /**
     * Returns the serialized size in bytes of the given cluster state. If the size can not be computed, the size of the previously
     * measured state is returned (or 0 if there is none).
     */
    public long sizeInBytes(ClusterState state) {
        if (state == null) {
            return 0;
        }
        final CachedSize cached = cachedSize;
        if (cached != null && cached.matches(state)) {
            return cached.sizeInBytes;
        }
        try {
            final long size = computeSizeInBytes(state);
            cachedSize = new CachedSize(state.stateUUID(), state.term(), state.version(), size);
            return size;
        } catch (Exception e) {
            logger.warn("failed to compute the size of cluster state version [" + state.version() + "]", e);
            return cached == null ? 0 : cached.sizeInBytes;
        }
    }

    static long computeSizeInBytes(ClusterState state) throws IOException {
        try (CountingStreamOutput out = new CountingStreamOutput()) {
            state.writeTo(out);
            return out.length();
        }
    }

    private static final class CachedSize {
        private final String stateUUID;
        private final long term;
        private final long version;
        private final long sizeInBytes;

        private CachedSize(String stateUUID, long term, long version, long sizeInBytes) {
            this.stateUUID = stateUUID;
            this.term = term;
            this.version = version;
            this.sizeInBytes = sizeInBytes;
        }

        private boolean matches(ClusterState state) {
            return version == state.version() && term == state.term() && Objects.equals(stateUUID, state.stateUUID());
        }
    }

    /**
     * A stream output which discards the written bytes and only counts them.
     */
    private static final class CountingStreamOutput extends StreamOutput {
        private long size = 0;

        @Override
        public void writeByte(byte b) {
            ++size;
        }

        @Override
        public void writeBytes(byte[] b, int offset, int length) {
            size += length;
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}

        @Override
        public void reset() {
            size = 0;
        }

        long length() {
            return size;
        }
    }
}
