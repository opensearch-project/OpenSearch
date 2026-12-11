/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.service;

import org.opensearch.Version;
import org.opensearch.cluster.coordination.PersistedStateStats;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.VersionUtils;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;

public class ClusterStateStatsTests extends OpenSearchTestCase {

    public void testDefaultStateSizeIsZero() {
        assertEquals(0L, new ClusterStateStats().getStateSizeInBytes());
    }

    public void testSetStateSize() {
        final long size = randomNonNegativeLong();
        ClusterStateStats stats = new ClusterStateStats().setStateSizeInBytes(size);
        assertEquals(size, stats.getStateSizeInBytes());
    }

    public void testSerializationRoundTrip() throws IOException {
        final long size = randomNonNegativeLong();
        ClusterStateStats stats = new ClusterStateStats().setStateSizeInBytes(size);
        stats.stateUpdated();
        stats.stateUpdateFailed();
        stats.stateUpdateTook(randomIntBetween(1, 1000));
        stats.setPersistenceStats(Collections.singletonList(new PersistedStateStats("test")));

        ClusterStateStats read = roundTrip(stats, Version.CURRENT);
        assertEquals(size, read.getStateSizeInBytes());
        assertEquals(stats.getUpdateSuccess(), read.getUpdateSuccess());
        assertEquals(stats.getUpdateFailed(), read.getUpdateFailed());
        assertEquals(stats.getUpdateTotalTimeInMillis(), read.getUpdateTotalTimeInMillis());
        assertEquals(1, read.getPersistenceStats().size());
    }

    public void testSerializationWithOlderVersionOmitsStateSize() throws IOException {
        ClusterStateStats stats = new ClusterStateStats().setStateSizeInBytes(randomLongBetween(1, Long.MAX_VALUE));
        stats.stateUpdated();

        Version older = VersionUtils.randomVersionBetween(random(), Version.V_2_12_0, VersionUtils.getPreviousVersion(Version.V_3_11_0));
        ClusterStateStats read = roundTrip(stats, older);
        assertEquals(0L, read.getStateSizeInBytes());
        assertEquals(stats.getUpdateSuccess(), read.getUpdateSuccess());
    }

    @SuppressWarnings("unchecked")
    public void testXContentContainsStateSize() throws IOException {
        final long size = randomLongBetween(1, Integer.MAX_VALUE);
        ClusterStateStats stats = new ClusterStateStats().setStateSizeInBytes(size);

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        stats.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        Map<String, Object> map = XContentHelper.convertToMap(BytesReference.bytes(builder), false, builder.contentType()).v2();

        Map<String, Object> clusterStateStats = (Map<String, Object>) map.get("cluster_state_stats");
        assertNotNull(clusterStateStats);
        assertEquals(size, ((Number) clusterStateStats.get("state_size_in_bytes")).longValue());
        assertFalse(clusterStateStats.containsKey("state_size"));
        assertTrue(clusterStateStats.containsKey("overall"));
    }

    @SuppressWarnings("unchecked")
    public void testXContentHumanReadable() throws IOException {
        ClusterStateStats stats = new ClusterStateStats().setStateSizeInBytes(2048);

        XContentBuilder builder = XContentFactory.jsonBuilder().humanReadable(true);
        builder.startObject();
        stats.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        Map<String, Object> map = XContentHelper.convertToMap(BytesReference.bytes(builder), false, builder.contentType()).v2();

        Map<String, Object> clusterStateStats = (Map<String, Object>) map.get("cluster_state_stats");
        assertEquals(2048, ((Number) clusterStateStats.get("state_size_in_bytes")).intValue());
        assertEquals("2kb", clusterStateStats.get("state_size"));
    }

    private static ClusterStateStats roundTrip(ClusterStateStats stats, Version version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(version);
            stats.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setVersion(version);
                return new ClusterStateStats(in);
            }
        }
    }
}
