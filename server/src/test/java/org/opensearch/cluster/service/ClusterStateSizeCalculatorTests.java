/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.service;

import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;

public class ClusterStateSizeCalculatorTests extends OpenSearchTestCase {

    public void testNullStateHasZeroSize() {
        assertEquals(0L, new ClusterStateSizeCalculator().sizeInBytes(null));
    }

    public void testSizeMatchesSerializedSize() throws IOException {
        ClusterState state = randomState(randomIntBetween(0, 5));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            state.writeTo(out);
            assertEquals(out.bytes().length(), new ClusterStateSizeCalculator().sizeInBytes(state));
        }
    }

    public void testSizeGrowsWithState() {
        long small = new ClusterStateSizeCalculator().sizeInBytes(randomState(1));
        long large = new ClusterStateSizeCalculator().sizeInBytes(randomState(20));
        assertTrue("expected [" + large + "] > [" + small + "]", large > small);
        assertTrue(small > 0);
    }

    public void testSizeIsCachedForSameState() {
        ClusterStateSizeCalculator calculator = new ClusterStateSizeCalculator();
        ClusterState state = randomState(3);
        long first = calculator.sizeInBytes(state);
        assertEquals(first, calculator.sizeInBytes(state));
    }

    public void testSizeRecomputedWhenStateChanges() {
        ClusterStateSizeCalculator calculator = new ClusterStateSizeCalculator();
        ClusterState state = randomState(1);
        long before = calculator.sizeInBytes(state);

        ClusterState bigger = ClusterState.builder(randomState(15)).version(state.version() + 1).build();
        long after = calculator.sizeInBytes(bigger);
        assertNotEquals(before, after);
        assertTrue(after > before);
    }

    private static ClusterState randomState(int numIndices) {
        Metadata.Builder metadata = Metadata.builder();
        for (int i = 0; i < numIndices; i++) {
            metadata.put(
                IndexMetadata.builder("index-" + i)
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, org.opensearch.Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
            );
        }
        return ClusterState.builder(new ClusterName("test")).metadata(metadata).build();
    }
}
