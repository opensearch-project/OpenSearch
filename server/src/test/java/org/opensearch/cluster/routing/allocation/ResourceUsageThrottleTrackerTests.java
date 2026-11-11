/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.routing.allocation;

import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

public class ResourceUsageThrottleTrackerTests extends OpenSearchTestCase {

    private static final ShardId SHARD_0 = new ShardId(new Index("test", "uuid"), 0);
    private static final ShardId SHARD_1 = new ShardId(new Index("test", "uuid"), 1);

    public void testRecordsShardsPerNode() {
        final ResourceUsageThrottleTracker tracker = new ResourceUsageThrottleTracker();
        tracker.onThrottled("a", SHARD_0);
        tracker.onThrottled("a", SHARD_0);
        tracker.onThrottled("a", SHARD_1);
        tracker.onThrottled("b", SHARD_1);
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of("a", "b")));
        assertThat(tracker.throttledShards("a"), equalTo(Set.of(SHARD_0, SHARD_1)));
        assertThat(tracker.throttledShards("b"), equalTo(Set.of(SHARD_1)));
        assertThat(tracker.throttledShards("c"), equalTo(Set.of()));
    }

    public void testRemovingLastShardRemovesNode() {
        final ResourceUsageThrottleTracker tracker = new ResourceUsageThrottleTracker();
        tracker.onThrottled("a", SHARD_0);
        tracker.onThrottled("a", SHARD_1);
        tracker.remove("a", List.of(SHARD_0));
        assertThat(tracker.throttledShards("a"), equalTo(Set.of(SHARD_1)));
        tracker.remove("a", List.of(SHARD_1));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
        // removing from an unknown node is a no-op
        tracker.remove("b", List.of(SHARD_0));
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }

    public void testRecordAfterRemovalIsKept() {
        final ResourceUsageThrottleTracker tracker = new ResourceUsageThrottleTracker();
        tracker.onThrottled("a", SHARD_0);
        tracker.remove("a", List.of(SHARD_0));
        tracker.onThrottled("a", SHARD_1);
        assertThat(tracker.throttledShards("a"), equalTo(Set.of(SHARD_1)));
    }

    public void testClear() {
        final ResourceUsageThrottleTracker tracker = new ResourceUsageThrottleTracker();
        tracker.onThrottled("a", SHARD_0);
        tracker.onThrottled("b", SHARD_0);
        tracker.clear("a");
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of("b")));
        tracker.clearAll();
        assertThat(tracker.throttledNodeIds(), equalTo(Set.of()));
    }
}
