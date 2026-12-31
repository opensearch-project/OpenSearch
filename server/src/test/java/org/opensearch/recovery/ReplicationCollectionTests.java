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
 *    http://www.apache.org/licenses/LICENSE-2.0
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

package org.opensearch.recovery;

import org.opensearch.OpenSearchException;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.replication.OpenSearchIndexLevelReplicationTestCase;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.store.Store;
import org.opensearch.indices.recovery.RecoveryState;
import org.opensearch.indices.recovery.RecoveryTarget;
import org.opensearch.indices.replication.SegmentReplicationSource;
import org.opensearch.indices.replication.SegmentReplicationTarget;
import org.opensearch.indices.replication.common.ReplicationCollection;
import org.opensearch.indices.replication.common.ReplicationFailedException;
import org.opensearch.indices.replication.common.ReplicationListener;
import org.opensearch.indices.replication.common.ReplicationState;
import org.opensearch.indices.replication.common.ReplicationTarget;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;
import static org.mockito.Mockito.mock;

public class ReplicationCollectionTests extends OpenSearchIndexLevelReplicationTestCase {
    static final ReplicationListener listener = new ReplicationListener() {
        @Override
        public void onDone(ReplicationState state) {

        }

        @Override
        public void onFailure(ReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {

        }
    };

    public void testLastAccessTimeUpdate() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final IndexShard shard = shards.addReplica();
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shard);
            try {
                final long lastSeenTime = collection.getTarget(recoveryId).lastAccessTime();
                // a plain lookup is not activity
                try (ReplicationCollection.ReplicationRef<RecoveryTarget> status = collection.get(recoveryId)) {
                    assertThat(status.get().lastAccessTime(), equalTo(lastSeenTime));
                }
                // handling a request sent to the target is
                assertBusy(() -> {
                    try (
                        ReplicationCollection.ReplicationRef<RecoveryTarget> currentStatus = collection.getSafe(recoveryId, shard.shardId())
                    ) {
                        assertThat("access time failed to update", lastSeenTime, lessThan(currentStatus.get().lastAccessTime()));
                    }
                });
            } finally {
                collection.cancel(recoveryId, "life");
            }
        }
    }

    public void testResetKeepsLastAccessTime() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            final long lastAccessTime = collection.getTarget(recoveryId).lastAccessTime();
            final RecoveryTarget resetRecovery = collection.reset(recoveryId, TimeValue.timeValueMinutes(60));
            try {
                assertNotEquals(recoveryId, resetRecovery.getId());
                assertThat("a retry is not activity", resetRecovery.lastAccessTime(), equalTo(lastAccessTime));
            } finally {
                collection.cancel(resetRecovery.getId(), "done");
            }
        }
    }

    public void testResetKeepsRemoteSegmentsSynced() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            assertFalse("a new recovery has not synced remote segments", collection.getTarget(recoveryId).hasSyncedRemoteSegments());

            // an attempt whose remote sync did not finish, for example because it failed partway
            final RecoveryTarget unsyncedRetry = collection.reset(recoveryId, TimeValue.timeValueMinutes(60));
            assertFalse("a sync that did not finish is not carried over", unsyncedRetry.hasSyncedRemoteSegments());

            unsyncedRetry.markRemoteSegmentsSynced();
            final RecoveryTarget syncedRetry = collection.reset(unsyncedRetry.getId(), TimeValue.timeValueMinutes(60));
            try {
                assertTrue("a finished sync is carried over to the retry", syncedRetry.hasSyncedRemoteSegments());
            } finally {
                collection.cancel(syncedRetry.getId(), "done");
            }
        }
    }

    public void testRecoveryTimeoutAcrossResets() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final TimeValue activityTimeout = TimeValue.timeValueMillis(500);
            final CountDownLatch failed = new CountDownLatch(1);
            long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica(), new ReplicationListener() {
                @Override
                public void onDone(ReplicationState state) {}

                @Override
                public void onFailure(ReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    failed.countDown();
                }
            }, activityTimeout);
            // retry far more often than the activity timeout, as a recovery does while its source keeps asking it to wait
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (failed.await(activityTimeout.millis() / 10, TimeUnit.MILLISECONDS) == false && System.nanoTime() < deadline) {
                final RecoveryTarget resetRecovery = collection.reset(recoveryId, activityTimeout);
                if (resetRecovery != null) {
                    recoveryId = resetRecovery.getId();
                }
            }
            try {
                assertEquals("a recovery that only retries must still time out", 0, failed.getCount());
            } finally {
                collection.cancel(recoveryId, "done");
            }
        }
    }

    public void testRecoveryTimeout() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final AtomicBoolean failed = new AtomicBoolean();
            final CountDownLatch latch = new CountDownLatch(1);
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica(), new ReplicationListener() {
                @Override
                public void onDone(ReplicationState state) {
                    latch.countDown();
                }

                @Override
                public void onFailure(ReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    failed.set(true);
                    latch.countDown();
                }
            }, TimeValue.timeValueMillis(100));
            try {
                latch.await(30, TimeUnit.SECONDS);
                assertTrue("recovery failed to timeout", failed.get());
            } finally {
                collection.cancel(recoveryId, "meh");
            }
        }
    }

    public void testStartMultipleReplicationsForSingleShard() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<ReplicationTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final IndexShard shard = shards.addReplica();
            shards.recoverReplica(shard);
            final SegmentReplicationTarget target1 = new SegmentReplicationTarget(
                shard,
                shards.getPrimary().getLatestReplicationCheckpoint(),
                mock(SegmentReplicationSource.class),
                mock(ReplicationListener.class)
            );
            final SegmentReplicationTarget target2 = new SegmentReplicationTarget(
                shard,
                shards.getPrimary().getLatestReplicationCheckpoint(),
                mock(SegmentReplicationSource.class),
                mock(ReplicationListener.class)
            );
            collection.startSafe(target1, TimeValue.timeValueMinutes(30));
            assertThrows(ReplicationFailedException.class, () -> collection.startSafe(target2, TimeValue.timeValueMinutes(30)));
            target1.decRef();
            target2.decRef();
        }
    }

    public void testStartOnAClosedShardCancelsTheTarget() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final IndexShard shard = shards.addReplica();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final DiscoveryNode rNode = getDiscoveryNode(shard.routingEntry().currentNodeId());
            shard.markAsRecovering("remote", new RecoveryState(shard.routingEntry(), shards.getPrimaryNode(), rNode));
            shard.prepareForIndexRecovery();
            // the target is built while the shard is open and is registered after the shard has closed
            final RecoveryTarget target = new RecoveryTarget(shard, shards.getPrimaryNode(), listener, threadPool);
            shard.close("test", false, false);

            final long recoveryId = collection.start(target, TimeValue.timeValueMinutes(60));

            // the close of the shard can no longer cancel the target, so the collection has
            assertNull(collection.getTarget(recoveryId));
            assertEquals(0, target.refCount());
            assertEquals(0, shard.recoveryStats().currentAsTarget());
        }
    }

    public void testStartOnAClosedShardOfAClosingNodeReleasesTheStore() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final IndexShard shard = shards.addReplica();
            shards.recoverReplica(shard);
            // a node that is closing closes its shards and then shuts its scheduler down
            final ThreadPool closing = new TestThreadPool(getTestName());
            terminate(closing);
            final ReplicationCollection<ReplicationTarget> collection = new ReplicationCollection<>(logger, closing);
            // the cancel notifies the listener: another thread must get through the lock of the collection meanwhile
            final AtomicBoolean cancelledOutsideLock = new AtomicBoolean();
            final ReplicationListener cancelListener = new ReplicationListener() {
                @Override
                public void onDone(ReplicationState state) {}

                @Override
                public void onFailure(ReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
                    final Thread other = new Thread(() -> collection.cancelForShard(shard.shardId(), "test"));
                    other.start();
                    try {
                        other.join(TimeUnit.SECONDS.toMillis(10));
                    } catch (InterruptedException interrupted) {
                        throw new AssertionError(interrupted);
                    }
                    cancelledOutsideLock.set(other.isAlive() == false);
                }
            };
            final SegmentReplicationTarget target = new SegmentReplicationTarget(
                shard,
                shards.getPrimary().getLatestReplicationCheckpoint(),
                mock(SegmentReplicationSource.class),
                cancelListener
            );
            shard.close("test", false, false);
            final int refsWithTarget = shard.store().refCount();

            final long replicationId = collection.startSafe(target, TimeValue.timeValueMinutes(30));

            assertNull(collection.getTarget(replicationId));
            assertEquals(refsWithTarget - 1, shard.store().refCount());
            assertTrue(cancelledOutsideLock.get());
        }
    }

    public void testResetOnAClosedShardLeavesNoTarget() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final IndexShard shard = shards.addReplica();
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shard);
            final RecoveryTarget oldTarget = collection.getTarget(recoveryId);
            // the shard closes while a retry of its recovery is on the way
            shard.close("test", false, false);

            assertNull(collection.reset(recoveryId, TimeValue.timeValueMinutes(60)));

            assertThat(collection.size(), equalTo(0));
            assertEquals(0, oldTarget.refCount());
            assertEquals(0, shard.recoveryStats().currentAsTarget());
        }
    }

    public void testStartRacingShardCloseLeavesNoTarget() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            for (int i = 0; i < 50; i++) {
                final IndexShard shard = shards.addReplica();
                final DiscoveryNode rNode = getDiscoveryNode(shard.routingEntry().currentNodeId());
                shard.markAsRecovering("remote", new RecoveryState(shard.routingEntry(), shards.getPrimaryNode(), rNode));
                shard.prepareForIndexRecovery();
                final RecoveryTarget target = new RecoveryTarget(shard, shards.getPrimaryNode(), listener, threadPool);
                // short random waits move the registration across the steps of the close
                final long startWait = randomLongBetween(0, 150_000);
                final long[] closeWaits = { randomLongBetween(0, 50_000), randomLongBetween(0, 50_000), randomLongBetween(0, 50_000) };
                final CyclicBarrier barrier = new CyclicBarrier(2);
                final Thread closer = new Thread(() -> {
                    try {
                        barrier.await();
                        // what the close of a shard does: cancel its targets, close it, cancel its targets again
                        spin(closeWaits[0]);
                        collection.cancelForShard(shard.shardId(), "before close");
                        spin(closeWaits[1]);
                        shard.close("test", false, false);
                        spin(closeWaits[2]);
                        collection.cancelForShard(shard.shardId(), "after close");
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
                closer.start();
                barrier.await();
                spin(startWait);
                collection.start(target, TimeValue.timeValueMinutes(60));
                closer.join();

                assertThat(collection.size(), equalTo(0));
                assertEquals(0, target.refCount());
                shards.removeReplica(shard);
                closeShards(shard);
            }
        }
    }

    private static void spin(long nanos) {
        final long end = System.nanoTime() + nanos;
        while (System.nanoTime() < end) {
            Thread.onSpinWait();
        }
    }

    public void testGetReplicationTargetMultiReplicationsForSingleShard() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final IndexShard shard1 = shards.addReplica();
            final IndexShard shard2 = shards.addReplica();
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shard1);
            final long recoveryId2 = startRecovery(collection, shards.getPrimaryNode(), shard2);
            assertEquals(2, collection.getOngoingReplicationTargetList(shard1.shardId()).size());
            try {
                collection.getOngoingReplicationTarget(shard1.shardId());
            } catch (AssertionError e) {
                assertEquals(e.getMessage(), "More than one on-going replication targets");
            } finally {
                collection.cancel(recoveryId, "meh");
                collection.cancel(recoveryId2, "meh");
            }
            closeShards(shard1, shard2);
        }
    }

    public void testRecoveryCancellation() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            final long recoveryId2 = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            try (ReplicationCollection.ReplicationRef<RecoveryTarget> recoveryRef = collection.get(recoveryId)) {
                ShardId shardId = recoveryRef.get().indexShard().shardId();
                assertTrue("failed to cancel recoveries", collection.cancelForShard(shardId, "test"));
                assertThat("all recoveries should be cancelled", collection.size(), equalTo(0));
            } finally {
                collection.cancel(recoveryId, "meh");
                collection.cancel(recoveryId2, "meh");
            }
        }
    }

    public void testCancelForShardSkipsReleasedTarget() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            final long releasedId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            final long liveId = startRecovery(collection, shards.getPrimaryNode(), shards.addReplica());
            final RecoveryTarget released = collection.getTarget(releasedId);
            final RecoveryTarget live = collection.getTarget(liveId);
            final ShardId shardId = live.shardId();
            // Simulate a target that a concurrent markAsDone/cancel released after cancelForShard read it from the map
            released.cancel("concurrently released");
            assertEquals(0, released.refCount());
            try {
                assertTrue(collection.cancelForShard(shardId, "test"));
                assertEquals(0, collection.size());
                assertEquals("live target should be cancelled and released", 0, live.refCount());
            } finally {
                collection.cancel(liveId, "meh");
            }
        }
    }

    public void testResetRecovery() throws Exception {
        try (ReplicationGroup shards = createGroup(0)) {
            shards.startAll();
            int numDocs = randomIntBetween(1, 15);
            shards.indexDocs(numDocs);
            final ReplicationCollection<RecoveryTarget> collection = new ReplicationCollection<>(logger, threadPool);
            IndexShard shard = shards.addReplica();
            final long recoveryId = startRecovery(collection, shards.getPrimaryNode(), shard);
            RecoveryTarget recoveryTarget = collection.getTarget(recoveryId);
            final int currentAsTarget = shard.recoveryStats().currentAsTarget();
            final int referencesToStore = recoveryTarget.store().refCount();
            IndexShard indexShard = recoveryTarget.indexShard();
            Store store = recoveryTarget.store();
            String tempFileName = recoveryTarget.getTempNameForFile("foobar");
            RecoveryTarget resetRecovery = collection.reset(recoveryId, TimeValue.timeValueMinutes(60));
            final long resetRecoveryId = resetRecovery.getId();
            assertNotSame(recoveryTarget, resetRecovery);
            assertNotSame(recoveryTarget.cancellableThreads(), resetRecovery.cancellableThreads());
            assertSame(indexShard, resetRecovery.indexShard());
            assertSame(store, resetRecovery.store());
            assertEquals(referencesToStore, resetRecovery.store().refCount());
            assertEquals(currentAsTarget, shard.recoveryStats().currentAsTarget());
            assertEquals(recoveryTarget.refCount(), 0);
            expectThrows(OpenSearchException.class, () -> recoveryTarget.store());
            expectThrows(OpenSearchException.class, () -> recoveryTarget.indexShard());
            String resetTempFileName = resetRecovery.getTempNameForFile("foobar");
            assertNotEquals(tempFileName, resetTempFileName);
            assertEquals(currentAsTarget, shard.recoveryStats().currentAsTarget());
            try (ReplicationCollection.ReplicationRef<RecoveryTarget> newRecoveryRef = collection.get(resetRecoveryId)) {
                shards.recoverReplica(shard, (s, n) -> {
                    assertSame(s, newRecoveryRef.get().indexShard());
                    return newRecoveryRef.get();
                }, false);
            }
            shards.assertAllEqual(numDocs);
            assertNull("recovery is done", collection.get(recoveryId));
        }
    }

    long startRecovery(ReplicationCollection<RecoveryTarget> collection, DiscoveryNode sourceNode, IndexShard shard) {
        return startRecovery(collection, sourceNode, shard, listener, TimeValue.timeValueMinutes(60));
    }

    long startRecovery(
        ReplicationCollection<RecoveryTarget> collection,
        DiscoveryNode sourceNode,
        IndexShard indexShard,
        ReplicationListener listener,
        TimeValue timeValue
    ) {
        final DiscoveryNode rNode = getDiscoveryNode(indexShard.routingEntry().currentNodeId());
        indexShard.markAsRecovering("remote", new RecoveryState(indexShard.routingEntry(), sourceNode, rNode));
        indexShard.prepareForIndexRecovery();
        return collection.start(new RecoveryTarget(indexShard, sourceNode, listener, threadPool), timeValue);
    }
}
