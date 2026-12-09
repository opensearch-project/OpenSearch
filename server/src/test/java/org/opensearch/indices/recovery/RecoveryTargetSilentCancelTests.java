/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.recovery;

import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexShardState;
import org.opensearch.index.shard.IndexShardTestCase;
import org.opensearch.index.shard.IndexShardTestUtils;
import org.opensearch.indices.replication.common.ReplicationCollection;
import org.opensearch.indices.replication.common.ReplicationFailedException;
import org.opensearch.indices.replication.common.ReplicationListener;
import org.opensearch.indices.replication.common.ReplicationState;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Regression tests for the "zombie recovery target" incident where a peer recovery was silently
 * dropped between a cancel and the retry-reset: the replacement target created by
 * {@link ReplicationCollection#reset} was silently cancelled, so neither the
 * {@link ReplicationListener} nor the master was ever notified, no retry was scheduled and no
 * activity monitor was left behind to fail the stuck recovery - the shard stayed INITIALIZING
 * forever with a live RecoveryTarget still counted in the recovery stats.
 */
public class RecoveryTargetSilentCancelTests extends IndexShardTestCase {

    private static final TimeValue ACTIVITY_TIMEOUT = TimeValue.timeValueHours(1);

    private static class CountingListener implements ReplicationListener {
        final AtomicInteger failures = new AtomicInteger();
        final AtomicInteger dones = new AtomicInteger();
        final AtomicInteger sendShardFailureCount = new AtomicInteger();

        @Override
        public void onDone(ReplicationState state) {
            dones.incrementAndGet();
        }

        @Override
        public void onFailure(ReplicationState state, ReplicationFailedException e, boolean sendShardFailure) {
            failures.incrementAndGet();
            if (sendShardFailure) {
                sendShardFailureCount.incrementAndGet();
            }
        }
    }

    /**
     * The recovery target is cancelled (finished) but stays registered in the collection with an
     * in-flight reference holder that never releases it. The subsequent retry (reset) must NOT
     * silently drop the replacement target: it must fail it and notify the listener (so the master
     * learns about the failure and can re-allocate the shard) instead of leaving a zombie recovery
     * that keeps the shard INITIALIZING forever.
     */
    public void testCancelledTargetIsFailedDuringResetAndListenerNotified() throws Exception {
        IndexShard shard = newShard(false);
        DiscoveryNode pNode = IndexShardTestUtils.getFakeDiscoNode(randomAlphaOfLength(5));
        DiscoveryNode rNode = IndexShardTestUtils.getFakeDiscoNode(shard.routingEntry().currentNodeId());
        shard.markAsRecovering("test-silent-cancel", new RecoveryState(shard.routingEntry(), rNode, pNode));

        CountingListener listener = new CountingListener();
        ReplicationCollection<RecoveryTarget> onGoingRecoveries = new ReplicationCollection<>(logger, threadPool);
        RecoveryTarget target = new RecoveryTarget(shard, pNode, listener, threadPool);
        onGoingRecoveries.start(target, ACTIVITY_TIMEOUT);

        // simulate an in-flight handler (RecoveryResponseHandler / doRecovery) that holds a
        // reference and dies in the network race without ever releasing it
        ReplicationCollection.ReplicationRef<RecoveryTarget> leakedRef = onGoingRecoveries.get(target.getId());
        assertThat(leakedRef, notNullValue());

        // the target is cancelled without being removed from the collection (in production this is
        // the cancel/reset race on node events, see the incident analysis)
        target.cancel("cancelled by node event while still registered");

        // incident state right after the cancel: shard still INITIALIZING, target still counted
        assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));
        assertThat(shard.recoveryState().getStage(), equalTo(RecoveryState.Stage.INIT));
        assertThat(shard.recoveryStats().currentAsTarget(), equalTo(1));

        // the retried recovery takes the "cancelled during reset" branch of ReplicationCollection.reset
        RecoveryTarget newTarget = onGoingRecoveries.reset(target.getId(), ACTIVITY_TIMEOUT);

        // retryRecovery gets null back: no RecoveryRunner is scheduled for the recovery itself
        assertThat(newTarget, nullValue());
        // the replacement target is not left behind either
        assertThat(onGoingRecoveries.size(), equalTo(0));
        // the listener is notified of the failure so the master can fail and re-allocate the shard
        assertThat(listener.failures.get(), equalTo(1));
        assertThat(listener.sendShardFailureCount.get(), equalTo(1));
        assertThat(listener.dones.get(), equalTo(0));

        // only the leaked in-flight reference keeps the old cancelled target counted; once it goes
        // away the stats drop back to zero (in the observed incident this holder never released)
        assertThat(shard.recoveryStats().currentAsTarget(), equalTo(1));
        leakedRef.close();
        assertThat(shard.recoveryStats().currentAsTarget(), equalTo(0));

        closeShards(shard);
    }

    /**
     * Contrast: when the old target has not been cancelled, reset returns the fresh replacement
     * target and the retry continues normally.
     */
    public void testResetWithLiveTargetReturnsReplacement() throws Exception {
        IndexShard shard = newShard(false);
        DiscoveryNode pNode = IndexShardTestUtils.getFakeDiscoNode(randomAlphaOfLength(5));
        DiscoveryNode rNode = IndexShardTestUtils.getFakeDiscoNode(shard.routingEntry().currentNodeId());
        shard.markAsRecovering("test-reset", new RecoveryState(shard.routingEntry(), rNode, pNode));

        CountingListener listener = new CountingListener();
        ReplicationCollection<RecoveryTarget> onGoingRecoveries = new ReplicationCollection<>(logger, threadPool);
        RecoveryTarget target = new RecoveryTarget(shard, pNode, listener, threadPool);
        onGoingRecoveries.start(target, ACTIVITY_TIMEOUT);

        RecoveryTarget newTarget = onGoingRecoveries.reset(target.getId(), ACTIVITY_TIMEOUT);

        assertThat(newTarget, notNullValue());
        assertThat(newTarget.getId(), not(equalTo(target.getId())));
        assertThat(onGoingRecoveries.size(), equalTo(1));
        assertThat(listener.failures.get(), equalTo(0));
        assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));
        assertThat(shard.recoveryState().getStage(), equalTo(RecoveryState.Stage.INIT));
        assertThat(shard.recoveryStats().currentAsTarget(), equalTo(1));

        // clean up the replacement target so the store reference is released before closing the shard
        assertTrue(onGoingRecoveries.cancel(newTarget.getId(), "test cleanup"));
        assertThat(shard.recoveryStats().currentAsTarget(), equalTo(0));

        closeShards(shard);
    }
}
