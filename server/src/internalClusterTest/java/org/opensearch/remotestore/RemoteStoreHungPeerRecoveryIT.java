/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.IndexSettings;
import org.opensearch.indices.recovery.DelayRecoveryException;
import org.opensearch.indices.recovery.HungPeerRecoveryIT;
import org.opensearch.indices.recovery.PeerRecoverySourceService;
import org.opensearch.indices.recovery.RecoverySettings;
import org.opensearch.indices.recovery.StartRecoveryRequest;
import org.opensearch.test.BackgroundIndexer;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.transport.TransportService;
import org.junit.Before;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Runs {@link HungPeerRecoveryIT} on a remote store cluster, and adds a case that only a remote store recovery has: a peer
 * recovery whose source keeps answering {@code START_RECOVERY} with {@link DelayRecoveryException} must be failed by
 * {@code indices.recovery.recovery_activity_timeout}, even while the primary keeps indexing.
 * <p>
 * Every retried attempt syncs segments from the remote store before it asks the source again. With ongoing indexing the primary
 * uploads new segments on every refresh, so almost every retry downloads a file, and each download counts as activity. The retries
 * never get closer to finishing the recovery, so they must not keep it alive.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class RemoteStoreHungPeerRecoveryIT extends HungPeerRecoveryIT {

    private static final String REPOSITORY_NAME = "test-remote-store-repo";

    private Path repositoryPath;

    @Before
    public void setup() {
        repositoryPath = randomRepoPath().toAbsolutePath();
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put(remoteStoreClusterSettings(REPOSITORY_NAME, repositoryPath))
            .build();
    }

    public void testHungRecoveryIsFailedWhileIndexing() throws Exception {
        // The activity timeout stays long until the hung recovery has been seen retrying, so that a slow run cannot fail it before
        // then. It is lowered once that has been checked.
        final Settings nodeSettings = Settings.builder()
            .put(RecoverySettings.INDICES_RECOVERY_RETRY_DELAY_STATE_SYNC_SETTING.getKey(), "100ms")
            .put(RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING.getKey(), "1h")
            .build();
        internalCluster().startClusterManagerOnlyNode(nodeSettings);
        final String sourceNode = internalCluster().startDataOnlyNode(nodeSettings);

        // Frequent refreshes, so that the primary uploads new segments to the remote store between two retries. A single failed
        // allocation leaves the replica unassigned.
        createIndex(
            HUNG_INDEX,
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), "100ms")
                .put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), 1)
                .build()
        );
        ensureGreen(HUNG_INDEX);

        // The only place the replica can go.
        internalCluster().startDataOnlyNode(nodeSettings);
        ensureStableCluster(3);

        final AtomicInteger startAttempts = new AtomicInteger();
        final MockTransportService sourceTransport = (MockTransportService) internalCluster().getInstance(
            TransportService.class,
            sourceNode
        );
        sourceTransport.addRequestHandlingBehavior(PeerRecoverySourceService.Actions.START_RECOVERY, (handler, request, channel, task) -> {
            if (((StartRecoveryRequest) request).shardId().getIndexName().equals(HUNG_INDEX)) {
                startAttempts.incrementAndGet();
                throw new DelayRecoveryException("simulated: source never sees the target allocation id");
            }
            handler.messageReceived(request, channel, task);
        });

        try (BackgroundIndexer indexer = new BackgroundIndexer(HUNG_INDEX, "_doc", client(), -1, 1)) {
            assertBusy(() -> assertThat(indexer.totalIndexedDocs(), greaterThan(0L)), 30, TimeUnit.SECONDS);

            addReplica(HUNG_INDEX);
            assertBusy(() -> {
                assertThat(replica(clusterState(), HUNG_INDEX).state(), equalTo(ShardRoutingState.INITIALIZING));
                assertThat(startAttempts.get(), greaterThanOrEqualTo(1));
            }, 30, TimeUnit.SECONDS);

            // The recovery has never got past START_RECOVERY. Each retry picks up the new activity timeout, so lowering the timeout
            // must now fail it, however many segments the retries download in the meantime.
            assertAcked(
                client().admin()
                    .cluster()
                    .prepareUpdateSettings()
                    .setPersistentSettings(
                        Settings.builder().put(RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING.getKey(), "3s")
                    )
            );
            final long docsWhenLowered = indexer.totalIndexedDocs();
            assertBusy(() -> {
                final ShardRouting replica = replica(clusterState(), HUNG_INDEX);
                assertTrue(
                    "replica still "
                        + replica.state()
                        + " after "
                        + startAttempts.get()
                        + " start attempts and "
                        + (indexer.totalIndexedDocs() - docsWhenLowered)
                        + " docs indexed since the timeout was lowered",
                    replica.unassigned()
                );
                assertThat(replica.unassignedInfo().getReason(), equalTo(UnassignedInfo.Reason.ALLOCATION_FAILED));
                // failed by the activity timeout, and not by another recovery failure
                assertThat(replica.unassignedInfo().getDetails(), containsString("no activity after"));
            }, 60, TimeUnit.SECONDS);
            indexer.stopAndAwaitStopped();
        }
    }
}
