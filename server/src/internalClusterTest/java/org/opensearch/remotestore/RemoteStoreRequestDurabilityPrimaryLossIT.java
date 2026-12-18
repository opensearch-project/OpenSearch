/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.remotestore;

import org.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreRequest;
import org.opensearch.action.admin.cluster.remotestore.restore.RestoreRemoteStoreResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.InternalEngine;
import org.opensearch.index.mapper.SourceToParse;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexShardTestCase;
import org.opensearch.index.translog.InternalTranslogManager;
import org.opensearch.indices.IndicesService;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.snapshots.mockstore.MockRepository;
import org.opensearch.test.OpenSearchIntegTestCase;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.opensearch.common.lucene.uid.Versions.MATCH_ANY;
import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Verifies that a REQUEST-durability write waits behind a background remote translog upload and, once acknowledged, survives
 * immediate loss of the primary node.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
public class RemoteStoreRequestDurabilityPrimaryLossIT extends AbstractRemoteStoreMockRepositoryIntegTestCase {

    public void testAcknowledgedWriteSurvivesPrimaryLossWhileBackgroundUploadIsInFlight() throws Exception {
        final Path repositoryLocation = randomRepoPath().toAbsolutePath();
        setup(repositoryLocation, 0d, "metadata", Long.MAX_VALUE, 1);

        final String sourceNode = primaryNodeName(INDEX_NAME);
        final String targetNode = internalCluster().getDataNodeNames()
            .stream()
            .filter(node -> node.equals(sourceNode) == false)
            .findFirst()
            .orElseThrow();
        final IndexShard source = internalCluster().getInstance(IndicesService.class, sourceNode)
            .indexService(resolveIndex(INDEX_NAME))
            .getShard(0);
        final InternalEngine sourceEngine = (InternalEngine) IndexShardTestCase.getEngine(source);

        // Install the mapping and a remote segment restore point before creating the background translog upload.
        assertEquals(RestStatus.CREATED, client().prepareIndex(INDEX_NAME).setId("initial").setSource("field", "initial").get().status());
        refresh(INDEX_NAME);

        // Append one operation without invoking the request sync. A real roll on the flush path will own the sync permit while
        // uploading this generation, which creates the contention seen by the customer write below.
        Engine.IndexResult seed = source.applyIndexOperationOnPrimary(
            MATCH_ANY,
            VersionType.INTERNAL,
            new SourceToParse(INDEX_NAME, "seed", new BytesArray("{\"field\":\"seed\"}"), MediaTypeRegistry.JSON, null),
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            0,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP,
            false
        );
        assertEquals(Engine.Result.Type.SUCCESS, seed.getResultType());

        final MockRepository translogRepository = (MockRepository) internalCluster().getInstance(RepositoriesService.class, sourceNode)
            .repository(TRANSLOG_REPOSITORY_NAME);
        final AtomicReference<Exception> rollFailure = new AtomicReference<>();
        final Thread backgroundRoll = new Thread(() -> {
            try {
                ((InternalTranslogManager) sourceEngine.translogManager()).rollTranslogGeneration();
            } catch (Exception e) {
                rollFailure.set(e);
            }
        }, "test-background-translog-roll");

        boolean repositoryBlocked = false;
        try {
            translogRepository.setBlockOnAnyFiles(true);
            repositoryBlocked = true;
            backgroundRoll.start();
            waitForBlock(sourceNode, TRANSLOG_REPOSITORY_NAME, TimeValue.timeValueSeconds(30));

            ActionFuture<IndexResponse> customerWrite = client().prepareIndex(INDEX_NAME)
                .setId("customer")
                .setSource("field", "customer")
                .execute();
            final long customerSeqNo = seed.getSeqNo() + 1;

            // Prove that the operation reached the post-write durability barrier before checking that its response is blocked.
            assertBusy(() -> assertEquals(customerSeqNo, source.getProcessedLocalCheckpoint()));
            // The old behavior returned 201 here while the operation was local-only. The write must now wait for the permit.
            expectThrows(TimeoutException.class, () -> customerWrite.get(500, TimeUnit.MILLISECONDS));

            unblockNode(TRANSLOG_REPOSITORY_NAME, sourceNode);
            repositoryBlocked = false;
            backgroundRoll.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("background translog roll did not finish", backgroundRoll.isAlive());
            assertNull("background translog roll failed", rollFailure.get());
            IndexResponse response = customerWrite.actionGet(TimeValue.timeValueSeconds(30));
            assertEquals(RestStatus.CREATED, response.status());
            assertEquals(customerSeqNo, response.getSeqNo());
            assertEquals(customerSeqNo, source.getLocalCheckpoint());
        } finally {
            if (repositoryBlocked) {
                unblockNode(TRANSLOG_REPOSITORY_NAME, sourceNode);
            }
            backgroundRoll.join(TimeUnit.SECONDS.toMillis(30));
        }

        // A successful response must remain valid even if the source disappears immediately afterwards.
        stopNode(sourceNode);
        ensureRed(INDEX_NAME);
        assertAcked(client().admin().indices().prepareClose(INDEX_NAME));
        PlainActionFuture<RestoreRemoteStoreResponse> restore = PlainActionFuture.newFuture();
        client().admin().cluster().restoreRemoteStore(new RestoreRemoteStoreRequest().indices(INDEX_NAME).restoreAllShards(true), restore);
        restore.actionGet(TimeValue.timeValueSeconds(60));
        ensureGreen(TimeValue.timeValueSeconds(60), INDEX_NAME);
        assertEquals(targetNode, primaryNodeName(INDEX_NAME));
        assertTrue(client().prepareGet(INDEX_NAME, "initial").get().isExists());
        assertTrue(client().prepareGet(INDEX_NAME, "seed").get().isExists());
        assertTrue("acknowledged write was missing after primary loss", client().prepareGet(INDEX_NAME, "customer").get().isExists());
    }
}
