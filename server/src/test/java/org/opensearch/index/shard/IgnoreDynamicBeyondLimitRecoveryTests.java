/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.shard;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.opensearch.Version;
import org.opensearch.action.resync.ResyncReplicationRequest;
import org.opensearch.action.resync.TransportResyncReplicationAction;
import org.opensearch.action.support.replication.TransportReplicationAction;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.ShardRoutingHelper;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.mapper.IgnoredFieldMapper;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.translog.Translog;
import org.opensearch.indices.recovery.RecoveryState;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static java.util.Collections.emptyMap;
import static java.util.Collections.emptySet;

/**
 * A document that had a field left out under {@link MapperService#INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING} is parsed
 * again when its shard restarts, and when a copy of the shard is built. By then the limit may have been raised, and there is
 * room for the field. The document must come back as it was indexed, without the field. It must not ask for a mapping change,
 * which a recovery cannot make.
 */
public class IgnoreDynamicBeyondLimitRecoveryTests extends IndexShardTestCase {

    /** A started primary with room for one field, and two documents. The second has a field that was left out. */
    private IndexShard primaryWithADocumentThatLostAField() throws IOException {
        IndexShard primary = newStartedShard(
            true,
            Settings.builder()
                .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 1)
                .put(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                .build()
        );
        assertEquals(Engine.Result.Type.SUCCESS, indexDoc(primary, "_doc", "1", "{\"a\": 1}").getResultType());
        assertEquals(Engine.Result.Type.SUCCESS, indexDoc(primary, "_doc", "2", "{\"a\": 2, \"b\": 3}").getResultType());
        assertNotNull(primary.mapperService().fieldType("a"));
        assertNull(primary.mapperService().fieldType("b"));
        assertEquals(1, documentsThatLostField(primary, "b"));
        return primary;
    }

    /** The same index after somebody raised the limit: now there is room for the field that was left out. */
    private static IndexMetadata withRaisedLimit(IndexShard shard) {
        final IndexMetadata current = shard.indexSettings().getIndexMetadata();
        return IndexMetadata.builder(current)
            .settings(
                Settings.builder().put(current.getSettings()).put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 10)
            )
            .build();
    }

    private static int documentsThatLostField(IndexShard shard, String field) throws IOException {
        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            return searcher.count(new TermQuery(new Term(IgnoredFieldMapper.NAME, field)));
        }
    }

    public void testTranslogReplayAfterTheLimitWasRaised() throws IOException {
        final IndexShard shard = primaryWithADocumentThatLostAField();

        // restart the shard without a flush, so that both documents are replayed from the translog
        final IndexShard restarted = reinitShard(
            shard,
            ShardRoutingHelper.initWithSameId(shard.routingEntry(), RecoverySource.ExistingStoreRecoverySource.INSTANCE),
            withRaisedLimit(shard),
            shard.indexerFactory,
            shard.engineConfigFactory,
            null
        );
        final DiscoveryNode localNode = new DiscoveryNode("foo", buildNewFakeTransportAddress(), emptyMap(), emptySet(), Version.CURRENT);
        restarted.markAsRecovering("store", new RecoveryState(restarted.routingEntry(), localNode, null));
        assertTrue(recoverFromStore(restarted));
        IndexShardTestCase.updateRoutingEntry(restarted, restarted.routingEntry().moveToStarted());

        assertEquals(2, restarted.recoveryState().getTranslog().recoveredOperations());
        assertDocCount(restarted, 2);
        assertNull(restarted.mapperService().fieldType("b"));
        assertEquals(1, documentsThatLostField(restarted, "b"));
        closeShards(restarted);
    }

    public void testResyncLeavesOutWhatThePrimaryLeftOut() throws Exception {
        // the replica has room for [b], as it has when the limit is raised after the primary has parsed the document
        final IndexShard replica = newStartedShard(
            false,
            Settings.builder()
                .put(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 10)
                .put(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                .build()
        );
        final Translog.Index operation = new Translog.Index(
            "1",
            0,
            replica.getOperationPrimaryTerm(),
            1,
            "{\"b\": 3}".getBytes(StandardCharsets.UTF_8),
            null,
            -1
        );

        // a primary that does not send its mapping version: the replica counts for itself and asks for the field
        final ResyncReplicationRequest withoutVersion = new ResyncReplicationRequest(
            replica.shardId(),
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            -1,
            new Translog.Operation[] { operation }
        );
        expectThrows(
            TransportReplicationAction.RetryOnReplicaException.class,
            () -> TransportResyncReplicationAction.performOnReplica(withoutVersion, replica)
        );

        // a primary that sends it has left the field out, and so does the replica
        final ResyncReplicationRequest withVersion = new ResyncReplicationRequest(
            replica.shardId(),
            SequenceNumbers.UNASSIGNED_SEQ_NO,
            -1,
            new Translog.Operation[] { operation }
        );
        withVersion.setMappingVersionOnPrimary(replica.indexSettings().getIndexMetadata().getMappingVersion());
        assertNotNull(TransportResyncReplicationAction.performOnReplica(withVersion, replica));

        assertDocCount(replica, 1);
        assertNull(replica.mapperService().fieldType("b"));
        assertEquals(1, documentsThatLostField(replica, "b"));
        closeShards(replica);
    }

    public void testPeerRecoveryAfterTheLimitWasRaised() throws IOException {
        final IndexShard primary = primaryWithADocumentThatLostAField();

        final IndexShard replica = newShard(primary.shardId(), false, "n2", withRaisedLimit(primary), null);
        recoverReplica(replica, primary, true);

        assertDocCount(replica, 2);
        assertNull(replica.mapperService().fieldType("b"));
        assertEquals(1, documentsThatLostField(replica, "b"));
        closeShards(primary, replica);
    }
}
