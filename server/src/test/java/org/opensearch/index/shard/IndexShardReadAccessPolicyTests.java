/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.shard;

import org.apache.lucene.index.Term;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.mapper.IdFieldMapper;
import org.opensearch.index.mapper.Uid;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.search.fetch.subphase.FetchSourceContext;

import static org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Checks which reads of a shard are subject to the read-access policy of its {@link ReadAccessPolicyProvider}.
 */
public class IndexShardReadAccessPolicyTests extends IndexShardTestCase {

    private ReadAccessPolicyProvider provider;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        provider = mock(ReadAccessPolicyProvider.class);
        when(provider.getReadAccessPolicy(anyString())).thenReturn(IndexReadAccessPolicy.Combined.unrestricted());
    }

    @Override
    protected ReadAccessPolicyProvider readAccessPolicyProvider() {
        return provider;
    }

    public void testGetResolvesPolicyOfShardIndex() throws Exception {
        IndexShard shard = newStartedShard(true);
        try {
            indexDoc(shard, "_doc", "1");
            try (Engine.GetResult result = shard.get(engineGet("1"))) {
                assertTrue(result.exists());
            }
            verify(provider, times(1)).getReadAccessPolicy(shard.shardId().getIndexName());
        } finally {
            closeShards(shard);
        }
    }

    public void testGetForUpdateFailsClosedWithRestrictions() throws Exception {
        IndexReadAccessPolicy.FieldLevel restrictedPolicy = mock(IndexReadAccessPolicy.FieldLevel.class);
        when(restrictedPolicy.hasRestrictions()).thenReturn(true);
        IndexReadAccessPolicy.Combined readAccessPolicy = IndexReadAccessPolicy.Combined.of(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            restrictedPolicy,
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        when(provider.getReadAccessPolicy(anyString())).thenReturn(readAccessPolicy);
        IndexShard shard = newStartedShard(true);
        try {
            indexDoc(shard, "_doc", "1");

            OpenSearchSecurityException exception = expectThrows(
                OpenSearchSecurityException.class,
                () -> shard.getService().getForUpdate("1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM)
            );
            assertEquals(RestStatus.FORBIDDEN, exception.status());
        } finally {
            closeShards(shard);
        }
    }

    public void testGetForUpdateReadsDocumentWithoutRestrictions() throws Exception {
        IndexShard shard = newStartedShard(true);
        try {
            indexDoc(shard, "_doc", "1");

            GetResult forUpdate = shard.getService().getForUpdate("1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);

            assertTrue(forUpdate.isExists());
            verify(provider, atLeastOnce()).getReadAccessPolicy(shard.shardId().getIndexName());
        } finally {
            closeShards(shard);
        }
    }

    public void testGetServiceResolvesPolicyForGet() throws Exception {
        IndexShard shard = newStartedShard(true);
        try {
            indexDoc(shard, "_doc", "1");

            GetResult get = shard.getService()
                .get("1", null, true, Versions.MATCH_ANY, VersionType.INTERNAL, FetchSourceContext.FETCH_SOURCE);

            assertTrue(get.isExists());
            verify(provider, times(1)).getReadAccessPolicy(shard.shardId().getIndexName());
        } finally {
            closeShards(shard);
        }
    }

    private static Engine.Get engineGet(String id) {
        return new Engine.Get(true, true, id, new Term(IdFieldMapper.NAME, Uid.encodeId(id)));
    }
}
