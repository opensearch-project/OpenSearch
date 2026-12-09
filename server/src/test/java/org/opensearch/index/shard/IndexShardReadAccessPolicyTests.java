/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.shard;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.VersionType;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.mapper.IdFieldMapper;
import org.opensearch.index.mapper.Uid;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.test.FieldMaskingReader;

import java.io.IOException;

import static org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Checks which reads of a shard are subject to the read-access policy of its {@link ReadAccessPolicyProvider}, and that
 * {@link IndexShard#wrapReader} applies the index reader wrapper of the shard.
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

    public void testWrapReaderAppliesTheReaderWrapperOfTheShard() throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("test")
            .putMapping("{ \"properties\": { \"foo\": { \"type\": \"keyword\" }}}")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            )
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(
            new ShardId(metadata.getIndex(), 0),
            true,
            "n1",
            metadata,
            reader -> new FieldMaskingReader("foo", reader)
        );
        try {
            recoverShardFromStore(shard);
            indexDoc(shard, "_doc", "1", "{\"foo\" : \"bar\"}");
            shard.refresh("test");
            try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
                DirectoryReader reader = OpenSearchDirectoryReader.getOpenSearchDirectoryReader(searcher.getDirectoryReader());
                assertEquals(1, new IndexSearcher(reader).count(new TermQuery(new Term("foo", "bar"))));

                int refCount = reader.getRefCount();
                DirectoryReader wrapped = shard.wrapReader(reader);

                assertTrue(wrapped instanceof FieldMaskingReader);
                assertEquals(0, new IndexSearcher(wrapped).count(new TermQuery(new Term("foo", "bar"))));
                wrapped.close();
                assertEquals("closing the wrapped reader must not close the reader of the shard", refCount, reader.getRefCount());
            }
        } finally {
            closeShards(shard);
        }
    }

    public void testWrapReaderDoesNotAddDerivedSourceReader() throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("test")
            .putMapping("{ \"properties\": { \"foo\": { \"type\": \"keyword\" }}}")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexSettings.INDEX_DERIVED_SOURCE_SETTING.getKey(), true)
            )
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        try {
            recoverShardFromStore(shard);
            // Compact, as the derived source, which the shard compares with the translog when it is closed.
            indexDoc(shard, "_doc", "1", "{\"foo\":\"bar\"}");
            shard.refresh("test");
            try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
                DirectoryReader reader = OpenSearchDirectoryReader.getOpenSearchDirectoryReader(searcher.getDirectoryReader());
                assertNotSame("searchers of the shard read derived source", reader, searcher.getDirectoryReader());
                assertSame(reader, shard.wrapReader(reader));
            }
        } finally {
            closeShards(shard);
        }
    }

    public void testWrapReaderWithoutReaderWrapperReturnsTheReader() throws IOException {
        IndexShard shard = newStartedShard(true);
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            DirectoryReader reader = OpenSearchDirectoryReader.getOpenSearchDirectoryReader(searcher.getDirectoryReader());
            assertSame(reader, shard.wrapReader(reader));
        } finally {
            closeShards(shard);
        }
    }

    private static Engine.Get engineGet(String id) {
        return new Engine.Get(true, true, id, new Term(IdFieldMapper.NAME, Uid.encodeId(id)));
    }
}
