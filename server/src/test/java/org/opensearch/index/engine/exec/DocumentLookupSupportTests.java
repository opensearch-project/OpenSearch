/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.exec;

import org.apache.lucene.index.Term;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.common.document.DocumentField;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.index.get.DocumentLookupResult;
import org.opensearch.index.mapper.IdFieldMapper;
import org.opensearch.index.mapper.Uid;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.plugins.DocumentLookupProvider;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DocumentLookupSupportTests extends OpenSearchTestCase {

    private static final ShardId SHARD_ID = new ShardId(new Index("index", "uuid"), 0);

    private DocumentLookupProvider provider;
    private DocumentLookupSupport support;
    private IndexReaderProvider.Reader reader;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        provider = mock(DocumentLookupProvider.class);
        support = new DocumentLookupSupport(SHARD_ID, provider, DocumentMetadataResolver.NOOP);
        CatalogSnapshot snapshot = mock(CatalogSnapshot.class);
        when(snapshot.getSegments()).thenReturn(List.of(new Segment(1L, Map.of())));
        reader = mock(IndexReaderProvider.Reader.class);
        when(reader.catalogSnapshot()).thenReturn(snapshot);
    }

    public void testUnrestrictedLookupReturnsResultOfProvider() throws Exception {
        DocumentLookupResult result = found("{\"visible\":\"v\",\"secret\":\"s\"}", Map.of());
        when(provider.getById(any(), any(), any(), any())).thenReturn(result);

        assertSame(result, support.lookupFromReader(get(IndexReadAccessPolicy.FieldLevel.unrestricted()), reader));
    }

    public void testRemovesFieldsHiddenByFieldLevelPolicyFromSource() throws Exception {
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            found("{\"visible\":\"v\",\"secret\":\"s\",\"details.secret\":\"ds\",\"details.visible\":\"dv\",\"empty\":null}", Map.of())
        );

        DocumentLookupResult result = support.lookupFromReader(get(hiding("secret", "details.secret")), reader);

        assertTrue(result.exists());
        assertEquals("{\"visible\":\"v\",\"details.visible\":\"dv\",\"empty\":null}", result.source().utf8ToString());
    }

    public void testRemovesDocumentFieldsHiddenByFieldLevelPolicy() throws Exception {
        DocumentField visible = new DocumentField("visible", List.of("v"));
        DocumentField secret = new DocumentField("secret", List.of("s"));
        when(provider.getById(any(), any(), any(), any())).thenReturn(found("{}", Map.of("visible", visible, "secret", secret)));

        DocumentLookupResult result = support.lookupFromReader(get(hiding("secret")), reader);

        assertEquals(Map.of("visible", visible), result.documentFields());
    }

    public void testKeepsVersionMetadataOfFilteredResult() throws Exception {
        when(provider.getById(any(), any(), any(), any())).thenReturn(
            new DocumentLookupResult("1", 5L, true, new BytesArray("{\"secret\":\"s\"}"), 42L, 2L, Map.of(), Map.of())
        );

        DocumentLookupResult result = support.lookupFromReader(get(hiding("secret")), reader);

        assertEquals("1", result.id());
        assertEquals(5L, result.version());
        assertEquals(42L, result.seqNo());
        assertEquals(2L, result.primaryTerm());
        assertEquals("{}", result.source().utf8ToString());
    }

    public void testNotFoundResultIsNotFiltered() throws Exception {
        DocumentLookupResult notFound = DocumentLookupResult.notFound("1");
        when(provider.getById(any(), any(), any(), any())).thenReturn(notFound);

        assertSame(notFound, support.lookupFromReader(get(hiding("secret")), reader));
    }

    public void testRejectsDocumentLevelRestrictions() throws Exception {
        when(provider.getById(any(), any(), any(), any())).thenReturn(found("{\"secret\":\"s\"}", Map.of()));
        IndexReadAccessPolicy.DocumentLevel documentLevelPolicy = mock(IndexReadAccessPolicy.DocumentLevel.class);
        when(documentLevelPolicy.hasRestrictions()).thenReturn(true);
        PolicyAwareGet get = get(
            IndexReadAccessPolicy.Combined.of(
                documentLevelPolicy,
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );

        OpenSearchStatusException exception = expectThrows(OpenSearchStatusException.class, () -> support.lookupFromReader(get, reader));

        assertEquals(RestStatus.FORBIDDEN, exception.status());
        assertTrue(exception.getMessage(), exception.getMessage().contains("Document-level restrictions are not supported"));
    }

    public void testRejectsFieldValueTransformations() throws Exception {
        when(provider.getById(any(), any(), any(), any())).thenReturn(found("{\"secret\":\"s\"}", Map.of()));
        IndexReadAccessPolicy.FieldValueTransformations transformations = mock(IndexReadAccessPolicy.FieldValueTransformations.class);
        when(transformations.hasRestrictions()).thenReturn(true);
        PolicyAwareGet get = get(
            IndexReadAccessPolicy.Combined.of(
                IndexReadAccessPolicy.DocumentLevel.unrestricted(),
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                transformations
            )
        );

        OpenSearchStatusException exception = expectThrows(OpenSearchStatusException.class, () -> support.lookupFromReader(get, reader));

        assertEquals(RestStatus.FORBIDDEN, exception.status());
        assertTrue(exception.getMessage(), exception.getMessage().contains("Field value transformations are not supported"));
    }

    private static DocumentLookupResult found(String source, Map<String, DocumentField> documentFields) {
        return new DocumentLookupResult("1", 1L, true, new BytesArray(source), 0L, 1L, documentFields, Map.of());
    }

    private static PolicyAwareGet get(IndexReadAccessPolicy.FieldLevel fieldLevelPolicy) {
        return get(
            IndexReadAccessPolicy.Combined.of(
                IndexReadAccessPolicy.DocumentLevel.unrestricted(),
                fieldLevelPolicy,
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );
    }

    private static PolicyAwareGet get(IndexReadAccessPolicy.Combined readAccessPolicy) {
        return new PolicyAwareGet(true, true, "1", new Term(IdFieldMapper.NAME, Uid.encodeId("1")), readAccessPolicy);
    }

    /** A field-level policy hiding the given fields of the shard's index and everything below them. */
    private static IndexReadAccessPolicy.FieldLevel hiding(String... hiddenFields) {
        List<String> hidden = List.of(hiddenFields);
        IndexReadAccessPolicy.FieldLevel policy = mock(IndexReadAccessPolicy.FieldLevel.class);
        when(policy.hasRestrictions()).thenReturn(true);
        when(policy.ruleForIndex(SHARD_ID.getIndexName())).thenReturn(
            IndexReadAccessPolicy.FieldLevel.Rule.of(field -> hidden.stream().noneMatch(h -> field.equals(h) || field.startsWith(h + ".")))
        );
        return policy;
    }
}
