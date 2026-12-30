/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.exec;

import org.opensearch.OpenSearchStatusException;
import org.opensearch.common.Nullable;
import org.opensearch.common.document.DocumentField;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.get.DocumentLookupResult;
import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.plugins.DocumentLookupProvider;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared get-by-id helper for the {@code DataFormatAware*} engines. Centralizes the pluggable lookup
 * (via the installed {@link DocumentLookupProvider}) and the read-time version-conflict checks so
 * the engines don't duplicate them. Immutable and thread-safe; one per shard.
 *
 * @opensearch.internal
 */
public final class DocumentLookupSupport {

    private final ShardId shardId;
    @Nullable
    private final DocumentLookupProvider provider;
    private final DocumentMetadataResolver resolver;

    public DocumentLookupSupport(ShardId shardId, @Nullable DocumentLookupProvider provider, DocumentMetadataResolver resolver) {
        this.shardId = shardId;
        this.provider = provider;
        this.resolver = resolver;
    }

    /** Whether a {@link DocumentLookupProvider} is installed (i.e. get-by-id is supported). */
    public boolean isSupported() {
        return provider != null;
    }

    /**
     * Resolves {@code get} against {@code reader} through the installed provider, subject to the read-access policy
     * carried by {@code get}. The provider applies the document-level policy, see {@link DocumentLookupProvider#getById};
     * the other policies are applied to its result, see {@link #applyReadAccessPolicy}.
     *
     * <p>Returns {@link DocumentLookupResult#notFound} when the reader snapshot has no segments.
     *
     * @throws UnsupportedOperationException if no {@link DocumentLookupProvider} is installed
     * @throws OpenSearchStatusException if {@code get} is subject to field value transformations
     */
    public DocumentLookupResult lookupFromReader(PolicyAwareGet get, IndexReaderProvider.Reader reader) throws IOException {
        if (provider == null) {
            throw new UnsupportedOperationException("getById not supported: no DocumentLookupProvider installed");
        }
        if (reader.catalogSnapshot().getSegments().isEmpty()) {
            return applyReadAccessPolicy(get, DocumentLookupResult.notFound(get.id()));
        }
        return applyReadAccessPolicy(get, provider.getById(get, reader, shardId.getIndex(), resolver));
    }

    /**
     * Applies the field-level read-access policies of {@code get} to {@code result}:
     * <ul>
     *   <li>Field value transformations are not supported yet. Gets subject to them are rejected, so that transformed
     *       values are never returned untransformed.</li>
     *   <li>The fields hidden by the field-level policy are removed from the source and the document fields of the
     *       result, as the field-level security of a Lucene reader does for the source and the stored fields. Metadata
     *       fields are not subject to field-level restrictions.</li>
     * </ul>
     *
     * <p>The document-level policy is not applied here. {@code result} must already be restricted by it, as the results
     * of the {@link DocumentLookupProvider} are; results read without restrictions, for example from the translog, must
     * only be passed for gets without document-level restrictions.
     *
     * @throws OpenSearchStatusException if {@code get} is subject to field value transformations
     */
    public DocumentLookupResult applyReadAccessPolicy(PolicyAwareGet get, DocumentLookupResult result) throws IOException {
        // DLS does not need to be checked here, because both callers take care of it:
        // - lookupFromReader() passes the result of the DocumentLookupProvider, which already applies DLS.
        // - DataFormatAwareEngine reads from the translog only for gets without DLS.
        IndexReadAccessPolicy.Combined readAccessPolicy = get.readAccessPolicy();
        if (readAccessPolicy.fieldValueTransformations().hasRestrictions()) {
            throw new OpenSearchStatusException(
                "Field value transformations are not supported for get-by-id on index [" + shardId.getIndexName() + "]",
                RestStatus.FORBIDDEN
            );
        }
        IndexReadAccessPolicy.FieldLevel.Rule fieldLevelRule = readAccessPolicy.fieldLevel().ruleForIndex(shardId.getIndexName());
        if (result.exists() == false || fieldLevelRule.hasRestrictions() == false) {
            return result;
        }
        Map<String, DocumentField> documentFields = new LinkedHashMap<>();
        for (Map.Entry<String, DocumentField> entry : result.documentFields().entrySet()) {
            if (fieldLevelRule.isFieldAllowed(entry.getKey())) {
                documentFields.put(entry.getKey(), entry.getValue());
            }
        }
        return new DocumentLookupResult(
            result.id(),
            result.version(),
            true,
            result.source() == null ? null : FieldLevelSourceFilter.filter(result.source(), fieldLevelRule),
            result.seqNo(),
            result.primaryTerm(),
            documentFields,
            result.metadataFields()
        );
    }

    /**
     * Applies read-time version-conflict checks against a resolved {@code result}, mirroring the
     * get semantics in {@code InternalEngine}. A no-op when the document does not exist.
     *
     * @throws VersionConflictEngineException if the requested version or {@code if_seq_no} /
     *         {@code if_primary_term} preconditions conflict with the resolved document
     */
    public void applyReadVersionConflicts(Engine.Get get, DocumentLookupResult result) {
        if (result.exists() == false) {
            return;
        }
        if (get.versionType().isVersionConflictForReads(result.version(), get.version())) {
            throw new VersionConflictEngineException(
                shardId,
                get.id(),
                get.versionType().explainConflictForReads(result.version(), get.version())
            );
        }
        if (get.getIfSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO
            && (get.getIfSeqNo() != result.seqNo() || get.getIfPrimaryTerm() != result.primaryTerm())) {
            throw new VersionConflictEngineException(
                shardId,
                get.id(),
                get.getIfSeqNo(),
                get.getIfPrimaryTerm(),
                result.seqNo(),
                result.primaryTerm()
            );
        }
    }

    /**
     * Convenience: {@link #lookupFromReader} followed by {@link #applyReadVersionConflicts}.
     * Used by the read-only and NRT replica engines, which read directly from the segment
     * snapshot without a live version map.
     */
    public DocumentLookupResult getById(PolicyAwareGet get, IndexReaderProvider.Reader reader) throws IOException {
        DocumentLookupResult result = lookupFromReader(get, reader);
        applyReadVersionConflicts(get, result);
        return result;
    }
}
