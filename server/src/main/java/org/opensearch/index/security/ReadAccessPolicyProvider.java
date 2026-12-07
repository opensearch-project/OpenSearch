/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.common.annotation.ExperimentalApi;

import java.util.List;

/**
 * Supplies effective read-access policies for the current request.
 *
 * <p>The document-level restriction of an index may refer to a field that the field-level policy of the same index
 * hides, or whose values the field value transformation policy of the same index transforms. Engines may choose not
 * to support these cases:
 * <ul>
 *   <li>It is up to the engine how such a read behaves, for example whether it fails or returns no documents.</li>
 *   <li>The result must not depend on the values of the hidden field or on the untransformed values of the
 *       transformed field.</li>
 * </ul>
 *
 * <p>Roles of this interface:
 * <ul>
 *   <li>Plugins implement it and return it from {@link org.opensearch.plugins.AccessPolicyProviderPlugin}.</li>
 *   <li>The node exposes the installed provider as {@link ReadAccessPolicyService}, which also implements this interface. Consumers
 *       obtain that service and may depend on this interface, for example to accept {@link #unrestricted()} instead.</li>
 * </ul>
 */
@ExperimentalApi
public interface ReadAccessPolicyProvider {

    /** Returns a stateless provider whose policies have no restrictions. */
    static ReadAccessPolicyProvider unrestricted() {
        return UnrestrictedReadAccessPolicyProvider.INSTANCE;
    }

    /**
     * Returns the effective document-level policy for {@code concreteIndices} and the current read request.
     *
     * <p>Callers:
     * <ul>
     *   <li>For a user read, call this method after authorization, with the user's authorization context installed on
     *       the calling thread. An internal read must carry its system request context.</li>
     *   <li>Do not cache the returned policy for another request or user.</li>
     * </ul>
     *
     * <p>Implementations:
     * <ul>
     *   <li>The returned policy retains the request-specific authorization information it needs, so its methods can be
     *       used on another thread during the same request without the original thread context.</li>
     *   <li>May return the stateless {@link IndexReadAccessPolicy.DocumentLevel#unrestricted()} policy when appropriate.</li>
     * </ul>
     */
    IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices);

    /**
     * Returns the effective document-level policy for a single concrete index and the current read request.
     *
     * <p>Equivalent to {@link #getDocumentLevelReadAccessPolicy(List)} with just {@code concreteIndex}.
     */
    IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(String concreteIndex);

    /**
     * Returns whether the current read request may be subject to document-level restrictions on any index.
     *
     * <ul>
     *   <li>If this method returns {@code false}, {@link #getDocumentLevelReadAccessPolicy(List)} must
     *       return a policy without restrictions for all concrete indices of the current read request.</li>
     *   <li>Callers can use this to skip resolving the concrete indices of a read when they only need them for the
     *       document-level policy.</li>
     *   <li>Implementations may return {@code true} conservatively.</li>
     * </ul>
     *
     * <p>The caller requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.
     */
    boolean hasAnyDocumentLevelAccessPolicyRestrictions();

    /**
     * Records that the engine applies the document-level restriction of {@code policy} for {@code concreteIndex} to all
     * reads of the index in the current read request.
     *
     * <ul>
     *   <li>Engines call this only if every component that reads the index in the current read request applies the
     *       restriction. If only some of them do, for example only one of several backends, they must not call it.</li>
     *   <li>Implementations make the record visible to all parts of the current read request that run afterwards,
     *       also on other nodes. They may use it to avoid applying the restriction a second time, for example in an
     *       index reader wrapper.</li>
     *   <li>The caller requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.</li>
     * </ul>
     */
    void setDocumentLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.DocumentLevel policy);

    /**
     * Returns whether {@link #setDocumentLevelPolicyApplied} was called for {@code concreteIndex} in the current read
     * request.
     */
    boolean isDocumentLevelPolicyApplied(String concreteIndex);

    /**
     * Returns the effective field-level policy for {@code concreteIndices} and the current read request.
     *
     * <p>The caller and implementation requirements of {@link #getDocumentLevelReadAccessPolicy(List)}
     * apply. Implementations may return the stateless {@link IndexReadAccessPolicy.FieldLevel#unrestricted()} policy when
     * none of {@code concreteIndices} is restricted.
     */
    IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices);

    /**
     * Returns the effective field-level policy for a single concrete index and the current read request.
     *
     * <p>Equivalent to {@link #getFieldLevelReadAccessPolicy(List)} with just {@code concreteIndex}.
     */
    IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(String concreteIndex);

    /**
     * Returns whether the current read request may be subject to field-level restrictions on any index.
     *
     * <ul>
     *   <li>If this method returns {@code false}, {@link #getFieldLevelReadAccessPolicy(List)} must
     *       return a policy without restrictions for all concrete indices of the current read request.</li>
     *   <li>Callers can use this to skip resolving the concrete indices of a read when they only need them for the
     *       field-level policy.</li>
     *   <li>Implementations may return {@code true} conservatively.</li>
     * </ul>
     *
     * <p>The caller requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.
     */
    boolean hasAnyFieldLevelAccessPolicyRestrictions();

    /**
     * Records that the engine applies the field-level restriction of {@code policy} for {@code concreteIndex} to all
     * reads of the index in the current read request. The requirements of {@link #setDocumentLevelPolicyApplied} apply.
     */
    void setFieldLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.FieldLevel policy);

    /**
     * Returns whether {@link #setFieldLevelPolicyApplied} was called for {@code concreteIndex} in the current read
     * request.
     */
    boolean isFieldLevelPolicyApplied(String concreteIndex);

    /**
     * Returns the effective field-value transformation policy, which defines field masking, for {@code concreteIndices}
     * and the current read request.
     *
     * <p>The caller and implementation requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.
     * Implementations may return the stateless {@link IndexReadAccessPolicy.FieldValueTransformations#unrestricted()}
     * policy when none of {@code concreteIndices} has transformations.
     */
    IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices);

    /**
     * Returns the effective field-value transformation policy for a single concrete index and the current read request.
     *
     * <p>Equivalent to {@link #getFieldValueTransformationPolicy(List)} with just {@code concreteIndex}.
     */
    IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(String concreteIndex);

    /**
     * Returns whether the current read request may be subject to field-value transformations on any index.
     *
     * <ul>
     *   <li>If this method returns {@code false}, {@link #getFieldValueTransformationPolicy(List)} must
     *       return a policy without transformations for all concrete indices of the current read request.</li>
     *   <li>Callers can use this to skip resolving the transformations of fields they read.</li>
     *   <li>Implementations may return {@code true} conservatively.</li>
     * </ul>
     *
     * <p>The caller requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.
     */
    boolean hasAnyFieldValueTransformationPolicyRestrictions();

    /**
     * Records that the engine applies the field-value transformations of {@code policy} for {@code concreteIndex} to
     * all reads of the index in the current read request. The requirements of {@link #setDocumentLevelPolicyApplied}
     * apply.
     */
    void setFieldValueTransformationPolicyApplied(String concreteIndex, IndexReadAccessPolicy.FieldValueTransformations policy);

    /**
     * Returns whether {@link #setFieldValueTransformationPolicyApplied} was called for {@code concreteIndex} in the
     * current read request.
     */
    boolean isFieldValueTransformationPolicyApplied(String concreteIndex);

    /**
     * Returns the effective policies of all types for a read of a single concrete index, such as a get by id, and the
     * current read request.
     *
     * <p>The caller requirements of {@link #getDocumentLevelReadAccessPolicy(List)} apply.
     */
    IndexReadAccessPolicy.Combined getReadAccessPolicy(String concreteIndex);
}

final class UnrestrictedReadAccessPolicyProvider implements ReadAccessPolicyProvider {
    static final ReadAccessPolicyProvider INSTANCE = new UnrestrictedReadAccessPolicyProvider();

    private UnrestrictedReadAccessPolicyProvider() {}

    @Override
    public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
        return IndexReadAccessPolicy.DocumentLevel.unrestricted();
    }

    @Override
    public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(String concreteIndex) {
        return IndexReadAccessPolicy.DocumentLevel.unrestricted();
    }

    @Override
    public void setDocumentLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.DocumentLevel policy) {}

    @Override
    public boolean isDocumentLevelPolicyApplied(String concreteIndex) {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
        return IndexReadAccessPolicy.FieldLevel.unrestricted();
    }

    @Override
    public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(String concreteIndex) {
        return IndexReadAccessPolicy.FieldLevel.unrestricted();
    }

    @Override
    public void setFieldLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.FieldLevel policy) {}

    @Override
    public boolean isFieldLevelPolicyApplied(String concreteIndex) {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
        return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
    }

    @Override
    public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(String concreteIndex) {
        return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
    }

    @Override
    public void setFieldValueTransformationPolicyApplied(String concreteIndex, IndexReadAccessPolicy.FieldValueTransformations policy) {}

    @Override
    public boolean isFieldValueTransformationPolicyApplied(String concreteIndex) {
        return false;
    }

    @Override
    public IndexReadAccessPolicy.Combined getReadAccessPolicy(String concreteIndex) {
        return IndexReadAccessPolicy.Combined.unrestricted();
    }
}
