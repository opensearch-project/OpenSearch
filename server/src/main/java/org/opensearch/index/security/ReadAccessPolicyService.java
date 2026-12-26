/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.plugins.AccessPolicyProviderPlugin;

import java.util.List;
import java.util.Objects;

/**
 * Node-level access to the installed {@link ReadAccessPolicyProvider}.
 *
 * <p>Implements {@link ReadAccessPolicyProvider} itself:
 * <ul>
 *   <li>Calls are delegated to the installed provider.</li>
 *   <li>Without an installed provider, all policies are unrestricted.</li>
 *   <li>Policies returned by the provider must not be {@code null}.</li>
 * </ul>
 */
public final class ReadAccessPolicyService implements ReadAccessPolicyProvider {

    private final AccessPolicyProviderPlugin plugin;
    private volatile ReadAccessPolicyProvider provider;
    private volatile boolean initialized;

    public ReadAccessPolicyService(List<AccessPolicyProviderPlugin> plugins) {
        if (plugins.size() > 1) {
            throw new IllegalStateException("Only one AccessPolicyProviderPlugin may be installed, found [" + plugins.size() + "]");
        }
        this.plugin = plugins.isEmpty() ? null : plugins.getFirst();
    }

    /**
     * Resolves the provider after plugins have created their components. The service can be registered
     * before that point so plugins can receive it during their own component creation.
     */
    public synchronized void initialize() {
        if (initialized) {
            throw new IllegalStateException("ReadAccessPolicyService is already initialized");
        }
        provider = plugin == null
            ? null
            : Objects.requireNonNull(plugin.getReadAccessPolicyProvider(), "AccessPolicyProviderPlugin returned null");
        initialized = true;
    }

    /**
     * Returns the effective document-level policy for {@code concreteIndices}, or an unrestricted policy when no
     * provider is installed.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#getDocumentLevelReadAccessPolicy(List)}.
     */
    @Override
    public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        if (provider == null) {
            return IndexReadAccessPolicy.DocumentLevel.unrestricted();
        }
        return Objects.requireNonNull(provider.getDocumentLevelReadAccessPolicy(concreteIndices), "ReadAccessPolicyProvider returned null");
    }

    /**
     * Returns the effective document-level policy for a single concrete index. Equivalent to
     * {@link #getDocumentLevelReadAccessPolicy(List)} with just {@code concreteIndex}.
     */
    @Override
    public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(String concreteIndex) {
        return getDocumentLevelReadAccessPolicy(List.of(concreteIndex));
    }

    /**
     * Returns whether the current read request may be subject to document-level restrictions on any index. Returns
     * {@code false} when no provider is installed.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#hasAnyDocumentLevelAccessPolicyRestrictions()}.
     */
    @Override
    public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        return provider != null && provider.hasAnyDocumentLevelAccessPolicyRestrictions();
    }

    /**
     * Returns the effective field-level policy for {@code concreteIndices}, or an unrestricted policy when no provider
     * is installed.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#getFieldLevelReadAccessPolicy(List)}.
     */
    @Override
    public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        if (provider == null) {
            return IndexReadAccessPolicy.FieldLevel.unrestricted();
        }
        return Objects.requireNonNull(provider.getFieldLevelReadAccessPolicy(concreteIndices), "ReadAccessPolicyProvider returned null");
    }

    /**
     * Returns the effective field-level policy for a single concrete index. Equivalent to
     * {@link #getFieldLevelReadAccessPolicy(List)} with just {@code concreteIndex}.
     */
    @Override
    public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(String concreteIndex) {
        return getFieldLevelReadAccessPolicy(List.of(concreteIndex));
    }

    /**
     * Returns whether the current read request may be subject to field-level restrictions on any index. Returns
     * {@code false} when no provider is installed.
     *
     * <p>If this returns {@code false}, {@link #getFieldLevelReadAccessPolicy(List)} returns a policy
     * without restrictions, so callers can skip resolving the concrete indices that they would only need for it.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#hasAnyFieldLevelAccessPolicyRestrictions()}.
     */
    @Override
    public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        return provider != null && provider.hasAnyFieldLevelAccessPolicyRestrictions();
    }

    /**
     * Returns the effective field-value transformation policy for {@code concreteIndices}, or an unrestricted policy
     * when no provider is installed.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#getFieldValueTransformationPolicy(List)}.
     */
    @Override
    public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        if (provider == null) {
            return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
        }
        return Objects.requireNonNull(
            provider.getFieldValueTransformationPolicy(concreteIndices),
            "ReadAccessPolicyProvider returned null"
        );
    }

    /**
     * Returns the effective field-value transformation policy for a single concrete index. Equivalent to
     * {@link #getFieldValueTransformationPolicy(List)} with just {@code concreteIndex}.
     */
    @Override
    public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(String concreteIndex) {
        return getFieldValueTransformationPolicy(List.of(concreteIndex));
    }

    /**
     * Returns whether the current read request may be subject to field-value transformations on any index. Returns
     * {@code false} when no provider is installed.
     *
     * <p>Call during the read request with its authorization context on the current thread, as required by
     * {@link ReadAccessPolicyProvider#hasAnyFieldValueTransformationPolicyRestrictions()}.
     */
    @Override
    public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        return provider != null && provider.hasAnyFieldValueTransformationPolicyRestrictions();
    }

    /**
     * Returns the effective policies of all types for a read of a single concrete index, such as a get by id. See
     * {@link ReadAccessPolicyProvider#getReadAccessPolicy(String)}.
     */
    @Override
    public IndexReadAccessPolicy.Combined getReadAccessPolicy(String concreteIndex) {
        if (initialized == false) {
            throw new IllegalStateException("ReadAccessPolicyService is not initialized");
        }
        if (provider == null) {
            return IndexReadAccessPolicy.Combined.unrestricted();
        } else {
            return Objects.requireNonNull(provider.getReadAccessPolicy(concreteIndex), "ReadAccessPolicyProvider returned null");
        }
    }
}
