/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ReadAccessPolicyServiceTests extends OpenSearchTestCase {

    public void testReturnsUnrestrictedPolicyWithoutPlugin() {
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of());
        service.initialize();

        assertSame(IndexReadAccessPolicy.DocumentLevel.unrestricted(), service.getDocumentLevelReadAccessPolicy(List.of("logs")));
        assertFalse(service.hasAnyDocumentLevelAccessPolicyRestrictions());
        assertSame(IndexReadAccessPolicy.FieldLevel.unrestricted(), service.getFieldLevelReadAccessPolicy(List.of("logs")));
        assertFalse(service.hasAnyFieldLevelAccessPolicyRestrictions());
        assertFalse(service.getFieldValueTransformationPolicy("logs").ruleForIndex("logs").resolve("secret").isPresent());
        assertFalse(service.hasAnyFieldValueTransformationPolicyRestrictions());
    }

    public void testDelegatesToInstalledProvider() {
        IndexReadAccessPolicy.DocumentLevel expected = mock(IndexReadAccessPolicy.DocumentLevel.class);
        IndexReadAccessPolicy.FieldLevel expectedFieldLevel = mock(IndexReadAccessPolicy.FieldLevel.class);
        IndexReadAccessPolicy.FieldValueTransformations expectedFieldPolicy = mock(IndexReadAccessPolicy.FieldValueTransformations.class);
        AccessPolicyProviderPlugin plugin = () -> provider(expected, expectedFieldLevel, expectedFieldPolicy);
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        assertSame(expected, service.getDocumentLevelReadAccessPolicy(List.of("logs")));
        assertSame(expectedFieldLevel, service.getFieldLevelReadAccessPolicy(List.of("logs")));
        assertSame(expectedFieldPolicy, service.getFieldValueTransformationPolicy("logs"));
    }

    public void testDelegatesDocumentLevelRestrictionCheckAndSingleIndexReadToInstalledProvider() {
        boolean hasAnyRestrictions = randomBoolean();
        AtomicReference<List<String>> requestedIndices = new AtomicReference<>();
        AccessPolicyProviderPlugin plugin = () -> new TestReadAccessPolicyProviderBase() {
            @Override
            public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                requestedIndices.set(concreteIndices);
                return IndexReadAccessPolicy.DocumentLevel.unrestricted();
            }

            @Override
            public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                return hasAnyRestrictions;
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
            public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
            }

            @Override
            public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                return true;
            }
        };
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        assertEquals(hasAnyRestrictions, service.hasAnyDocumentLevelAccessPolicyRestrictions());
        service.getDocumentLevelReadAccessPolicy("logs-1");
        assertEquals(List.of("logs-1"), requestedIndices.get());
    }

    public void testDelegatesFieldLevelRestrictionCheckToInstalledProvider() {
        boolean hasAnyRestrictions = randomBoolean();
        AccessPolicyProviderPlugin plugin = () -> new TestReadAccessPolicyProviderBase() {
            @Override
            public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.DocumentLevel.unrestricted();
            }

            @Override
            public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.FieldLevel.unrestricted();
            }

            @Override
            public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
                return hasAnyRestrictions;
            }

            @Override
            public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
            }

            @Override
            public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                return true;
            }
        };
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        assertEquals(hasAnyRestrictions, service.hasAnyFieldLevelAccessPolicyRestrictions());
    }

    public void testPassesConcreteIndicesToFieldLevelProvider() {
        AtomicReference<List<String>> requestedIndices = new AtomicReference<>();
        AccessPolicyProviderPlugin plugin = () -> new TestReadAccessPolicyProviderBase() {
            @Override
            public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.DocumentLevel.unrestricted();
            }

            @Override
            public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                requestedIndices.set(concreteIndices);
                return IndexReadAccessPolicy.FieldLevel.unrestricted();
            }

            @Override
            public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
            }

            @Override
            public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                return true;
            }
        };
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        service.getFieldLevelReadAccessPolicy(List.of("logs-1", "logs-2"));
        assertEquals(List.of("logs-1", "logs-2"), requestedIndices.get());

        service.getFieldLevelReadAccessPolicy("logs-3");
        assertEquals(List.of("logs-3"), requestedIndices.get());
    }

    public void testUnrestrictedFieldLevelPolicyAllowsEveryField() {
        IndexReadAccessPolicy.FieldLevel policy = IndexReadAccessPolicy.FieldLevel.unrestricted();

        assertFalse(policy.hasRestrictions());
        assertEquals(Set.of(), policy.coveredConcreteIndices());
        assertSame(IndexReadAccessPolicy.FieldLevel.Rule.unrestricted(), policy.ruleForIndex("logs"));
        assertEquals(List.of(), policy.indexGroups());
    }

    public void testUnrestrictedProviderReturnsUnrestrictedPolicies() {
        ReadAccessPolicyProvider provider = ReadAccessPolicyProvider.unrestricted();

        assertSame(IndexReadAccessPolicy.DocumentLevel.unrestricted(), provider.getDocumentLevelReadAccessPolicy(List.of("logs")));
        assertSame(IndexReadAccessPolicy.DocumentLevel.unrestricted(), provider.getDocumentLevelReadAccessPolicy("logs"));
        assertFalse(provider.hasAnyDocumentLevelAccessPolicyRestrictions());
        assertSame(IndexReadAccessPolicy.FieldLevel.unrestricted(), provider.getFieldLevelReadAccessPolicy(List.of("logs")));
        assertSame(IndexReadAccessPolicy.FieldLevel.unrestricted(), provider.getFieldLevelReadAccessPolicy("logs"));
        assertFalse(provider.hasAnyFieldLevelAccessPolicyRestrictions());
    }

    public void testReadAccessPolicyIsUnrestrictedWithoutPlugin() {
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of());
        service.initialize();

        IndexReadAccessPolicy.Combined policy = service.getReadAccessPolicy("logs");
        assertFalse(policy.hasRestrictions());
        assertSame(IndexReadAccessPolicy.DocumentLevel.unrestricted(), policy.documentLevel());
        assertSame(IndexReadAccessPolicy.FieldLevel.unrestricted(), policy.fieldLevel());
        assertSame(IndexReadAccessPolicy.FieldValueTransformations.unrestricted(), policy.fieldValueTransformations());
    }

    public void testReadAccessPolicyResolvesPoliciesForConcreteIndex() {
        IndexReadAccessPolicy.DocumentLevel expectedDocumentLevel = mock(IndexReadAccessPolicy.DocumentLevel.class);
        IndexReadAccessPolicy.FieldLevel expectedFieldLevel = mock(IndexReadAccessPolicy.FieldLevel.class);
        AtomicReference<List<String>> requestedDocumentLevelIndices = new AtomicReference<>();
        AtomicReference<List<String>> requestedFieldLevelIndices = new AtomicReference<>();
        AccessPolicyProviderPlugin plugin = () -> new TestReadAccessPolicyProviderBase() {
            @Override
            public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                requestedDocumentLevelIndices.set(concreteIndices);
                return expectedDocumentLevel;
            }

            @Override
            public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                requestedFieldLevelIndices.set(concreteIndices);
                return expectedFieldLevel;
            }

            @Override
            public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                return IndexReadAccessPolicy.FieldValueTransformations.unrestricted();
            }

            @Override
            public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                return true;
            }
        };
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        IndexReadAccessPolicy.Combined policy = service.getReadAccessPolicy("logs-1");
        assertSame(expectedDocumentLevel, policy.documentLevel());
        assertSame(expectedFieldLevel, policy.fieldLevel());
        assertEquals(List.of("logs-1"), requestedDocumentLevelIndices.get());
        assertEquals(List.of("logs-1"), requestedFieldLevelIndices.get());
    }

    /** The document-level applied marks are passed to the installed provider; without one they record nothing. */
    public void testDocumentLevelAppliedMarkIsDelegatedToInstalledProvider() {
        IndexReadAccessPolicy.DocumentLevel policy = mock(IndexReadAccessPolicy.DocumentLevel.class);
        ReadAccessPolicyProvider provider = mock(ReadAccessPolicyProvider.class);
        when(provider.isDocumentLevelPolicyApplied("logs")).thenReturn(true);
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(() -> provider));
        service.initialize();

        service.setDocumentLevelPolicyApplied("logs", policy);

        verify(provider).setDocumentLevelPolicyApplied("logs", policy);
        assertTrue(service.isDocumentLevelPolicyApplied("logs"));
        assertFalse(service.isDocumentLevelPolicyApplied("other"));

        ReadAccessPolicyService withoutPlugin = new ReadAccessPolicyService(List.of());
        withoutPlugin.initialize();
        withoutPlugin.setDocumentLevelPolicyApplied("logs", policy);
        assertFalse(withoutPlugin.isDocumentLevelPolicyApplied("logs"));
        assertFalse(ReadAccessPolicyProvider.unrestricted().isDocumentLevelPolicyApplied("logs"));
    }

    /** The field-level applied marks are passed to the installed provider; without one they record nothing. */
    public void testFieldLevelAppliedMarkIsDelegatedToInstalledProvider() {
        IndexReadAccessPolicy.FieldLevel policy = mock(IndexReadAccessPolicy.FieldLevel.class);
        ReadAccessPolicyProvider provider = mock(ReadAccessPolicyProvider.class);
        when(provider.isFieldLevelPolicyApplied("logs")).thenReturn(true);
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(() -> provider));
        service.initialize();

        service.setFieldLevelPolicyApplied("logs", policy);

        verify(provider).setFieldLevelPolicyApplied("logs", policy);
        assertTrue(service.isFieldLevelPolicyApplied("logs"));
        assertFalse(service.isFieldLevelPolicyApplied("other"));

        ReadAccessPolicyService withoutPlugin = new ReadAccessPolicyService(List.of());
        withoutPlugin.initialize();
        withoutPlugin.setFieldLevelPolicyApplied("logs", policy);
        assertFalse(withoutPlugin.isFieldLevelPolicyApplied("logs"));
        assertFalse(ReadAccessPolicyProvider.unrestricted().isFieldLevelPolicyApplied("logs"));
    }

    /** The field-value transformation applied marks are passed to the installed provider; without one they record nothing. */
    public void testFieldValueTransformationAppliedMarkIsDelegatedToInstalledProvider() {
        IndexReadAccessPolicy.FieldValueTransformations policy = mock(IndexReadAccessPolicy.FieldValueTransformations.class);
        ReadAccessPolicyProvider provider = mock(ReadAccessPolicyProvider.class);
        when(provider.isFieldValueTransformationPolicyApplied("logs")).thenReturn(true);
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(() -> provider));
        service.initialize();

        service.setFieldValueTransformationPolicyApplied("logs", policy);

        verify(provider).setFieldValueTransformationPolicyApplied("logs", policy);
        assertTrue(service.isFieldValueTransformationPolicyApplied("logs"));
        assertFalse(service.isFieldValueTransformationPolicyApplied("other"));

        ReadAccessPolicyService withoutPlugin = new ReadAccessPolicyService(List.of());
        withoutPlugin.initialize();
        withoutPlugin.setFieldValueTransformationPolicyApplied("logs", policy);
        assertFalse(withoutPlugin.isFieldValueTransformationPolicyApplied("logs"));
        assertFalse(ReadAccessPolicyProvider.unrestricted().isFieldValueTransformationPolicyApplied("logs"));
    }

    public void testProviderIsResolvedAfterComponentCreation() {
        IndexReadAccessPolicy.DocumentLevel expected = mock(IndexReadAccessPolicy.DocumentLevel.class);
        AtomicReference<ReadAccessPolicyProvider> availableProvider = new AtomicReference<>();
        AccessPolicyProviderPlugin plugin = availableProvider::get;
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));

        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, () -> service.getDocumentLevelReadAccessPolicy(List.of("logs"))).getMessage()
        );
        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, service::hasAnyDocumentLevelAccessPolicyRestrictions).getMessage()
        );
        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, () -> service.getFieldLevelReadAccessPolicy(List.of("logs"))).getMessage()
        );
        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, service::hasAnyFieldLevelAccessPolicyRestrictions).getMessage()
        );
        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, () -> service.getFieldValueTransformationPolicy("logs")).getMessage()
        );
        assertEquals(
            "ReadAccessPolicyService is not initialized",
            expectThrows(IllegalStateException.class, service::hasAnyFieldValueTransformationPolicyRestrictions).getMessage()
        );
        availableProvider.set(
            provider(
                expected,
                IndexReadAccessPolicy.FieldLevel.unrestricted(),
                IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
            )
        );
        service.initialize();
        assertSame(expected, service.getDocumentLevelReadAccessPolicy(List.of("logs")));
        assertFalse(service.getFieldValueTransformationPolicy("logs").ruleForIndex("logs").resolve("secret").isPresent());
    }

    public void testRejectsMultipleProviders() {
        AccessPolicyProviderPlugin first = () -> provider(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );
        AccessPolicyProviderPlugin second = () -> provider(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            IndexReadAccessPolicy.FieldValueTransformations.unrestricted()
        );

        IllegalStateException exception = expectThrows(
            IllegalStateException.class,
            () -> new ReadAccessPolicyService(List.of(first, second))
        );
        assertEquals("Only one AccessPolicyProviderPlugin may be installed, found [2]", exception.getMessage());
    }

    public void testRejectsNullPolicy() {
        AccessPolicyProviderPlugin plugin = () -> provider(null, null, IndexReadAccessPolicy.FieldValueTransformations.unrestricted());
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        NullPointerException exception = expectThrows(
            NullPointerException.class,
            () -> service.getDocumentLevelReadAccessPolicy(List.of("logs"))
        );
        assertEquals("ReadAccessPolicyProvider returned null", exception.getMessage());
        exception = expectThrows(NullPointerException.class, () -> service.getFieldLevelReadAccessPolicy(List.of("logs")));
        assertEquals("ReadAccessPolicyProvider returned null", exception.getMessage());
    }

    public void testRejectsNullFieldValueTransformationPolicy() {
        AccessPolicyProviderPlugin plugin = () -> provider(
            IndexReadAccessPolicy.DocumentLevel.unrestricted(),
            IndexReadAccessPolicy.FieldLevel.unrestricted(),
            null
        );
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(plugin));
        service.initialize();

        NullPointerException exception = expectThrows(NullPointerException.class, () -> service.getFieldValueTransformationPolicy("logs"));
        assertEquals("ReadAccessPolicyProvider returned null", exception.getMessage());
    }

    public void testRejectsNullProvider() {
        ReadAccessPolicyService service = new ReadAccessPolicyService(List.of(() -> null));

        NullPointerException exception = expectThrows(NullPointerException.class, service::initialize);
        assertEquals("AccessPolicyProviderPlugin returned null", exception.getMessage());
    }

    private static ReadAccessPolicyProvider provider(
        IndexReadAccessPolicy.DocumentLevel documentLevelPolicy,
        IndexReadAccessPolicy.FieldLevel fieldLevelPolicy,
        IndexReadAccessPolicy.FieldValueTransformations fieldValueTransformationPolicy
    ) {
        return new TestReadAccessPolicyProviderBase() {
            @Override
            public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(List<String> concreteIndices) {
                return documentLevelPolicy;
            }

            @Override
            public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(List<String> concreteIndices) {
                return fieldLevelPolicy;
            }

            @Override
            public boolean hasAnyFieldLevelAccessPolicyRestrictions() {
                return true;
            }

            @Override
            public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(List<String> concreteIndices) {
                return fieldValueTransformationPolicy;
            }

            @Override
            public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                return true;
            }
        };
    }

    /** A provider that derives the single-index methods from the list-based ones and records nothing as applied. */
    private abstract static class TestReadAccessPolicyProviderBase implements ReadAccessPolicyProvider {
        @Override
        public IndexReadAccessPolicy.DocumentLevel getDocumentLevelReadAccessPolicy(String concreteIndex) {
            return getDocumentLevelReadAccessPolicy(List.of(concreteIndex));
        }

        @Override
        public void setDocumentLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.DocumentLevel policy) {}

        @Override
        public boolean isDocumentLevelPolicyApplied(String concreteIndex) {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.FieldLevel getFieldLevelReadAccessPolicy(String concreteIndex) {
            return getFieldLevelReadAccessPolicy(List.of(concreteIndex));
        }

        @Override
        public void setFieldLevelPolicyApplied(String concreteIndex, IndexReadAccessPolicy.FieldLevel policy) {}

        @Override
        public boolean isFieldLevelPolicyApplied(String concreteIndex) {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.FieldValueTransformations getFieldValueTransformationPolicy(String concreteIndex) {
            return getFieldValueTransformationPolicy(List.of(concreteIndex));
        }

        @Override
        public void setFieldValueTransformationPolicyApplied(
            String concreteIndex,
            IndexReadAccessPolicy.FieldValueTransformations policy
        ) {}

        @Override
        public boolean isFieldValueTransformationPolicyApplied(String concreteIndex) {
            return false;
        }

        @Override
        public IndexReadAccessPolicy.Combined getReadAccessPolicy(String concreteIndex) {
            return IndexReadAccessPolicy.Combined.of(
                getDocumentLevelReadAccessPolicy(concreteIndex),
                getFieldLevelReadAccessPolicy(concreteIndex),
                getFieldValueTransformationPolicy(concreteIndex)
            );
        }
    }
}
