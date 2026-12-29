/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cloud.gce;

import com.google.api.client.googleapis.GoogleUtils;
import org.opensearch.common.crypto.FipsApprovedOnlyMode;
import org.opensearch.test.OpenSearchTestCase;

import java.io.InputStream;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.cert.X509Certificate;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;

/**
 * The plugin ships {@code google.bcfks}, a BCFKS copy of the {@code google.p12} trust store of google-api-client, because FIPS mode
 * cannot read {@code google.p12}. This test fails when an update of google-api-client changes Google's certificates, so that the copy
 * does not go stale.
 */
public class BundledGoogleTrustStoreTests extends OpenSearchTestCase {

    public void testBundledTrustStoreHoldsTheCertificatesOfGoogleApiClient() throws Exception {
        assumeFalse("google.p12 cannot be read in FIPS approved-only mode", FipsApprovedOnlyMode.isActive());

        final Set<X509Certificate> googleCertificates = certificates(GoogleUtils.getCertificateTrustStore());
        final Set<X509Certificate> bundledCertificates = certificates(loadBundledTrustStore());

        final Set<X509Certificate> missing = new HashSet<>(googleCertificates);
        missing.removeAll(bundledCertificates);
        final Set<X509Certificate> extra = new HashSet<>(bundledCertificates);
        extra.removeAll(googleCertificates);

        assertTrue(
            "google.bcfks no longer matches google.p12 of google-api-client. Missing: "
                + subjects(missing)
                + ". Not in google.p12: "
                + subjects(extra)
                + ". Regenerate src/main/resources/google.bcfks as described in plugins/repository-gcs/src/test/resources/README.md.",
            missing.isEmpty() && extra.isEmpty()
        );
    }

    private static KeyStore loadBundledTrustStore() throws Exception {
        final KeyStore trustStore = KeyStore.getInstance("BCFKS", "BCFIPS");
        try (InputStream in = GceInstancesServiceImpl.class.getResourceAsStream("/google.bcfks")) {
            assertNotNull("google.bcfks is not on the classpath", in);
            trustStore.load(in, "notasecret".toCharArray());
        }
        return trustStore;
    }

    private static Set<X509Certificate> certificates(KeyStore trustStore) throws KeyStoreException {
        final Set<X509Certificate> certificates = new HashSet<>();
        for (String alias : Collections.list(trustStore.aliases())) {
            if (trustStore.isCertificateEntry(alias)) {
                certificates.add((X509Certificate) trustStore.getCertificate(alias));
            }
        }
        return certificates;
    }

    private static Set<String> subjects(Set<X509Certificate> certificates) {
        final Set<String> subjects = new TreeSet<>();
        for (X509Certificate certificate : certificates) {
            subjects.add(certificate.getSubjectX500Principal().getName());
        }
        return subjects;
    }
}
