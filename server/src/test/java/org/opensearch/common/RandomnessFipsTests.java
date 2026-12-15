/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common;

import org.junit.After;

import java.security.Provider;
import java.security.Security;

public class RandomnessFipsTests extends RandomnessTests {

    private static final String BCFIPS = "BCFIPS";

    /**
     * The BCFIPS instance a test removed, and its 1-based position in the provider list, so that {@link #restoreFipsProvider()}
     * puts back the same instance where it was instead of a new one at a fixed position.
     */
    private Provider removedFipsProvider;
    private int removedFipsProviderPosition;

    @After
    public void restoreFipsProvider() {
        if (removedFipsProvider != null) {
            Security.insertProviderAt(removedFipsProvider, removedFipsProviderPosition);
            removedFipsProvider = null;
        }
    }

    public void testCreateSecure() {
        assertEquals("BCFIPS_RNG", Randomness.createSecure().getProvider().getName());
    }

    public void testCreateSecureFailsWithoutTheFipsProvider() {
        // Without BCFIPS no approved generator is left: the FIPS java.security names only BCFIPS in securerandom.strongAlgorithms,
        // so createSecure() fails instead of falling back to a non-approved SUN generator.
        removeFipsProvider();

        final SecurityException e = expectThrows(SecurityException.class, Randomness::createSecure);

        assertTrue(e.getMessage().startsWith("Failed to instantiate SecureRandom"));
    }

    private void removeFipsProvider() {
        final Provider[] providers = Security.getProviders();
        for (int index = 0; index < providers.length; index++) {
            if (BCFIPS.equals(providers[index].getName())) {
                removedFipsProvider = providers[index];
                removedFipsProviderPosition = index + 1;
                Security.removeProvider(BCFIPS);
                return;
            }
        }
        fail("The " + BCFIPS + " provider is not installed.");
    }
}
