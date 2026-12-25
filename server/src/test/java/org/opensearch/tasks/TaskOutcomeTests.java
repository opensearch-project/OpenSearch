/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.test.OpenSearchTestCase;

public class TaskOutcomeTests extends OpenSearchTestCase {

    public void testFailureRejectsNull() {
        expectThrows(NullPointerException.class, () -> TaskOutcome.failure(null));
    }

    public void testFailureCarriesException() {
        final Exception e = new IllegalStateException("boom");
        final TaskOutcome outcome = TaskOutcome.failure(e);
        assertFalse(outcome.isSuccess());
        assertSame(e, outcome.getFailure());
    }
}
