/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.internal;

import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.TestSearchContext;

/** A {@link SearchContext} that does not override the cache has none. */
public class SearchContextFilteredStatisticsDefaultsTests extends OpenSearchTestCase {

    public void testDefaultHasNoCache() {
        assertNull(new TestSearchContext(null).filteredStatsCache());
    }
}
