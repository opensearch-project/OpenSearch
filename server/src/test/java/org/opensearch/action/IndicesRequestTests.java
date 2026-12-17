/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action;

import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest;
import org.opensearch.action.admin.indices.resolve.ResolveIndexAction;
import org.opensearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.OpenSearchTestCase;

public class IndicesRequestTests extends OpenSearchTestCase {

    public void testRequestsThatSupportRemoteIndices() {
        assertTrue(new SearchRequest("remote:index").supportsRemoteIndices());
        assertTrue(new FieldCapabilitiesRequest().supportsRemoteIndices());
        assertTrue(new ResolveIndexAction.Request(new String[] { "remote:index" }).supportsRemoteIndices());
        assertTrue(new CreatePitRequest(TimeValue.timeValueMinutes(1), true, "remote:index").supportsRemoteIndices());
    }

    public void testOtherRequestsDoNotSupportRemoteIndices() {
        assertFalse(new GetMappingsRequest().supportsRemoteIndices());
    }
}
