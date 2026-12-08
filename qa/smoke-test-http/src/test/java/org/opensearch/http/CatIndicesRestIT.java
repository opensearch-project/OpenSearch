/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http;

import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.io.Streams;
import org.opensearch.common.unit.TimeValue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * Tests the {@code _cat/indices} REST API with missing indices and {@code ignore_unavailable=true}.
 */
public class CatIndicesRestIT extends HttpSmokeTestCase {

    public void testMissingIndexWithIgnoreUnavailableReturnsImmediately() throws IOException {
        createIndex("test");
        ensureGreen("test");

        assertThat(catIndices("missing"), empty());
        assertThat(catIndices("test,missing"), contains("green test"));
    }

    private List<String> catIndices(String indices) throws IOException {
        final Request request = new Request("GET", "/_cat/indices/" + indices);
        request.addParameter("ignore_unavailable", "true");
        request.addParameter("h", "health,index");
        final long startNanos = System.nanoTime();
        final Response response = getRestClient().performRequest(request);
        final long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        // without the fix, the request returned after the default 30s cluster health timeout expired
        assertThat("_cat/indices/" + indices + " took [" + TimeValue.timeValueMillis(tookMillis) + "]", tookMillis, lessThan(10_000L));
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        return Streams.readAllLines(response.getEntity().getContent());
    }
}
