/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.pit;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.common.SetOnce;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.action.search.RestCreatePitAction;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.client.NoOpNodeClient;
import org.opensearch.test.rest.FakeRestChannel;
import org.opensearch.test.rest.FakeRestRequest;
import org.opensearch.transport.client.node.NodeClient;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests to verify behavior of create pit rest action
 */
public class RestCreatePitActionTests extends OpenSearchTestCase {
    public void testRestCreatePit() throws Exception {
        SetOnce<CreatePitRequest> createPitRequest = new SetOnce<>();
        RestCreatePitAction action = new RestCreatePitAction();
        try (NodeClient nodeClient = createPitCapturingClient(createPitRequest)) {
            Map<String, String> params = new HashMap<>();
            params.put("keep_alive", "1m");
            params.put("allow_partial_pit_creation", "false");
            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withParams(params)
                .withMethod(RestRequest.Method.POST)
                .build();
            FakeRestChannel channel = new FakeRestChannel(request, false, 0);
            action.handleRequest(request, channel, nodeClient);

            assertNotNull(createPitRequest.get());
            assertThat(createPitRequest.get().getKeepAlive().getStringRep(), equalTo("1m"));
            assertFalse(createPitRequest.get().shouldAllowPartialPitCreation());
        }
    }

    public void testRestCreatePitDefaultPartialCreation() throws Exception {
        SetOnce<CreatePitRequest> createPitRequest = new SetOnce<>();
        RestCreatePitAction action = new RestCreatePitAction();
        try (NodeClient nodeClient = createPitCapturingClient(createPitRequest)) {
            Map<String, String> params = new HashMap<>();
            params.put("keep_alive", "1m");
            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withParams(params)
                .withMethod(RestRequest.Method.POST)
                .build();
            FakeRestChannel channel = new FakeRestChannel(request, false, 0);
            action.handleRequest(request, channel, nodeClient);

            assertNotNull(createPitRequest.get());
            assertThat(createPitRequest.get().getKeepAlive().getStringRep(), equalTo("1m"));
            assertTrue(createPitRequest.get().shouldAllowPartialPitCreation());
        }
    }

    /**
     * Returns a client that captures the create PIT request. The action runs the request through RestCancellableNodeClient,
     * which needs the task and the local node id. The stub completes the listener, so the task does not stay registered
     * with that client.
     */
    private NodeClient createPitCapturingClient(SetOnce<CreatePitRequest> createPitRequest) {
        return new NoOpNodeClient(getTestName()) {
            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> Task executeLocally(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, equalTo(CreatePitAction.INSTANCE));
                createPitRequest.set((CreatePitRequest) request);
                listener.onResponse(null);
                return new Task(1L, "transport", action.name(), "test task", null, null);
            }

            @Override
            public String getLocalNodeId() {
                return "test-node";
            }
        };
    }
}
