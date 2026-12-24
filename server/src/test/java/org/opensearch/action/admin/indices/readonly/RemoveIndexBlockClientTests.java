/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.admin.indices.readonly;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.admin.indices.readonly.RemoveIndexBlockResponse.RemoveBlockResult;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexMetadata.APIBlock;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.index.Index;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.client.NoOpClient;
import org.junit.BeforeClass;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests the methods of the indices admin client that remove an index block: each one sends its request to the remove index block
 * action, and hands back the response or the failure of the action.
 */
public class RemoveIndexBlockClientTests extends OpenSearchTestCase {

    @BeforeClass
    public static void initializeIndexMetadata() {
        // IndexMetadata and its nested APIBlock enum initialize each other and only work when IndexMetadata is initialized first, as it
        // always is on a running node. Do not let the first test that mentions APIBlock in this JVM decide.
        assertNotNull(IndexMetadata.INDEX_READ_ONLY_BLOCK);
    }

    /**
     * A client that records the action and the request it is asked to execute, and completes the request with the response, or the
     * failure, that the test sets.
     */
    private static class RecordingClient extends NoOpClient {
        private ActionType<?> action;
        private ActionRequest request;
        private ActionResponse response;
        private Exception failure;

        RecordingClient(String testName) {
            super(testName);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            this.action = action;
            this.request = request;
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse((Response) response);
            }
        }
    }

    /**
     * The blocks that can be removed. Not a static field: {@link APIBlock} and IndexMetadata initialize each other, and must not be
     * started from the enum.
     */
    private static APIBlock randomRemovableBlock() {
        return randomFrom(APIBlock.READ_ONLY, APIBlock.READ, APIBlock.WRITE, APIBlock.METADATA);
    }

    private static RemoveIndexBlockResponse randomResponse() {
        return new RemoveIndexBlockResponse(randomBoolean(), List.of(new RemoveBlockResult(new Index("index", "_na_"))));
    }

    public void testPrepareRemoveBlock() {
        try (RecordingClient client = new RecordingClient(getTestName())) {
            final RemoveIndexBlockResponse response = randomResponse();
            client.response = response;
            final APIBlock block = randomRemovableBlock();

            assertThat(client.admin().indices().prepareRemoveBlock(block, "first", "second").get(), sameInstance(response));

            assertThat(client.action, sameInstance(RemoveIndexBlockAction.INSTANCE));
            final RemoveIndexBlockRequest request = (RemoveIndexBlockRequest) client.request;
            assertEquals(block, request.getBlock());
            assertThat(request.indices(), arrayContaining("first", "second"));
        }
    }

    public void testPrepareRemoveBlockWithSetters() {
        try (RecordingClient client = new RecordingClient(getTestName())) {
            client.response = randomResponse();
            // other than the default of the request, so that the assertion fails if the setter does nothing
            final IndicesOptions indicesOptions = randomValueOtherThan(
                IndicesOptions.strictExpandOpen(),
                () -> IndicesOptions.fromOptions(randomBoolean(), randomBoolean(), randomBoolean(), randomBoolean())
            );

            client.admin()
                .indices()
                .prepareRemoveBlock(randomRemovableBlock(), "first")
                .setIndices("second", "third")
                .setIndicesOptions(indicesOptions)
                .get();

            final RemoveIndexBlockRequest request = (RemoveIndexBlockRequest) client.request;
            assertThat(request.indices(), arrayContaining("second", "third"));
            assertEquals(indicesOptions, request.indicesOptions());
        }
    }

    public void testRemoveBlock() {
        try (RecordingClient client = new RecordingClient(getTestName())) {
            final RemoveIndexBlockResponse response = randomResponse();
            client.response = response;
            final RemoveIndexBlockRequest request = new RemoveIndexBlockRequest(randomRemovableBlock(), "index");
            final PlainActionFuture<RemoveIndexBlockResponse> future = PlainActionFuture.newFuture();

            client.admin().indices().removeBlock(request, future);

            assertThat(future.actionGet(), sameInstance(response));
            assertThat(client.action, sameInstance(RemoveIndexBlockAction.INSTANCE));
            assertThat(client.request, sameInstance(request));
        }
    }

    public void testRemoveBlockAsync() throws Exception {
        try (RecordingClient client = new RecordingClient(getTestName())) {
            final RemoveIndexBlockResponse response = randomResponse();
            client.response = response;
            final RemoveIndexBlockRequest request = new RemoveIndexBlockRequest(randomRemovableBlock(), "index");

            final CompletableFuture<RemoveIndexBlockResponse> future = client.admin()
                .indices()
                .removeBlockAsync(request)
                .toCompletableFuture();

            assertThat(future.get(), sameInstance(response));
            assertThat(client.action, sameInstance(RemoveIndexBlockAction.INSTANCE));
            assertThat(client.request, sameInstance(request));
        }
    }

    public void testRemoveBlockAsyncFailure() {
        try (RecordingClient client = new RecordingClient(getTestName())) {
            final IllegalStateException failure = new IllegalStateException("the block could not be removed");
            client.failure = failure;
            final RemoveIndexBlockRequest request = new RemoveIndexBlockRequest(randomRemovableBlock(), "index");

            final CompletableFuture<RemoveIndexBlockResponse> future = client.admin()
                .indices()
                .removeBlockAsync(request)
                .toCompletableFuture();

            final ExecutionException e = expectThrows(ExecutionException.class, future::get);
            assertThat(e.getCause(), sameInstance(failure));
            assertThat(client.request, sameInstance(request));
        }
    }
}
