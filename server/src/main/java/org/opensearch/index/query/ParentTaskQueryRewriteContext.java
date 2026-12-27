/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.query;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.search.MultiSearchRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.support.GroupedActionListener;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.ParentTaskAssigningClient;

import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import static org.opensearch.tasks.TaskThreadContextStatePropagator.REWRITE_PARENT_TASK;

/** Runs rewrite callbacks with the parent search task available to both the supplied client and other local clients. */
@InternalApi
public final class ParentTaskQueryRewriteContext extends BaseQueryRewriteContext {
    private final TaskId parentTaskId;

    public ParentTaskQueryRewriteContext(
        NamedXContentRegistry xContentRegistry,
        NamedWriteableRegistry writeableRegistry,
        Client client,
        LongSupplier nowInMillis,
        TaskId parentTaskId
    ) {
        super(xContentRegistry, writeableRegistry, new RewriteClient(client, parentTaskId), nowInMillis);
        this.parentTaskId = parentTaskId;
    }

    /** The supplied client also carries its parent when a plugin dispatches from another thread. */
    private static final class RewriteClient extends ParentTaskAssigningClient {
        private final TaskId parent;

        RewriteClient(Client client, TaskId parent) {
            super(client, parent);
            this.parent = parent;
        }

        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (request instanceof SearchRequest || request instanceof MultiSearchRequest) {
                withRewriteParent(
                    threadPool().getThreadContext(),
                    parent,
                    listener,
                    completion -> in().execute(action, request, completion)
                );
            } else {
                super.doExecute(action, request, listener);
            }
        }
    }

    /** Returns the parent of the active local rewrite callback, if any. */
    @Nullable
    public static TaskId getRewriteParentTaskId(ThreadContext context) {
        return context.getTransient(REWRITE_PARENT_TASK);
    }

    @Override
    public void registerAsyncAction(BiConsumer<Client, ActionListener<?>> asyncAction) {
        super.registerAsyncAction(
            (client, listener) -> withRewriteParent(
                client.threadPool().getThreadContext(),
                parentTaskId,
                listener,
                completion -> asyncAction.accept(client, completion)
            )
        );
    }

    private static <T> void withRewriteParent(
        ThreadContext context,
        TaskId parent,
        ActionListener<T> listener,
        Consumer<ActionListener<T>> action
    ) {
        final ActionListener<T> completion = ContextPreservingActionListener.wrapPreservingContext(listener, context);
        try (final ThreadContext.StoredContext ignored = context.newStoredContext(true, List.of(REWRITE_PARENT_TASK))) {
            context.putTransient(REWRITE_PARENT_TASK, parent);
            action.accept(completion);
        }
    }

    @Override
    protected void executeAsyncActions(List<BiConsumer<Client, ActionListener<?>>> actions, ActionListener listener) {
        if (actions.size() == 1) {
            actions.get(0).accept(client, ActionListener.notifyOnce(ActionListener.map(listener, ignored -> null)));
            return;
        }
        // Wait for every callback before releasing the outer search's permit, even if one fails.
        final GroupedActionListener<Object> group = new GroupedActionListener<>(
            ActionListener.map(listener, ignored -> null),
            actions.size()
        );
        for (final BiConsumer<Client, ActionListener<?>> action : actions) {
            final ActionListener<Object> completion = ActionListener.notifyOnce(group);
            try {
                action.accept(client, completion);
            } catch (Exception e) {
                completion.onFailure(e);
            }
        }
    }
}
