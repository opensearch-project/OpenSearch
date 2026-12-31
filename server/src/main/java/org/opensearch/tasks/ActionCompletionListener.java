/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.ExperimentalApi;

/**
 * Notified when a transport action starts and completes on this node: once per {@code TransportAction#execute(Request, ...)}
 * call, nested {@code NodeClient} calls included; inbound transport tasks call no listener. Plugins supply these through
 * {@link org.opensearch.plugins.ActionPlugin#getActionCompletionListeners()}. Both methods run on the action's own threads and
 * add to its latency, so they must be cheap and must not block; slow work such as I/O belongs on another thread. An exception
 * they throw is logged and does not affect the action or its caller.
 *
 * @param <S> the per-action state this listener keeps between start and completion
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface ActionCompletionListener<S> {

    /**
     * Called once when the action starts, after its task is registered and before the action filters run, on the caller's
     * thread and in the caller's thread context. Returns the state passed to {@link #onActionCompleted}, or {@code null} to
     * skip this action.
     */
    @Nullable
    S onActionStarted(String action);

    /**
     * Called once when the action completes, after its task is unregistered and before the caller's listener runs, on the
     * thread that completes the action and in its thread context.
     */
    void onActionCompleted(ActionCompletionEvent event, S state);
}
