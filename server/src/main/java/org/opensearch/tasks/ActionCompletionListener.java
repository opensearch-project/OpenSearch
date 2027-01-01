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
 * Notified when a top-level action, one run through {@code TransportAction#execute(Request, ...)}, starts and completes on this
 * node; plugins supply these through {@link org.opensearch.plugins.ActionPlugin#getActionCompletionListeners()}. Both methods run
 * on the action's own threads, so slow work such as I/O belongs on another thread, and an exception they throw is logged without
 * affecting the action or its caller.
 *
 * @param <S> the per-action state this listener keeps between start and completion
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface ActionCompletionListener<S> {

    /**
     * Called once per top-level action, on the request thread with the request's ThreadContext; returns the state passed to
     * {@link #onActionCompleted}, or {@code null} to skip this action. Must be cheap.
     */
    @Nullable
    S onActionStarted(String action);

    /**
     * Called once on completion, after unregister and before the caller's listener. Must not block.
     */
    void onActionCompleted(ActionCompletionEvent event, S state);
}
