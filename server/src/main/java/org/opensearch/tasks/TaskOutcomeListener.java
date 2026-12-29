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
 * Notified when a task on this node completes, with its {@link TaskOutcome}. Plugins supply these through
 * {@link org.opensearch.plugins.ActionPlugin#getTaskOutcomeListeners()}.
 * <p>
 * Listeners run on the thread that completes the task, before the result is handed back to the caller, so they add
 * to the latency of every action: they must be cheap and must not block, and slow work such as I/O belongs on another
 * thread. An exception thrown by a listener is logged and does not affect the task or its caller.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface TaskOutcomeListener {

    /**
     * Called when {@code task} is unregistered from the task manager. {@code outcome} is {@code null} when the code that completed the task
     * did not supply one; today only actions run through {@code TransportAction#execute} supply it.
     */
    void onTaskCompleted(Task task, @Nullable TaskOutcome outcome);
}
