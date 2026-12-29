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
 * {@link org.opensearch.plugins.ActionPlugin#getTaskOutcomeListeners()}. Core first asks {@link #isEnabled(String)} with the
 * task's action and calls {@link #onTaskCompleted} only when it returns {@code true}.
 * <p>
 * Listeners run on the thread that completes the task, so {@link #onTaskCompleted} and {@link #onTaskResponseDelivered}
 * add to the latency of every action the listener is enabled for, and {@link #isEnabled} to that of every action: they
 * must be cheap and must not block, and slow work such as I/O belongs on another thread. An exception thrown by a
 * listener is logged and does not affect the task or its caller.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface TaskOutcomeListener {

    /**
     * Whether this listener wants the completion of a task with this action name. Called for every completed task, so it
     * must be cheap and may be called from many threads at once; its answer may change while the node runs, for example
     * when the plugin's settings change.
     */
    boolean isEnabled(String action);

    /**
     * Called when {@code task} is unregistered from the task manager, before the result is handed back to the caller,
     * only if {@link #isEnabled} accepted its action. {@code outcome} is {@code null} when the code that completed the task
     * did not supply one; today only actions run through {@code TransportAction#execute} supply it.
     */
    void onTaskCompleted(Task task, @Nullable TaskOutcome outcome);

    /**
     * Called after the listener passed to {@code TransportAction#execute(Request, ActionListener)} or its {@code TaskListener}
     * variant has returned, including when it threw. Runs on that same thread, after unregistration has been attempted and
     * after {@link #onTaskCompleted}, so it must be cheap and must not block. Fires at most once per such {@code execute}
     * call, for listeners that received {@link #onTaskCompleted}, so actions executed through a node client from inside
     * another action fire it too; filter on the parent task id to tell them apart. Tasks registered by a transport request
     * handler do not fire it. If the listener forks or chains further calls, the response may not have been sent yet. It is
     * called only when this listener received {@link #onTaskCompleted} for the same task; {@link #isEnabled(String)} is not
     * asked again, so a changed answer does not split the two events.
     */
    default void onTaskResponseDelivered(Task task) {}
}
