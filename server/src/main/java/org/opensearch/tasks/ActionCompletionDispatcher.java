/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.common.Nullable;

import java.util.Arrays;
import java.util.Objects;

/**
 * Hands the start and completion of each action run through {@code TransportAction#execute(Request, ...)} to the
 * {@link ActionCompletionListener}s added to it.
 *
 * @opensearch.internal
 */
public final class ActionCompletionDispatcher {

    private final TaskManager taskManager;
    // Copy-on-write, so the per-action read takes no lock.
    private volatile ActionCompletionListener<?>[] listeners = new ActionCompletionListener<?>[0];

    ActionCompletionDispatcher(TaskManager taskManager) {
        this.taskManager = taskManager;
    }

    /**
     * Adds a listener for actions started from now on.
     */
    public synchronized void addListener(ActionCompletionListener<?> listener) {
        final ActionCompletionListener<?>[] current = listeners;
        final ActionCompletionListener<?>[] updated = Arrays.copyOf(current, current.length + 1);
        updated[current.length] = Objects.requireNonNull(listener);
        listeners = updated;
    }

    /**
     * Asks each listener whether it wants the action of the just registered {@code task}; returns {@code null} when none
     * does, so an action nobody listens to allocates nothing.
     */
    @Nullable
    public Tracker start(Task task) {
        final ActionCompletionListener<?>[] current = listeners;
        if (current.length == 0) {
            return null;
        }
        Object[] states = null;
        for (int i = 0; i < current.length; i++) {
            try {
                final Object state = current[i].onActionStarted(task.getAction());
                if (state != null) {
                    if (states == null) {
                        states = new Object[current.length];
                    }
                    states[i] = state;
                }
            } catch (Exception e) {
                taskManager.logListenerFailure(current[i], "action started", task, e);
            }
        }
        return states == null ? null : new Tracker(current, states);
    }

    /**
     * The listeners that wanted one action, with the state each returned from {@link ActionCompletionListener#onActionStarted}.
     *
     * @opensearch.internal
     */
    public final class Tracker {
        private final ActionCompletionListener<?>[] listeners;
        private final Object[] states;

        private Tracker(ActionCompletionListener<?>[] listeners, Object[] states) {
            this.listeners = listeners;
            this.states = states;
        }

        /**
         * Builds the event for the completed {@code task} once and hands it to each listener that wanted the action.
         */
        @SuppressWarnings("unchecked")
        public void complete(Task task, @Nullable Exception failure) {
            final ActionCompletionEvent event;
            try {
                event = ActionCompletionEvent.of(task, failure);
            } catch (Exception e) {
                taskManager.logListenerFailure(ActionCompletionDispatcher.this, "action completed", task, e);
                return;
            }
            for (int i = 0; i < listeners.length; i++) {
                if (states[i] != null) {
                    try {
                        ((ActionCompletionListener<Object>) listeners[i]).onActionCompleted(event, states[i]);
                    } catch (Exception e) {
                        taskManager.logListenerFailure(listeners[i], "action completed", task, e);
                    }
                }
            }
        }
    }
}
