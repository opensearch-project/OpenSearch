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

import java.util.Objects;

/**
 * The outcome of a completed task: whether it succeeded, and, when it failed, the exception that
 * failed it. Passed to {@link TaskOutcomeListener#onTaskCompleted(Task, TaskOutcome)} so a listener can
 * tell success from failure without re-running the action.
 * <p>
 * It reports the action's own result, not whether the response reached the caller or the client: it is
 * reported before the caller's listener runs, so a {@link #SUCCESS} stands even if that listener throws or
 * rendering the response fails afterwards.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class TaskOutcome {

    /** Shared instance for a successful completion, so the common path allocates nothing. */
    public static final TaskOutcome SUCCESS = new TaskOutcome(true, null);

    private final boolean success;
    @Nullable
    private final Exception failure;

    private TaskOutcome(boolean success, @Nullable Exception failure) {
        this.success = success;
        this.failure = failure;
    }

    /**
     * The outcome of a task that failed with {@code failure}.
     */
    public static TaskOutcome failure(Exception failure) {
        return new TaskOutcome(false, Objects.requireNonNull(failure));
    }

    /**
     * Whether the task completed successfully.
     */
    public boolean isSuccess() {
        return success;
    }

    /**
     * The exception that failed the task, or {@code null} when it succeeded.
     */
    @Nullable
    public Exception getFailure() {
        return failure;
    }
}
