/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.MultiSearchAction;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.common.lease.Releasable;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskManager;

import java.util.function.BooleanSupplier;

import static org.opensearch.action.search.SearchAdmission.NOOP_PERMIT;

/**
 * Charges a search or scroll page against its workload group's throttle ({@link WorkloadGroupService#acquireThrottlePermit}).
 *
 * @opensearch.internal
 */
final class ThrottleAdmissionPolicy implements WorkloadGroupAdmissionPolicy {

    private final WorkloadGroupService workloadGroupService;
    private final TaskManager taskManager;

    ThrottleAdmissionPolicy(WorkloadGroupService workloadGroupService, TaskManager taskManager) {
        this.workloadGroupService = workloadGroupService;
        this.taskManager = taskManager;
    }

    @Override
    public boolean isActive() {
        return workloadGroupService.isThrottlingActive();
    }

    /** Applies to searches and scroll pages in a group that configures throttling. */
    @Override
    public boolean appliesTo(WorkloadGroupTask task, ActionRequest request) {
        return workloadGroupService.configuresThrottling(task.getWorkloadGroupId());
    }

    @Override
    public void admit(WorkloadGroupTask task, ActionRequest request, ActionListener<Releasable> listener) {
        // acquireThrottlePermit delivers null when it charged nothing; pass NOOP_PERMIT on instead.
        final ActionListener<Releasable> permitListener = ActionListener.delegateFailure(
            listener,
            (l, permit) -> l.onResponse(permit == null ? NOOP_PERMIT : permit)
        );
        // A scroll page is never a nested search, so it never inherits a parent's charge.
        final BooleanSupplier parentAlreadyCounted = request instanceof SearchScrollRequest
            ? () -> false
            : () -> parentAlreadyCounted(task);
        workloadGroupService.acquireThrottlePermit(task, parentAlreadyCounted, permitListener);
    }

    /**
     * Whether this request's parent task is already counted against a throttle bucket, so admission charges it
     * nothing (see {@link WorkloadGroupService#acquireThrottlePermit}). A nested coordinator search issued during rewrite
     * or collapse expansion would otherwise make the request compete with itself. A rewrite search is parented directly
     * on the counted search. A collapse expansion runs through an internal {@code _msearch}, so an {@code _msearch} parent
     * is skipped and its own parent checked. A user's {@code _msearch} has no counted parent, so each of its sub-searches
     * is still charged, as intended. Remote parents are skipped (see {@link TaskManager#getLocalTask(TaskId)}).
     */
    private boolean parentAlreadyCounted(final Task task) {
        Task parent = taskManager.getLocalTask(task.getParentTaskId());
        if (parent != null && MultiSearchAction.NAME.equals(parent.getAction())) {
            parent = taskManager.getLocalTask(parent.getParentTaskId());
        }
        return parent instanceof WorkloadGroupTask counted && counted.isThrottleCounted();
    }
}
