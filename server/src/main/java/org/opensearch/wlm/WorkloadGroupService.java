/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.wlm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.ResourceNotFoundException;
import org.opensearch.action.search.SearchExecutionGate;
import org.opensearch.action.search.SearchScrollAction;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterStateListener;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.WorkloadGroup;
import org.opensearch.cluster.metadata.WorkloadGroupMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.monitor.jvm.JvmStats;
import org.opensearch.monitor.process.ProcessProbe;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers.NodeDuressTracker;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.cancellation.WorkloadGroupTaskCancellationService;
import org.opensearch.wlm.stats.WorkloadGroupState;
import org.opensearch.wlm.stats.WorkloadGroupStats;
import org.opensearch.wlm.stats.WorkloadGroupStats.WorkloadGroupStatsHolder;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.opensearch.wlm.tracker.WorkloadGroupResourceUsageTrackerService.TRACKED_RESOURCES;

/**
 * As of now this is a stub and main implementation PR will be raised soon.Coming PR will collate these changes with core WorkloadGroupService changes
 * @opensearch.experimental
 */
public class WorkloadGroupService extends AbstractLifecycleComponent
    implements
        ClusterStateListener,
        TaskResourceTrackingService.TaskCompletionListener {

    private static final Logger logger = LogManager.getLogger(WorkloadGroupService.class);

    /**
     * Separator between the segments of a throttle bucket key,
     * {@code <workload_group_id><delimiter><dimension><delimiter><dimension_value>}. Safe as a separator because no
     * segment can contain it: the id is a base64 UUID, the dimension is the internal group scope or one of
     * {@link WorkloadGroupThrottleSettings#ALLOWED_BY_VALUES}, and only the trailing segment is caller-supplied.
     */
    static final String BUCKET_KEY_DELIMITER = ":";

    // Why the shared tier cannot admit the requests retained in a group's buckets (see sharedTierRefusal), which the
    // node tier logs when it releases them.
    private static final String NO_ELIGIBLE_OWNER = "no node can own its shared_limit bucket";
    private static final String OWNER_PREDATES_QUEUEING = "a node that can own shared_limit buckets is on a version before "
        + WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION;

    /**
     * The workload group id, which is the bucket key's first segment. Group ids are base64 UUIDs, so they never contain
     * the delimiter. The key is built in {@link #resolveThrottlePlan}.
     */
    static String groupIdOf(String bucketKey) {
        final int idx = bucketKey.indexOf(BUCKET_KEY_DELIMITER);
        return idx < 0 ? bucketKey : bucketKey.substring(0, idx);
    }

    private final WorkloadGroupTaskCancellationService taskCancellationService;
    private volatile Scheduler.Cancellable scheduledFuture;
    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final WorkloadManagementSettings workloadManagementSettings;
    private Set<WorkloadGroup> activeWorkloadGroups;
    private final Set<WorkloadGroup> deletedWorkloadGroups;
    private final NodeDuressTrackers nodeDuressTrackers;
    private final WorkloadGroupsStateAccessor workloadGroupsStateAccessor;
    private volatile WorkloadGroupSharedThrottleService sharedThrottleService;
    // Whether any workload group in the applied cluster state configures throttling; see isThrottlingActive.
    private volatile boolean throttlingConfigured;
    // Each workload group's queue.size_per_bucket in the applied cluster state, with the queue settings it was read from. Read
    // when the cluster state changes rather than on every admission (see queueSizePerBucket(WorkloadGroup)).
    private volatile Map<String, QueueSize> queueSizePerBucketByGroup;
    // Whether the applied cluster state has any workload group; see isResourceLimitCheckActive.
    private volatile boolean hasWorkloadGroups;
    // Node-local permits per throttle bucket, and this coordinator's request queues, where a search either tier refused
    // waits. The shared tier retains its requests in the same queues (see setSharedThrottleService).
    private final WorkloadGroupNodeThrottleService nodeThrottleService;

    public WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor
    ) {

        this(
            taskCancellationService,
            clusterService,
            threadPool,
            workloadManagementSettings,
            new NodeDuressTrackers(
                Map.of(
                    ResourceType.CPU,
                    new NodeDuressTracker(
                        () -> workloadManagementSettings.getNodeLevelCpuCancellationThreshold() < ProcessProbe.getInstance()
                            .getProcessCpuPercent() / 100.0,
                        workloadManagementSettings::getDuressStreak
                    ),
                    ResourceType.MEMORY,
                    new NodeDuressTracker(
                        () -> workloadManagementSettings.getNodeLevelMemoryCancellationThreshold() <= JvmStats.jvmStats()
                            .getMem()
                            .getHeapUsedPercent() / 100.0,
                        workloadManagementSettings::getDuressStreak
                    )
                )
            ),
            workloadGroupsStateAccessor,
            new HashSet<>(),
            new HashSet<>()
        );
    }

    public WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        NodeDuressTrackers nodeDuressTrackers,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor,
        Set<WorkloadGroup> activeWorkloadGroups,
        Set<WorkloadGroup> deletedWorkloadGroups
    ) {
        this(
            taskCancellationService,
            clusterService,
            threadPool,
            workloadManagementSettings,
            nodeDuressTrackers,
            workloadGroupsStateAccessor,
            activeWorkloadGroups,
            deletedWorkloadGroups,
            new WorkloadGroupQueueService(threadPool, workloadGroupsStateAccessor)
        );
    }

    WorkloadGroupService(
        WorkloadGroupTaskCancellationService taskCancellationService,
        ClusterService clusterService,
        ThreadPool threadPool,
        WorkloadManagementSettings workloadManagementSettings,
        NodeDuressTrackers nodeDuressTrackers,
        WorkloadGroupsStateAccessor workloadGroupsStateAccessor,
        Set<WorkloadGroup> activeWorkloadGroups,
        Set<WorkloadGroup> deletedWorkloadGroups,
        WorkloadGroupQueueService queueService
    ) {
        this.taskCancellationService = taskCancellationService;
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.workloadManagementSettings = workloadManagementSettings;
        this.nodeDuressTrackers = nodeDuressTrackers;
        this.activeWorkloadGroups = activeWorkloadGroups;
        this.throttlingConfigured = anyGroupConfiguresThrottling(activeWorkloadGroups);
        this.queueSizePerBucketByGroup = queueSizesByGroup(activeWorkloadGroups);
        this.hasWorkloadGroups = activeWorkloadGroups.isEmpty() == false;
        this.deletedWorkloadGroups = deletedWorkloadGroups;
        this.workloadGroupsStateAccessor = workloadGroupsStateAccessor;
        this.nodeThrottleService = new WorkloadGroupNodeThrottleService(
            threadPool,
            queueService,
            this::getWorkloadGroupById,
            this::sharedTierRefusal
        );
        activeWorkloadGroups.forEach(workloadGroup -> this.workloadGroupsStateAccessor.addNewWorkloadGroup(workloadGroup.get_id()));
        this.workloadGroupsStateAccessor.addNewWorkloadGroup(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get());
        this.clusterService.addListener(this);
    }

    /**
     * run at regular interval
     */
    void doRun() {
        final WlmMode wlmMode = workloadManagementSettings.getWlmMode();
        if (wlmMode != WlmMode.ENABLED) {
            nodeThrottleService.releaseQueuedRequestsWhileNotEnabled();
            if (wlmMode == WlmMode.DISABLED) {
                return;
            }
        }
        taskCancellationService.cancelTasks(nodeDuressTrackers::isNodeInDuress, activeWorkloadGroups, deletedWorkloadGroups);
        taskCancellationService.pruneDeletedWorkloadGroups(deletedWorkloadGroups);
        // Queue backstop. Fills slots a node_limit increase added, recovers a missed hand-off, and releases the buckets the
        // live config no longer queues in.
        nodeThrottleService.sweep();
    }

    /**
     * {@link AbstractLifecycleComponent} lifecycle method
     */
    @Override
    protected void doStart() {
        scheduledFuture = threadPool.scheduleWithFixedDelay(() -> {
            try {
                doRun();
            } catch (Exception e) {
                logger.debug("Exception occurred in Workload Group service", e);
            }
        }, this.workloadManagementSettings.getWorkloadGroupServiceRunInterval(), ThreadPool.Names.GENERIC);
    }

    @Override
    protected void doStop() {
        if (scheduledFuture != null) {
            scheduledFuture.cancel();
        }
    }

    @Override
    protected void doClose() throws IOException {}

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        // Everything below derives from workload group metadata, so skip the cluster state changes that leave it alone.
        if (event.changedCustomMetadataSet().contains(WorkloadGroupMetadata.TYPE) == false) {
            return;
        }
        // Retrieve the current and previous cluster states
        Metadata previousMetadata = event.previousState().metadata();
        Metadata currentMetadata = event.state().metadata();

        // Extract the workload groups from both the current and previous cluster states
        Map<String, WorkloadGroup> previousWorkloadGroups = previousMetadata.workloadGroups();
        Map<String, WorkloadGroup> currentWorkloadGroups = currentMetadata.workloadGroups();
        Set<String> changedGroupIds = new HashSet<>();

        // Detect new workload groups added in the current cluster state
        for (String workloadGroupName : currentWorkloadGroups.keySet()) {
            if (!previousWorkloadGroups.containsKey(workloadGroupName)) {
                // New workload group detected
                WorkloadGroup newWorkloadGroup = currentWorkloadGroups.get(workloadGroupName);
                // Perform any necessary actions with the new workload group
                workloadGroupsStateAccessor.addNewWorkloadGroup(newWorkloadGroup.get_id());
            }
        }

        // Detect workload groups deleted in the current cluster state
        for (String workloadGroupName : previousWorkloadGroups.keySet()) {
            if (!currentWorkloadGroups.containsKey(workloadGroupName)) {
                // Workload group deleted
                WorkloadGroup deletedWorkloadGroup = previousWorkloadGroups.get(workloadGroupName);
                // Perform any necessary actions with the deleted workload group
                this.deletedWorkloadGroups.add(deletedWorkloadGroup);
                workloadGroupsStateAccessor.removeWorkloadGroup(deletedWorkloadGroup.get_id());
            }
            if (Objects.equals(previousWorkloadGroups.get(workloadGroupName), currentWorkloadGroups.get(workloadGroupName)) == false) {
                changedGroupIds.add(workloadGroupName);
            }
        }
        this.activeWorkloadGroups = new HashSet<>(currentMetadata.workloadGroups().values());
        this.throttlingConfigured = anyGroupConfiguresThrottling(currentWorkloadGroups.values());
        this.queueSizePerBucketByGroup = queueSizesByGroup(currentWorkloadGroups.values());
        this.hasWorkloadGroups = activeWorkloadGroups.isEmpty() == false;
        nodeThrottleService.sweepGroupsAsync(changedGroupIds);
    }

    private static boolean anyGroupConfiguresThrottling(Iterable<WorkloadGroup> workloadGroups) {
        for (WorkloadGroup workloadGroup : workloadGroups) {
            Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
            if (throttling != null && throttling.isEmpty() == false) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether any request can currently be throttled: WLM is {@link WlmMode#ENABLED} and some workload group configures
     * throttling. Backs {@link ThrottleAdmissionPolicy#isActive()}, so searches skip the throttle while no group configures
     * one. Like every admission input, a group's throttling takes effect once its cluster state is applied on this node.
     */
    public boolean isThrottlingActive() {
        return throttlingConfigured && workloadManagementSettings.getWlmMode() == WlmMode.ENABLED;
    }

    /**
     * Whether a search may be rejected on resource limits ({@link #rejectIfNeeded}): WLM is {@link WlmMode#ENABLED} and some
     * workload group exists. Backs {@link ResourceLimitAdmissionPolicy#isActive()}.
     */
    public boolean isResourceLimitCheckActive() {
        return hasWorkloadGroups && workloadManagementSettings.getWlmMode() == WlmMode.ENABLED;
    }

    /**
     * updates the failure stats for the workload group
     *
     * @param workloadGroupId workload group identifier
     */
    public void incrementFailuresFor(final String workloadGroupId) {
        WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId);
        // This can happen if the request failed for a deleted workload group
        // or new workloadGroup is being created and has not been acknowledged yet
        if (workloadGroupState == null) {
            return;
        }
        workloadGroupState.failures.inc();
    }

    /**
     * @return node level workload group stats
     */
    public WorkloadGroupStats nodeStats(Set<String> workloadGroupIds, Boolean requestedBreached) {
        final Map<String, WorkloadGroupStatsHolder> statsHolderMap = new HashMap<>();
        Map<String, WorkloadGroupState> existingStateMap = workloadGroupsStateAccessor.getWorkloadGroupStateMap();
        if (!workloadGroupIds.contains("_all")) {
            for (String id : workloadGroupIds) {
                if (!existingStateMap.containsKey(id)) {
                    throw new ResourceNotFoundException("WorkloadGroup with id " + id + " does not exist");
                }
            }
        }
        if (existingStateMap != null) {
            existingStateMap.forEach((workloadGroupId, currentState) -> {
                boolean shouldInclude = workloadGroupIds.contains("_all") || workloadGroupIds.contains(workloadGroupId);
                if (shouldInclude) {
                    if (requestedBreached == null || requestedBreached == resourceLimitBreached(workloadGroupId, currentState)) {
                        long queueCurrent = nodeThrottleService.waitingDepth(workloadGroupId);
                        statsHolderMap.put(workloadGroupId, WorkloadGroupStatsHolder.from(currentState, queueCurrent));
                    }
                }
            });
        }
        return new WorkloadGroupStats(statsHolderMap);
    }

    /**
     * @return if the WorkloadGroup breaches any resource limit based on the LastRecordedUsage
     */
    public boolean resourceLimitBreached(String id, WorkloadGroupState currentState) {
        WorkloadGroup workloadGroup = clusterService.state().metadata().workloadGroups().get(id);
        if (workloadGroup == null) {
            throw new ResourceNotFoundException("WorkloadGroup with id " + id + " does not exist");
        }

        for (ResourceType resourceType : TRACKED_RESOURCES) {
            if (workloadGroup.getResourceLimits().containsKey(resourceType)) {
                final double threshold = getNormalisedRejectionThreshold(workloadGroup.getResourceLimits().get(resourceType), resourceType);
                final double lastRecordedUsage = currentState.getResourceState().get(resourceType).getLastRecordedUsage();
                if (threshold < lastRecordedUsage) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * @param workloadGroupId workload group identifier
     */
    public void rejectIfNeeded(String workloadGroupId) {
        if (workloadManagementSettings.getWlmMode() != WlmMode.ENABLED) {
            return;
        }

        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) return;
        WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId);

        // This can happen if the request failed for a deleted workload group
        // or new workloadGroup is being created and has not been acknowledged yet or invalid workload group id
        if (workloadGroupState == null) {
            return;
        }

        // Rejections do not happen for MONITOR mode and only happen for SOFT mode when the node is in duress.
        Optional<WorkloadGroup> optionalWorkloadGroup = activeWorkloadGroups.stream()
            .filter(x -> x.get_id().equals(workloadGroupId))
            .findFirst();

        if (optionalWorkloadGroup.isPresent()) {
            MutableWorkloadGroupFragment.ResiliencyMode resiliencyMode = optionalWorkloadGroup.get().getResiliencyMode();
            if (resiliencyMode == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR
                || (resiliencyMode == MutableWorkloadGroupFragment.ResiliencyMode.SOFT && !nodeDuressTrackers.isNodeInDuress())) {
                return;
            }
        }

        optionalWorkloadGroup.ifPresent(workloadGroup -> {
            boolean reject = false;
            final StringBuilder reason = new StringBuilder();
            for (ResourceType resourceType : TRACKED_RESOURCES) {
                if (workloadGroup.getResourceLimits().containsKey(resourceType)) {
                    final double threshold = getNormalisedRejectionThreshold(
                        workloadGroup.getResourceLimits().get(resourceType),
                        resourceType
                    );
                    final double lastRecordedUsage = workloadGroupState.getResourceState().get(resourceType).getLastRecordedUsage();
                    if (threshold < lastRecordedUsage) {
                        reject = true;
                        reason.append(resourceType)
                            .append(" limit is breaching for workload group ")
                            .append(workloadGroup.get_id())
                            .append(", ")
                            .append(threshold)
                            .append(" < ")
                            .append(lastRecordedUsage)
                            .append(", wlm mode is ")
                            .append(workloadGroup.getResiliencyMode())
                            .append(". ");
                        workloadGroupState.getResourceState().get(resourceType).rejections.inc();
                        // should not double count even if both the resource limits are breaching
                        break;
                    }
                }
            }
            if (reject) {
                workloadGroupState.totalRejections.inc();
                throw new OpenSearchRejectedExecutionException(
                    "WorkloadGroup " + workloadGroupId + " is already contended. " + reason.toString()
                );
            }
        });
    }

    /**
     * Late-binds the cluster-level ({@code shared_limit}) tier, which needs the transport service built after this one.
     * It also gives the shared tier this node's request queues and the node tier's settle step, so a request the shared
     * tier refuses can wait in the queues, and a grant the bucket's owner pushes admits a retained request (see
     * {@link WorkloadGroupSharedThrottleService#acquireOrPark}).
     */
    public void setSharedThrottleService(WorkloadGroupSharedThrottleService sharedThrottleService) {
        sharedThrottleService.setQueueService(nodeThrottleService.queueService(), nodeThrottleService::settle);
        this.sharedThrottleService = sharedThrottleService;
    }

    /**
     * Whether the search task {@code taskId}, coordinated by this node, is parked in workload group
     * {@code workloadGroupId}'s request queue waiting for a throttle permit. Only a request that was refused a permit
     * and fit the queue counts, not one whose shared-tier acquire the owner has not answered yet. A point-in-time
     * answer that a racing admission or cancellation can change at once. For monitoring callers such as Query Insights
     * live queries.
     *
     * @param workloadGroupId the task's workload group id
     * @param taskId the coordinator-local search task id
     * @return {@code true} if the task is queued, {@code false} otherwise
     */
    @InternalApi
    public boolean isQueued(String workloadGroupId, long taskId) {
        return workloadGroupId != null && nodeThrottleService.isQueued(workloadGroupId, taskId);
    }

    /**
     * Admits a search against the node-local allowance ({@code node_limit}), then the shared allowance
     * ({@code shared_limit}, a cluster-wide overflow pool on top of every node's local allowance) if the local bucket is
     * full. While no node can own a shared bucket ({@link WorkloadGroupSharedThrottleService#hasEligibleOwner}),
     * {@code shared_limit} is treated as unset. Only shared admission and a queued request complete asynchronously. A
     * counted parent exempts nested searches at both tiers.
     * MONITOR records would-be throttling without rejecting. SOFT and ENFORCED reject at the effective limit, unless
     * the group's {@code queue.size_per_bucket} lets the request wait for a permit instead (see
     * {@link #parkOrRejectNodeTierBreach} and {@link WorkloadGroupSharedThrottleService#acquireOrPark}). Retained
     * requests come first. While its bucket retains requests, a request first gives any free node permits to them,
     * oldest first, so after a {@code node_limit} increase a new request waits behind them. On the shared tier, the
     * bucket's owner first offers its free slots, round-robin, to the coordinators registered as waiting for the
     * bucket, and grants a new acquire only if more slots are free than coordinators wait. So a new request waits
     * behind the coordinators already registered with the owner, except that slots beyond one per waiting coordinator
     * can go to new requests while the waiters' grants catch up (see
     * {@link WorkloadGroupSharedThrottleService#handleAcquire}). Search actions reach this through
     * {@link ThrottleAdmissionPolicy}, and {@link SearchExecutionGate#execute} releases the permit.
     *
     * @param task the search task to mark as counted when admitted against a throttle
     * @param parentAlreadyCounted supplies whether this task inherits an existing throttle charge
     * @param listener receives a permit to release on completion, {@code null} when no permit is needed, a 429, or a
     *                 {@link org.opensearch.core.tasks.TaskCancelledException} if the task is cancelled while queued
     */
    public void acquireThrottlePermit(WorkloadGroupTask task, BooleanSupplier parentAlreadyCounted, ActionListener<Releasable> listener) {
        final ThrottlePlan plan;
        try {
            plan = resolveThrottlePlan(task.getWorkloadGroupId(), task.getThrottlePrincipal());
        } catch (Exception e) {
            logger.debug(() -> "Skipping throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error", e);
            listener.onResponse(null);
            return;
        }
        if (plan == null) {
            listener.onResponse(null);
            return;
        }
        final boolean inherited;
        try {
            inherited = parentAlreadyCounted.getAsBoolean();
        } catch (Exception e) {
            logger.debug(() -> "Skipping throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error", e);
            listener.onResponse(null);
            return;
        }
        if (inherited) {
            task.setThrottleCounted(true);
            listener.onResponse(null);
            return;
        }

        if (plan.nodeLimit() > 0) {
            final String groupId = plan.workloadGroup().get_id();
            final Releasable localPermit;
            try {
                localPermit = nodeThrottleService.tryAcquire(groupId, plan.bucketKey(), plan.nodeLimit());
            } catch (Exception e) {
                logger.debug(
                    () -> "Skipping node-level throttle for workload group [" + task.getWorkloadGroupId() + "] due to an error",
                    e
                );
                listener.onResponse(null);
                return;
            }
            if (localPermit != null) {
                task.setThrottleCounted(true);
                listener.onResponse(localPermit);
                return;
            }
        }

        if (plan.sharedLimit() < 1) {
            // No shared tier to try (or a shared_limit no node can own) and the local allowance is exhausted. Park the
            // request until a node permit frees, if the group queues and has room, else reject (or observe, in MONITOR).
            parkOrRejectNodeTierBreach(plan, task, listener);
            return;
        }
        WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        if (sharedService == null) {
            // Defensive, since only test-built instances lack it. Fail closed like any unanswerable shared acquire, even if
            // the group queues, because without the shared service no registration or grant could ever wake a parked request.
            deliverThrottleBreach(plan, true, false, task, listener);
            return;
        }
        // A request that may not park (see mayPark), or one while a node that can own shared buckets predates shared-tier
        // queueing, takes the unqueued path. Otherwise the shared tier retains the request and parks it on a refusal. It calls
        // back here for the queue size that applies when a refused request is about to wait, and for the breach of a request
        // that cannot wait.
        if (mayPark(plan, task) && isSharedTierQueueingSupported()) {
            sharedService.acquireOrPark(
                plan.workloadGroup().get_id(),
                plan.bucketKey(),
                plan.sharedLimit(),
                task,
                () -> queueSizePerBucketWhenWaiting(plan),
                listener,
                (sharedUnavailable, queueFull) -> deliverThrottleBreach(plan, sharedUnavailable, queueFull, task, listener)
            );
            return;
        }
        acquireSharedPermitUnqueued(plan, task, sharedService, listener);
    }

    // Shared-tier queueing needs every node that can own a shared bucket on WorkloadGroupQueueSettings.MIN_SUPPORTED_VERSION
    // or later, which the shared tier reads from its owner ring (see WorkloadGroupSharedThrottleService#ownersSupportQueueing).
    // An older owner ignores wants_queue and has no REGISTER_WAITER handler, so it would never push a grant to a parked
    // request. While such a node is in the cluster, a shared-tier denial is therefore a 429, as without queueing, and a
    // request already waiting in a bucket only the shared tier could admit is released (see sharedTierRefusal). Node-tier
    // queueing is local and unaffected.
    private boolean isSharedTierQueueingSupported() {
        final WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        return sharedService != null && sharedService.ownersSupportQueueing();
    }

    // Why the shared tier cannot admit retained requests at the moment, or null if it can admit those of a group with a
    // positive shared_limit. It refuses while no node can own a shared bucket, since admission then treats shared_limit as
    // unset (see effectiveSharedLimit), and while shared-tier queueing is not supported (see isSharedTierQueueingSupported),
    // which reads the same owner ring. Without a shared service, which only an instance built for a test lacks, this node
    // can ask no owner, so it refuses as for an empty ring. The node tier reads it to decide whether a request can still wait
    // in its bucket, and to say why it releases the ones that cannot (see WorkloadGroupNodeThrottleService#canWaitIn).
    @Nullable
    private String sharedTierRefusal() {
        final WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        if (sharedService == null || sharedService.hasEligibleOwner() == false) {
            return NO_ELIGIBLE_OWNER;
        }
        return sharedService.ownersSupportQueueing() ? null : OWNER_PREDATES_QUEUEING;
    }

    // The queue.size_per_bucket that applies when a request the shared tier refused is about to wait. While requests can
    // still wait in the bucket (see WorkloadGroupNodeThrottleService#canWaitIn), that is the live size, so a size change made
    // while the acquire was in flight applies to the request, and a live size of 0 means it does not wait. Otherwise the
    // plan's size applies. The request then waits, and the settle that follows releases it untracked, as the sweep releases
    // every request of a bucket where requests can no longer wait.
    private int queueSizePerBucketWhenWaiting(ThrottlePlan plan) {
        final WorkloadGroup liveGroup = getWorkloadGroupById(plan.workloadGroup().get_id());
        if (nodeThrottleService.canWaitIn(liveGroup, plan.bucketKey()) == false) {
            return plan.queueSizePerBucket();
        }
        return queueSizePerBucket(liveGroup);
    }

    // Shared-tier admission for a request that may not wait in its group's queue. A grant admits it, while a denial or an
    // acquire the shared tier could not answer rejects it, or observes it in MONITOR.
    private void acquireSharedPermitUnqueued(
        ThrottlePlan plan,
        WorkloadGroupTask task,
        WorkloadGroupSharedThrottleService sharedService,
        ActionListener<Releasable> listener
    ) {
        final boolean monitor = isMonitor(plan);
        // MONITOR proceeds on every outcome, so the shared tier never delivers a search-pool rejection for it.
        sharedService.acquireAsync(plan.bucketKey(), plan.sharedLimit(), task.getId(), monitor, ActionListener.wrap(permit -> {
            task.setThrottleCounted(true);
            listener.onResponse(permit);
        }, e -> {
            if (WorkloadGroupSharedThrottleService.isDenial(e)) {
                deliverThrottleBreach(plan, false, false, task, listener);
            } else if (e instanceof OpenSearchRejectedExecutionException && monitor == false) {
                // The search pool rejected the hand-off, which already released the permit. That is a real 429, not a
                // throttle breach.
                listener.onFailure(e);
            } else {
                // The shared tier could not answer, and this path cannot park the request. Fail closed so shared_limit is
                // never silently exceeded (MONITOR admits).
                if (WorkloadGroupSharedThrottleService.isUnavailable(e) == false) {
                    logger.debug(() -> "Shared throttle for workload group [" + task.getWorkloadGroupId() + "] failed", e);
                }
                deliverThrottleBreach(plan, true, false, task, listener);
            }
        }));
    }

    private void deliverThrottleBreach(
        ThrottlePlan plan,
        boolean sharedUnavailable,
        boolean queueFull,
        WorkloadGroupTask task,
        ActionListener<Releasable> listener
    ) {
        try {
            onThrottleBreach(plan, sharedUnavailable, queueFull, task);
        } catch (OpenSearchRejectedExecutionException e) {
            listener.onFailure(e);
            return;
        }
        listener.onResponse(null);
    }

    // Parks a node-tier breach if the group queues and has room, else delivers the breach (the queue-full wording if the
    // group queues but had no room). MONITOR and scroll pages never park (see mayPark).
    private void parkOrRejectNodeTierBreach(ThrottlePlan plan, WorkloadGroupTask task, ActionListener<Releasable> listener) {
        final String groupId = plan.workloadGroup().get_id();
        if (mayPark(plan, task) == false) {
            deliverThrottleBreach(plan, false, false, task, listener);
            return;
        }
        if (nodeThrottleService.park(groupId, plan.bucketKey(), task, plan.queueSizePerBucket(), listener) == false) {
            // Queueing is enabled (checked above), so a refusal means the bucket or group queue is full.
            deliverThrottleBreach(plan, false, true, task, listener);
        }
    }

    // Whether a request that a tier refuses may wait in the group's queue rather than get the 429 at once. The group must
    // queue, and MONITOR never parks. A scroll page is not queued either, at either tier. It is not cancelled when its client
    // disconnects, so a page that waited past the client's timeout would still run later and consume the page the client
    // retries for.
    private static boolean mayPark(ThrottlePlan plan, WorkloadGroupTask task) {
        return plan.queueSizePerBucket() > 0 && isMonitor(plan) == false && SearchScrollAction.NAME.equals(task.getAction()) == false;
    }

    private static boolean isMonitor(ThrottlePlan plan) {
        return plan.workloadGroup().getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR;
    }

    // queueFull: the group queues, but its queue had no room for this request (never true in MONITOR, which never parks).
    private void onThrottleBreach(ThrottlePlan plan, boolean sharedUnavailable, boolean queueFull, WorkloadGroupTask task) {
        if (plan.workloadGroup().getResiliencyMode() == MutableWorkloadGroupFragment.ResiliencyMode.MONITOR) {
            if (logger.isDebugEnabled()) {
                logger.debug("Request would be throttled (monitor mode, not rejected): {}.", throttleDescription(plan, sharedUnavailable));
            }
            recordThrottleStat(plan.workloadGroup().get_id(), true);
            task.setThrottleCounted(true);
            return;
        }
        recordThrottleStat(plan.workloadGroup().get_id(), false);
        final String queueSuffix = queueFull ? ", and its request queue is full" : "";
        throw new OpenSearchRejectedExecutionException(
            "Request throttled: " + throttleDescription(plan, sharedUnavailable) + queueSuffix + "."
        );
    }

    private static String throttleDescription(ThrottlePlan plan, boolean sharedUnavailable) {
        String target = "workload group [" + plan.workloadGroup().getName() + "]";
        if (WorkloadGroupThrottleSettings.GROUP_SCOPE.equals(plan.by()) == false) {
            target += " for " + plan.by() + " [" + plan.byValue() + "]";
        }
        // A breach means every configured tier is exhausted, so name each one; an unavailable shared tier was not checked.
        if (sharedUnavailable) {
            String sharedUnchecked = "could not check its shared limit of "
                + plan.sharedLimit()
                + " concurrent requests (cluster-wide throttle unavailable)";
            return plan.nodeLimit() > 0
                ? target + " reached its per-node limit of " + plan.nodeLimit() + " concurrent requests and " + sharedUnchecked
                : target + " " + sharedUnchecked;
        } else if (plan.nodeLimit() > 0 && plan.sharedLimit() > 0) {
            return target
                + " reached its per-node limit of "
                + plan.nodeLimit()
                + " and shared limit of "
                + plan.sharedLimit()
                + " concurrent requests";
        } else if (plan.nodeLimit() > 0) {
            return target + " reached its per-node limit of " + plan.nodeLimit() + " concurrent requests";
        }
        return target + " reached its shared limit of " + plan.sharedLimit() + " concurrent requests";
    }

    private ThrottlePlan resolveThrottlePlan(String workloadGroupId, String principal) {
        if (workloadManagementSettings.getWlmMode() != WlmMode.ENABLED) {
            return null;
        }
        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) {
            return null;
        }
        WorkloadGroup workloadGroup = getWorkloadGroupById(workloadGroupId);
        if (workloadGroup == null) {
            return null;
        }
        Settings throttling = workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        if (throttling == null || throttling.isEmpty()) {
            return null;
        }
        int nodeLimit = WorkloadGroupThrottleSettings.NODE_LIMIT.get(throttling);
        int sharedLimit = effectiveSharedLimit(WorkloadGroupThrottleSettings.SHARED_LIMIT.get(throttling));
        if (nodeLimit < 1 && sharedLimit < 1) {
            return null;
        }
        String by = WorkloadGroupThrottleSettings.getEffectiveBy(throttling);
        String byValue = resolveThrottleByValue(by, principal);
        if (byValue == null) {
            return null;
        }
        String bucketKey = workloadGroupId + BUCKET_KEY_DELIMITER + by + BUCKET_KEY_DELIMITER + byValue;
        int queueSizePerBucket = queueSizePerBucket(workloadGroup);
        return new ThrottlePlan(workloadGroup, bucketKey, by, byValue, nodeLimit, sharedLimit, queueSizePerBucket);
    }

    // The shared_limit that admission applies. With no eligible owner no node counts it, so it is treated as unset and
    // node_limit alone decides. A retained request uses the same rule to tell whether the shared tier can still admit
    // it (see sharedTierRefusal).
    private int effectiveSharedLimit(int sharedLimit) {
        final WorkloadGroupSharedThrottleService sharedService = sharedThrottleService;
        if (sharedLimit >= 1 && sharedService != null && sharedService.hasEligibleOwner() == false) {
            return WorkloadGroupThrottleSettings.UNSET_LIMIT;
        }
        return sharedLimit;
    }

    // The cached size if it was read from the same queue settings as this group's, else this group's own size. The cache is
    // written by the listener, so for a moment after a change it can still hold the old settings, and a plan must not pair
    // the new config with the old size. Settings equality, not identity, keeps the cache valid when a full cluster state
    // re-creates an unchanged group.
    private int queueSizePerBucket(WorkloadGroup workloadGroup) {
        final Settings queue = workloadGroup.getMutableWorkloadGroupFragment().getQueue();
        final QueueSize cached = queueSizePerBucketByGroup.get(workloadGroup.get_id());
        if (cached != null && Objects.equals(cached.queue(), queue)) {
            return cached.sizePerBucket();
        }
        return queueSizePerBucket(queue);
    }

    private static Map<String, QueueSize> queueSizesByGroup(Iterable<WorkloadGroup> workloadGroups) {
        Map<String, QueueSize> sizes = new HashMap<>();
        for (WorkloadGroup workloadGroup : workloadGroups) {
            final Settings queue = workloadGroup.getMutableWorkloadGroupFragment().getQueue();
            sizes.put(workloadGroup.get_id(), new QueueSize(queue, queueSizePerBucket(queue)));
        }
        return sizes;
    }

    private record QueueSize(Settings queue, int sizePerBucket) {
    }

    // queue.size_per_bucket, or 0 (queueing disabled, reject immediately) when unset or unreadable. A config this node
    // considers invalid was accepted leniently on deserialization, and it must disable queueing, not throttling.
    private static int queueSizePerBucket(Settings queue) {
        if (queue == null || queue.isEmpty()) {
            return 0;
        }
        try {
            WorkloadGroupQueueSettings.validate(queue);
            return WorkloadGroupQueueSettings.SIZE_PER_BUCKET.get(queue);
        } catch (IllegalArgumentException e) {
            return 0;
        }
    }

    private record ThrottlePlan(WorkloadGroup workloadGroup, String bucketKey, String by, String byValue, int nodeLimit, int sharedLimit,
        int queueSizePerBucket) {
    }

    /**
     * Bumps {@code total_would_throttle} ({@code wouldThrottleOnly == true}, MONITOR observed) or {@code total_throttled}
     * (actual rejection). Swallows stats failures so they can't mask the request's outcome, and uses the raw state map so a
     * not-yet-registered group isn't misattributed to DEFAULT.
     */
    private void recordThrottleStat(String workloadGroupId, boolean wouldThrottleOnly) {
        try {
            WorkloadGroupState workloadGroupState = workloadGroupsStateAccessor.getWorkloadGroupStateMap().get(workloadGroupId);
            if (workloadGroupState != null) {
                if (wouldThrottleOnly) {
                    workloadGroupState.totalWouldThrottle.inc();
                } else {
                    workloadGroupState.totalThrottled.inc();
                }
            }
        } catch (Exception statsException) {
            logger.warn("Failed to record throttle stat for workload group [" + workloadGroupId + "]", statsException);
        }
    }

    /**
     * Resolves the bucket key value: {@link WorkloadGroupThrottleSettings#GROUP_SCOPE} for whole-group throttling, else the
     * principal's {@code username}/{@code role} value. When a principal carries several values for the subfield (a user in
     * many roles), the lexicographically smallest is chosen so the same caller lands in a stable bucket.
     *
     * @return the bucket dimension value, or {@code null} to fail open when the principal has no usable value
     */
    private String resolveThrottleByValue(String by, String principal) {
        if (WorkloadGroupThrottleSettings.GROUP_SCOPE.equals(by)) {
            return WorkloadGroupThrottleSettings.GROUP_SCOPE;
        }
        if (principal == null || principal.isEmpty()) {
            return null;
        }
        // Trim the token, not the value: trimming past the delimiter would fold "username|alice " into alice's bucket.
        String subfieldPrefix = by + WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_SUBFIELD_DELIMITER;
        String selected = null;
        for (String token : principal.split(WorkloadGroupTask.WORKLOAD_GROUP_PRINCIPAL_VALUE_DELIMITER)) {
            String trimmed = token.trim();
            if (trimmed.startsWith(subfieldPrefix)) {
                String value = trimmed.substring(subfieldPrefix.length());
                if (value.isEmpty() == false && (selected == null || value.compareTo(selected) < 0)) {
                    selected = value;
                }
            }
        }
        return selected;
    }

    private double getNormalisedRejectionThreshold(double limit, ResourceType resourceType) {
        if (resourceType == ResourceType.CPU) {
            return limit * workloadManagementSettings.getNodeLevelCpuRejectionThreshold();
        } else if (resourceType == ResourceType.MEMORY) {
            return limit * workloadManagementSettings.getNodeLevelMemoryRejectionThreshold();
        }
        throw new IllegalArgumentException(resourceType + " is not supported in WLM yet");
    }

    public Set<WorkloadGroup> getActiveWorkloadGroups() {
        return activeWorkloadGroups;
    }

    // Package-private so tests can set a group's recorded usage.
    WorkloadGroupsStateAccessor getWorkloadGroupsStateAccessor() {
        return workloadGroupsStateAccessor;
    }

    /**
     * Returns the workload group with the given ID, or null if not found.
     * @param workloadGroupId the workload group identifier
     * @return the WorkloadGroup or null
     */
    public WorkloadGroup getWorkloadGroupById(String workloadGroupId) {
        return clusterService.state().metadata().workloadGroups().get(workloadGroupId);
    }

    /**
     * Whether {@code workloadGroupId} names a workload group whose resource limits can reject a search: it exists and is
     * not in MONITOR mode. Backs {@link ResourceLimitAdmissionPolicy#appliesTo}.
     */
    public boolean enforcesResourceLimits(String workloadGroupId) {
        WorkloadGroup workloadGroup = getNonDefaultWorkloadGroup(workloadGroupId);
        return workloadGroup != null && workloadGroup.getResiliencyMode() != MutableWorkloadGroupFragment.ResiliencyMode.MONITOR;
    }

    /**
     * Whether {@code workloadGroupId} names a workload group that configures throttling. Backs
     * {@link ThrottleAdmissionPolicy#appliesTo}; keep in step with the first checks of {@code resolveThrottlePlan}.
     */
    public boolean configuresThrottling(String workloadGroupId) {
        WorkloadGroup workloadGroup = getNonDefaultWorkloadGroup(workloadGroupId);
        Settings throttling = workloadGroup == null ? null : workloadGroup.getMutableWorkloadGroupFragment().getThrottling();
        return throttling != null && throttling.isEmpty() == false;
    }

    private WorkloadGroup getNonDefaultWorkloadGroup(String workloadGroupId) {
        if (workloadGroupId == null || workloadGroupId.equals(WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get())) {
            return null;
        }
        return getWorkloadGroupById(workloadGroupId);
    }

    /**
     * Returns the workload group attached to the calling thread context, or null if the current
     * request does not map to a workload group (no header set, or the referenced group does not
     * exist).
     */
    public WorkloadGroup getCurrentWorkloadGroup() {
        String workloadGroupId = threadPool.getThreadContext().getHeader(WorkloadGroupTask.WORKLOAD_GROUP_ID_HEADER);
        if (workloadGroupId == null) {
            return null;
        }
        return getWorkloadGroupById(workloadGroupId);
    }

    public Set<WorkloadGroup> getDeletedWorkloadGroups() {
        return deletedWorkloadGroups;
    }

    /**
     * This method determines whether the task should be accounted by SBP if both features co-exist
     * @param t WorkloadGroupTask
     * @return whether or not SBP handle it
     */
    public boolean shouldSBPHandle(Task t) {
        WorkloadGroupTask task = (WorkloadGroupTask) t;
        boolean isInvalidWorkloadGroupTask = true;
        if (task.isWorkloadGroupSet() && !WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get().equals(task.getWorkloadGroupId())) {
            isInvalidWorkloadGroupTask = activeWorkloadGroups.stream()
                .noneMatch(workloadGroup -> workloadGroup.get_id().equals(task.getWorkloadGroupId()));
        }
        return workloadManagementSettings.getWlmMode() != WlmMode.ENABLED || isInvalidWorkloadGroupTask;
    }

    @Override
    public void onTaskCompleted(Task task) {
        if (!(task instanceof WorkloadGroupTask workloadGroupTask) || !workloadGroupTask.isWorkloadGroupSet()) {
            return;
        }
        // A task refused by search admission never ran, so it is not a completion.
        if (workloadGroupTask.isAdmissionRejected()) {
            return;
        }
        String workloadGroupId = workloadGroupTask.getWorkloadGroupId();

        // set the default workloadGroupId if not existing in the active workload groups
        String finalWorkloadGroupId = workloadGroupId;
        boolean exists = activeWorkloadGroups.stream().anyMatch(workloadGroup -> workloadGroup.get_id().equals(finalWorkloadGroupId));

        if (!exists) {
            workloadGroupId = WorkloadGroupTask.DEFAULT_WORKLOAD_GROUP_ID_SUPPLIER.get();
        }

        workloadGroupsStateAccessor.getWorkloadGroupState(workloadGroupId).totalCompletions.inc();
    }
}
