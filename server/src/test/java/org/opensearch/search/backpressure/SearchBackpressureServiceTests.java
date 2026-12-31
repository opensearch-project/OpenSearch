/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.backpressure;

import org.opensearch.Version;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.SearchShardTask;
import org.opensearch.action.search.SearchTask;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.search.backpressure.settings.SearchBackpressureMode;
import org.opensearch.search.backpressure.settings.SearchBackpressureSettings;
import org.opensearch.search.backpressure.settings.SearchShardTaskSettings;
import org.opensearch.search.backpressure.settings.SearchTaskSettings;
import org.opensearch.search.backpressure.stats.SearchBackpressureStats;
import org.opensearch.search.backpressure.stats.SearchShardTaskStats;
import org.opensearch.search.backpressure.stats.SearchTaskStats;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers;
import org.opensearch.search.backpressure.trackers.NodeDuressTrackers.NodeDuressTracker;
import org.opensearch.search.backpressure.trackers.TaskResourceUsageTrackerType;
import org.opensearch.search.backpressure.trackers.TaskResourceUsageTrackers;
import org.opensearch.search.backpressure.trackers.TaskResourceUsageTrackers.TaskResourceUsageTracker;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.tasks.TaskCancellation;
import org.opensearch.tasks.TaskCancellationService;
import org.opensearch.tasks.TaskManager;
import org.opensearch.tasks.TaskResourceTrackingService;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.wlm.ResourceType;
import org.opensearch.wlm.WorkloadGroupService;
import org.opensearch.wlm.WorkloadGroupTask;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static org.opensearch.search.backpressure.SearchBackpressureTestHelpers.createMockTaskWithResourceStats;
import static org.opensearch.wlm.ResourceType.CPU;
import static org.opensearch.wlm.ResourceType.MEMORY;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyDouble;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SearchBackpressureServiceTests extends OpenSearchTestCase {
    final BooleanSupplier resourceCacheExpiryChecker = () -> true;
    MockTransportService transportService;
    TaskManager taskManager;
    ThreadPool threadPool;
    WorkloadGroupService workloadGroupService;

    @Before
    public void setup() {
        threadPool = new TestThreadPool(getClass().getName());
        workloadGroupService = mock(WorkloadGroupService.class);
        transportService = MockTransportService.createNewService(Settings.EMPTY, Version.CURRENT, threadPool, NoopTracer.INSTANCE);
        transportService.start();
        transportService.acceptIncomingRequests();
        taskManager = transportService.getTaskManager();
        taskManager.setTaskCancellationService(new TaskCancellationService(transportService));
    }

    @After
    public void cleanup() {
        transportService.close();
        ThreadPool.terminate(threadPool, 5, TimeUnit.SECONDS);
    }

    public void testIsNodeInDuress() {
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);

        AtomicReference<Double> cpuUsage = new AtomicReference<>();
        AtomicReference<Double> heapUsage = new AtomicReference<>();
        NodeDuressTracker cpuUsageTracker = new NodeDuressTracker(() -> cpuUsage.get() >= 0.5, () -> 5);
        NodeDuressTracker heapUsageTracker = new NodeDuressTracker(() -> heapUsage.get() >= 0.5, () -> 6);

        EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
            {
                put(ResourceType.MEMORY, heapUsageTracker);
                put(ResourceType.CPU, cpuUsageTracker);
            }
        };

        SearchBackpressureSettings settings = new SearchBackpressureSettings(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            System::nanoTime,
            new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker),
            new TaskResourceUsageTrackers(),
            new TaskResourceUsageTrackers(),
            taskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        // Node not in duress.
        cpuUsage.set(0.0);
        heapUsage.set(0.0);
        assertFalse(service.isNodeInDuress());

        // Node in duress; but not for many consecutive data points.
        cpuUsage.set(1.0);
        heapUsage.set(1.0);
        assertFalse(service.isNodeInDuress());

        // Node in duress for consecutive data points.
        assertFalse(service.isNodeInDuress());
        assertTrue(service.isNodeInDuress());

        // Node not in duress anymore.
        cpuUsage.set(0.0);
        heapUsage.set(0.0);
        assertFalse(service.isNodeInDuress());
    }

    public void testTrackerStateUpdateOnSearchTaskCompletion() {
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        LongSupplier mockTimeNanosSupplier = () -> TimeUnit.SECONDS.toNanos(1234);
        TaskResourceUsageTracker mockTaskResourceUsageTracker = mock(TaskResourceUsageTracker.class);
        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(mockTaskResourceUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);

        SearchBackpressureSettings settings = new SearchBackpressureSettings(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            mockTimeNanosSupplier,
            new NodeDuressTrackers(new EnumMap<>(ResourceType.class), resourceCacheExpiryChecker),
            taskResourceUsageTrackers,
            new TaskResourceUsageTrackers(),
            taskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        for (int i = 0; i < 100; i++) {
            // service.onTaskCompleted(new SearchTask(1, "test", "test", () -> "Test", TaskId.EMPTY_TASK_ID, new HashMap<>()));
            service.onTaskCompleted(createMockTaskWithResourceStats(SearchTask.class, 100, 200, i));
        }
        assertEquals(100, service.getSearchBackpressureState(SearchTask.class).getCompletionCount());
        verify(mockTaskResourceUsageTracker, times(100)).update(any());
    }

    public void testCreatePitCompletionIsLeftOutOfSearchTaskResourceUsage() {
        TaskResourceUsageTracker mockTaskResourceUsageTracker = mock(TaskResourceUsageTracker.class);
        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(mockTaskResourceUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);
        SearchBackpressureService service = new SearchBackpressureService(
            new SearchBackpressureSettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)),
            mock(TaskResourceTrackingService.class),
            threadPool,
            () -> TimeUnit.SECONDS.toNanos(1234),
            new NodeDuressTrackers(new EnumMap<>(ResourceType.class), resourceCacheExpiryChecker),
            taskResourceUsageTrackers,
            new TaskResourceUsageTrackers(),
            taskManager,
            workloadGroupService
        );
        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        SearchTask createPitTask = createMockTaskWithResourceStats(SearchTask.class, 100, 200, 1);
        when(createPitTask.getAction()).thenReturn(CreatePitAction.NAME);
        service.onTaskCompleted(createPitTask);
        // It counts as a completion, which balances the cancellations it can take, but leaves the trackers alone
        assertEquals(1, service.getSearchBackpressureState(SearchTask.class).getCompletionCount());
        verify(mockTaskResourceUsageTracker, never()).update(any());

        service.onTaskCompleted(createMockTaskWithResourceStats(SearchTask.class, 100, 200, 2));
        assertEquals(2, service.getSearchBackpressureState(SearchTask.class).getCompletionCount());
        verify(mockTaskResourceUsageTracker, times(1)).update(any());
    }

    public void testTrackerStateUpdateOnSearchShardTaskCompletion() {
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        LongSupplier mockTimeNanosSupplier = () -> TimeUnit.SECONDS.toNanos(1234);
        TaskResourceUsageTracker mockTaskResourceUsageTracker = mock(TaskResourceUsageTracker.class);
        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(mockTaskResourceUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);

        SearchBackpressureSettings settings = new SearchBackpressureSettings(
            Settings.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            mockTimeNanosSupplier,
            new NodeDuressTrackers(new EnumMap<>(ResourceType.class), resourceCacheExpiryChecker),
            new TaskResourceUsageTrackers(),
            taskResourceUsageTrackers,
            taskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        // Record task completions to update the tracker state. Tasks other than SearchTask & SearchShardTask are ignored.
        service.onTaskCompleted(createMockTaskWithResourceStats(CancellableTask.class, 100, 200, 101));
        for (int i = 0; i < 100; i++) {
            service.onTaskCompleted(createMockTaskWithResourceStats(SearchShardTask.class, 100, 200, i));
        }
        assertEquals(100, service.getSearchBackpressureState(SearchShardTask.class).getCompletionCount());
        verify(mockTaskResourceUsageTracker, times(100)).update(any());
    }

    public void testSearchTaskInFlightCancellation() {
        TaskManager mockTaskManager = spy(taskManager);
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        AtomicLong mockTime = new AtomicLong(0);
        LongSupplier mockTimeNanosSupplier = mockTime::get;
        NodeDuressTracker mockNodeDuressTracker = new NodeDuressTracker(() -> true, () -> 3);

        TaskResourceUsageTracker mockTaskResourceUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
            (task) -> {
                if (task.getTotalResourceStats().getCpuTimeInNanos() < 300) {
                    return Optional.empty();
                }

                return Optional.of(new TaskCancellation.Reason("limits exceeded", 5));
            }
        );
        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(mockTaskResourceUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);

        // Mocking 'settings' with predictable rate limiting thresholds.
        SearchBackpressureSettings settings = getBackpressureSettings("enforced", 0.1, 0.003, 5.0);

        NodeDuressTracker heapUsageTracker = new NodeDuressTracker(() -> false, () -> 3);

        EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
            {
                put(MEMORY, heapUsageTracker);
                put(CPU, mockNodeDuressTracker);
            }
        };

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            mockTimeNanosSupplier,
            new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker),
            taskResourceUsageTrackers,
            new TaskResourceUsageTrackers(),
            mockTaskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        // Run two iterations so that node is marked 'in duress' from the third iteration onwards.
        service.doRun();
        service.doRun();

        // Mocking 'settings' with predictable totalHeapBytesThreshold so that cancellation logic doesn't get skipped.
        long taskHeapUsageBytes = 500;
        SearchTaskSettings searchTaskSettings = mock(SearchTaskSettings.class);
        // setting the total heap percent threshold to minimum so that circuit does not break in SearchBackpressureService
        when(searchTaskSettings.getTotalHeapPercentThreshold()).thenReturn(0.0);
        when(settings.getSearchTaskSettings()).thenReturn(searchTaskSettings);

        // Create a mix of low and high resource usage SearchTasks (50 low + 25 high resource usage tasks).
        Map<Long, WorkloadGroupTask> activeSearchTasks = new HashMap<>();
        for (long i = 0; i < 75; i++) {
            if (i % 3 == 0) {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(SearchTask.class, 500, taskHeapUsageBytes, i));
            } else {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(SearchTask.class, 100, taskHeapUsageBytes, i));
            }
        }
        activeSearchTasks.values().forEach(task -> task.setWorkloadGroupId(threadPool.getThreadContext()));
        doReturn(activeSearchTasks).when(mockTaskResourceTrackingService).getResourceAwareTasks();

        // There are 25 SearchTasks eligible for cancellation but only 5 will be cancelled (burst limit).
        service.doRun();
        verify(mockTaskManager, times(5)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(1, service.getSearchBackpressureState(SearchTask.class).getLimitReachedCount());

        // If the clock or completed task count haven't made sufficient progress, we'll continue to be rate-limited.
        service.doRun();
        verify(mockTaskManager, times(5)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(2, service.getSearchBackpressureState(SearchTask.class).getLimitReachedCount());

        // Fast-forward the clock by ten second to replenish some tokens.
        // This will add 50 tokens (time delta * rate) to 'rateLimitPerTime' but it will cancel only 5 tasks (burst limit).
        mockTime.addAndGet(TimeUnit.SECONDS.toNanos(10));
        service.doRun();
        verify(mockTaskManager, times(10)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(3, service.getSearchBackpressureState(SearchTask.class).getLimitReachedCount());

        // Verify search backpressure stats. Since we are not marking any task as completed the completionCount will be 0
        // for SearchTaskStats here.
        SearchBackpressureStats expectedStats = new SearchBackpressureStats(
            new SearchTaskStats(10, 3, 0, Map.of(TaskResourceUsageTrackerType.CPU_USAGE_TRACKER, new MockStats(10))),
            new SearchShardTaskStats(0, 0, 0, Collections.emptyMap()),
            SearchBackpressureMode.ENFORCED
        );
        SearchBackpressureStats actualStats = service.nodeStats();
        assertEquals(expectedStats, actualStats);
    }

    public void testSearchShardTaskInFlightCancellation() {
        TaskManager mockTaskManager = spy(taskManager);
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        AtomicLong mockTime = new AtomicLong(0);
        LongSupplier mockTimeNanosSupplier = mockTime::get;
        NodeDuressTracker mockNodeDuressTracker = new NodeDuressTracker(() -> true, () -> 3);

        EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
            {
                put(MEMORY, new NodeDuressTracker(() -> false, () -> 3));
                put(CPU, mockNodeDuressTracker);
            }
        };
        NodeDuressTrackers nodeDuressTrackers = new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker);

        TaskResourceUsageTracker mockTaskResourceUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
            (task) -> {
                if (task.getTotalResourceStats().getCpuTimeInNanos() < 300) {
                    return Optional.empty();
                }

                return Optional.of(new TaskCancellation.Reason("limits exceeded", 5));
            }
        );
        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(mockTaskResourceUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);

        // Mocking 'settings' with predictable rate limiting thresholds.
        SearchBackpressureSettings settings = getBackpressureSettings("enforced", 0.1, 0.003, 10.0);

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            mockTimeNanosSupplier,
            nodeDuressTrackers,
            new TaskResourceUsageTrackers(),
            taskResourceUsageTrackers,
            mockTaskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        // Run two iterations so that node is marked 'in duress' from the third iteration onwards.
        service.doRun();
        service.doRun();

        // Mocking 'settings' with predictable totalHeapBytesThreshold so that cancellation logic doesn't get skipped.
        long taskHeapUsageBytes = 500;
        SearchShardTaskSettings searchShardTaskSettings = mock(SearchShardTaskSettings.class);
        // setting the total heap percent threshold to minimum so that circuit does not break in SearchBackpressureService
        when(searchShardTaskSettings.getTotalHeapPercentThreshold()).thenReturn(0.0);
        when(settings.getSearchShardTaskSettings()).thenReturn(searchShardTaskSettings);

        // Create a mix of low and high resource usage tasks (60 low + 15 high resource usage tasks).
        Map<Long, WorkloadGroupTask> activeSearchShardTasks = new HashMap<>();
        for (long i = 0; i < 75; i++) {
            if (i % 5 == 0) {
                activeSearchShardTasks.put(i, createMockTaskWithResourceStats(SearchShardTask.class, 500, taskHeapUsageBytes, i));
            } else {
                activeSearchShardTasks.put(i, createMockTaskWithResourceStats(SearchShardTask.class, 100, taskHeapUsageBytes, i));
            }
        }
        activeSearchShardTasks.values().forEach(task -> task.setWorkloadGroupId(threadPool.getThreadContext()));
        doReturn(activeSearchShardTasks).when(mockTaskResourceTrackingService).getResourceAwareTasks();

        // There are 15 SearchShardTasks eligible for cancellation but only 10 will be cancelled (burst limit).
        service.doRun();
        verify(mockTaskManager, times(10)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(1, service.getSearchBackpressureState(SearchShardTask.class).getLimitReachedCount());

        // If the clock or completed task count haven't made sufficient progress, we'll continue to be rate-limited.
        service.doRun();
        verify(mockTaskManager, times(10)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(2, service.getSearchBackpressureState(SearchShardTask.class).getLimitReachedCount());

        // Simulate task completion to replenish some tokens.
        // This will add 2 tokens (task count delta * cancellationRatio) to 'rateLimitPerTaskCompletion'.
        for (int i = 0; i < 20; i++) {
            service.onTaskCompleted(createMockTaskWithResourceStats(SearchShardTask.class, 100, taskHeapUsageBytes, i));
        }
        service.doRun();
        verify(mockTaskManager, times(12)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(3, service.getSearchBackpressureState(SearchShardTask.class).getLimitReachedCount());

        // Verify search backpressure stats. We are marking 20 SearchShardTasks as completed this should get
        // reflected in SearchShardTaskStats.
        SearchBackpressureStats expectedStats = new SearchBackpressureStats(
            new SearchTaskStats(0, 0, 0, Collections.emptyMap()),
            new SearchShardTaskStats(12, 3, 20, Map.of(TaskResourceUsageTrackerType.CPU_USAGE_TRACKER, new MockStats(12))),
            SearchBackpressureMode.ENFORCED
        );
        SearchBackpressureStats actualStats = service.nodeStats();
        assertEquals(expectedStats, actualStats);
    }

    public void testNonCancellationOfHeapBasedTasksWhenHeapNotInDuress() {
        TaskManager mockTaskManager = spy(taskManager);
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        AtomicLong mockTime = new AtomicLong(0);
        LongSupplier mockTimeNanosSupplier = mockTime::get;

        EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
            {
                put(MEMORY, new NodeDuressTracker(() -> false, () -> 3));
                put(CPU, new NodeDuressTracker(() -> true, () -> 3));
            }
        };

        NodeDuressTrackers nodeDuressTrackers = new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker);

        // Creating heap and cpu usage trackers where heap tracker will always evaluate with reasons to cancel the
        // tasks but heap based cancellation should not happen because heap is not in duress
        TaskResourceUsageTracker heapUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER,
            (task) -> Optional.of(new TaskCancellation.Reason("mem exceeded", 10))
        );
        TaskResourceUsageTracker cpuUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
            (task) -> {
                if (task.getTotalResourceStats().getCpuTimeInNanos() < 400) {
                    return Optional.empty();
                }
                return Optional.of(new TaskCancellation.Reason("cpu time limit exceeded", 5));
            }
        );

        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(cpuUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);
        taskResourceUsageTrackers.addTracker(heapUsageTracker, TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER);

        // Mocking 'settings' with predictable rate limiting thresholds.
        SearchBackpressureSettings settings = getBackpressureSettings("enforced", 0.1, 0.003, 10.0);

        SearchBackpressureService service = new SearchBackpressureService(
            settings,
            mockTaskResourceTrackingService,
            threadPool,
            mockTimeNanosSupplier,
            nodeDuressTrackers,
            taskResourceUsageTrackers,
            new TaskResourceUsageTrackers(),
            mockTaskManager,
            workloadGroupService
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

        service.doRun();
        service.doRun();

        SearchTaskSettings searchTaskSettings = mock(SearchTaskSettings.class);
        // setting the total heap percent threshold to minimum so that circuit does not break in SearchBackpressureService
        when(searchTaskSettings.getTotalHeapPercentThreshold()).thenReturn(0.0);
        when(settings.getSearchTaskSettings()).thenReturn(searchTaskSettings);

        // Create a mix of low and high resource usage tasks (60 low + 15 high resource usage tasks).
        Map<Long, WorkloadGroupTask> activeSearchTasks = new HashMap<>();
        for (long i = 0; i < 75; i++) {
            if (i % 5 == 0) {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(SearchTask.class, 500, 800, i));
            } else {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(SearchTask.class, 100, 800, i));
            }
        }
        activeSearchTasks.values().forEach(task -> task.setWorkloadGroupId(threadPool.getThreadContext()));
        doReturn(activeSearchTasks).when(mockTaskResourceTrackingService).getResourceAwareTasks();

        // this will trigger cancellation but these cancellation should only be cpu based
        service.doRun();
        verify(mockTaskManager, times(5)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(5, service.getSearchBackpressureState(SearchTask.class).getCancellationCount());
        assertEquals(1, service.getSearchBackpressureState(SearchTask.class).getLimitReachedCount());

        SearchBackpressureStats expectedStats = new SearchBackpressureStats(
            new SearchTaskStats(
                5,
                1,
                0,
                Map.of(
                    TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
                    new MockStats(5),
                    TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER,
                    new MockStats(0)
                )
            ),
            new SearchShardTaskStats(0, 0, 0, Collections.emptyMap()),
            SearchBackpressureMode.ENFORCED
        );

        SearchBackpressureStats actualStats = service.nodeStats();
        assertEquals(expectedStats, actualStats);
    }

    public void testNonCancellationWhenSearchTrafficIsNotQualifyingForCancellation() {
        TaskManager mockTaskManager = spy(taskManager);
        TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
        AtomicLong mockTime = new AtomicLong(0);
        LongSupplier mockTimeNanosSupplier = mockTime::get;

        EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
            {
                put(MEMORY, new NodeDuressTracker(() -> false, () -> 3));
                put(CPU, new NodeDuressTracker(() -> true, () -> 3));
            }
        };

        NodeDuressTrackers nodeDuressTrackers = new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker);

        // Creating heap and cpu usage trackers where heap tracker will always evaluate with reasons to cancel the
        // tasks but heap based cancellation should not happen because heap is not in duress
        TaskResourceUsageTracker heapUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER,
            (task) -> Optional.of(new TaskCancellation.Reason("mem exceeded", 10))
        );
        TaskResourceUsageTracker cpuUsageTracker = getMockedTaskResourceUsageTracker(
            TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
            (task) -> {
                if (task.getTotalResourceStats().getCpuTimeInNanos() < 400) {
                    return Optional.empty();
                }
                return Optional.of(new TaskCancellation.Reason("cpu time limit exceeded", 5));
            }
        );

        TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
        taskResourceUsageTrackers.addTracker(cpuUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);
        taskResourceUsageTrackers.addTracker(heapUsageTracker, TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER);

        // Mocking 'settings' with predictable rate limiting thresholds.
        SearchBackpressureSettings settings = getBackpressureSettings("enforced", 0.1, 0.003, 10.0);

        SearchBackpressureService service = spy(
            new SearchBackpressureService(
                settings,
                mockTaskResourceTrackingService,
                threadPool,
                mockTimeNanosSupplier,
                nodeDuressTrackers,
                taskResourceUsageTrackers,
                new TaskResourceUsageTrackers(),
                mockTaskManager,
                workloadGroupService
            )
        );

        when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);
        when(service.isHeapUsageDominatedBySearch(anyList(), anyDouble())).thenReturn(false);

        service.doRun();
        service.doRun();

        SearchTaskSettings searchTaskSettings = mock(SearchTaskSettings.class);
        // setting the total heap percent threshold to minimum so that circuit does not break in SearchBackpressureService
        when(searchTaskSettings.getTotalHeapPercentThreshold()).thenReturn(0.0);
        when(settings.getSearchTaskSettings()).thenReturn(searchTaskSettings);

        // Create a mix of low and high resource usage tasks (60 low + 15 high resource usage tasks).
        Map<Long, WorkloadGroupTask> activeSearchTasks = new HashMap<>();
        for (long i = 0; i < 75; i++) {
            Class<? extends WorkloadGroupTask> taskType = randomBoolean() ? SearchTask.class : SearchShardTask.class;
            if (i % 5 == 0) {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(taskType, 500, 800, i));
            } else {
                activeSearchTasks.put(i, createMockTaskWithResourceStats(taskType, 100, 800, i));
            }
        }
        activeSearchTasks.values().forEach(task -> task.setWorkloadGroupId(threadPool.getThreadContext()));
        doReturn(activeSearchTasks).when(mockTaskResourceTrackingService).getResourceAwareTasks();

        // this will trigger cancellation but the cancellation should not happen as the node is not is duress because of search traffic
        service.doRun();

        verify(mockTaskManager, times(0)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
        assertEquals(0, service.getSearchBackpressureState(SearchTask.class).getCancellationCount());
        assertEquals(0, service.getSearchBackpressureState(SearchShardTask.class).getCancellationCount());
    }

    private SearchBackpressureSettings getBackpressureSettings(String mode, double ratio, double rate, double burst) {
        return spy(
            new SearchBackpressureSettings(
                Settings.builder().put(SearchBackpressureSettings.SETTING_MODE.getKey(), mode).build(),
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
            )
        );
    }

    public void testNativeMemoryDuressRunsOnlyNativeMemoryAndElapsedTrackers() {
        // The native-memory tracker-apply condition is gated on isNativeTrackingSupported(),
        // which today requires Linux + a readable /proc/meminfo. Non-Linux test hosts cannot
        // exercise this short-circuit regardless of how the fixtures are wired.
        assumeTrue("native memory tracking is only supported on Linux", org.apache.lucene.util.Constants.LINUX);
        // isNativeTrackingSupported() also gates on whether a backend has installed a
        // snapshot provider on NativeMemoryUsageService. The mock tracker in this test
        // doesn't go through that path, so we install a sentinel non-empty supplier here
        // and reset it in finally so other tests don't see leftover state.
        org.opensearch.search.backpressure.NativeMemoryUsageService.getInstance().setSnapshotSupplier(java.util.Collections::emptyMap);
        try {
            // When native-memory duress is active, heap/CPU trackers MUST NOT run. We install
            // "always cancel" mocks for CPU and heap, and confirm nothing trips from them; the
            // native-memory tracker is the only one that should contribute cancellations.
            TaskManager mockTaskManager = spy(taskManager);
            TaskResourceTrackingService mockTaskResourceTrackingService = mock(TaskResourceTrackingService.class);
            AtomicLong mockTime = new AtomicLong(0);
            LongSupplier mockTimeNanosSupplier = mockTime::get;

            // CPU/heap ResourceType duress both OFF — only the native-memory probe is firing.
            EnumMap<ResourceType, NodeDuressTracker> duressTrackers = new EnumMap<>(ResourceType.class) {
                {
                    put(MEMORY, new NodeDuressTracker(() -> false, () -> 3));
                    put(CPU, new NodeDuressTracker(() -> false, () -> 3));
                    put(ResourceType.NATIVE_MEMORY, new NodeDuressTracker(() -> true, () -> 3));
                }
            };
            NodeDuressTrackers nodeDuressTrackers = new NodeDuressTrackers(duressTrackers, resourceCacheExpiryChecker);

            // Unconditionally-cancelling CPU + heap trackers. These should never be consulted.
            TaskResourceUsageTracker cpuUsageTracker = getMockedTaskResourceUsageTracker(
                TaskResourceUsageTrackerType.CPU_USAGE_TRACKER,
                (task) -> Optional.of(new TaskCancellation.Reason("cpu (should not fire)", 10))
            );
            TaskResourceUsageTracker heapUsageTracker = getMockedTaskResourceUsageTracker(
                TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER,
                (task) -> Optional.of(new TaskCancellation.Reason("heap (should not fire)", 10))
            );
            // Native-memory tracker: cancels tasks whose memory bytes exceed a modest threshold.
            TaskResourceUsageTracker nativeMemoryTracker = getMockedTaskResourceUsageTracker(
                TaskResourceUsageTrackerType.NATIVE_MEMORY_USAGE_TRACKER,
                (task) -> {
                    if (task.getTotalResourceStats().getMemoryInBytes() < 500) {
                        return Optional.empty();
                    }
                    return Optional.of(new TaskCancellation.Reason("native memory exceeded", 5));
                }
            );
            // Elapsed-time tracker left silent so the cancellation count is unambiguously from
            // the native-memory tracker.
            TaskResourceUsageTracker elapsedTimeTracker = getMockedTaskResourceUsageTracker(
                TaskResourceUsageTrackerType.ELAPSED_TIME_TRACKER,
                (task) -> Optional.empty()
            );

            TaskResourceUsageTrackers taskResourceUsageTrackers = new TaskResourceUsageTrackers();
            taskResourceUsageTrackers.addTracker(cpuUsageTracker, TaskResourceUsageTrackerType.CPU_USAGE_TRACKER);
            taskResourceUsageTrackers.addTracker(heapUsageTracker, TaskResourceUsageTrackerType.HEAP_USAGE_TRACKER);
            taskResourceUsageTrackers.addTracker(nativeMemoryTracker, TaskResourceUsageTrackerType.NATIVE_MEMORY_USAGE_TRACKER);
            taskResourceUsageTrackers.addTracker(elapsedTimeTracker, TaskResourceUsageTrackerType.ELAPSED_TIME_TRACKER);

            SearchBackpressureSettings settings = getBackpressureSettings("enforced", 0.1, 0.003, 10.0);
            SearchBackpressureService service = new SearchBackpressureService(
                settings,
                mockTaskResourceTrackingService,
                threadPool,
                mockTimeNanosSupplier,
                nodeDuressTrackers,
                taskResourceUsageTrackers,
                new TaskResourceUsageTrackers(),
                mockTaskManager,
                workloadGroupService
            );

            when(workloadGroupService.shouldSBPHandle(any())).thenReturn(true);

            // Prime the native-memory duress streak (consecutive-breach window is 3).
            service.doRun();
            service.doRun();

            // Load 20 tasks; 4 are heavy (mem >= 500) so exactly 4 are native-memory cancellation
            // candidates. Heap/CPU would want to cancel all 20 — verifying this test's whole point.
            Map<Long, WorkloadGroupTask> activeSearchTasks = new HashMap<>();
            for (long i = 0; i < 20; i++) {
                long memoryBytes = (i % 5 == 0) ? 800 : 100;
                activeSearchTasks.put(i, createMockTaskWithResourceStats(SearchTask.class, 100, memoryBytes, i));
            }
            activeSearchTasks.values().forEach(task -> task.setWorkloadGroupId(threadPool.getThreadContext()));
            doReturn(activeSearchTasks).when(mockTaskResourceTrackingService).getResourceAwareTasks();

            service.doRun();
            // Exactly the heavy tasks were cancelled — no extras from the "always cancel" CPU/heap mocks.
            verify(mockTaskManager, times(4)).cancelTaskAndDescendants(any(), anyString(), anyBoolean(), any());
            assertEquals(4, service.getSearchBackpressureState(SearchTask.class).getCancellationCount());
        } finally {
            // Don't leak the sentinel supplier into other tests in this suite.
            org.opensearch.search.backpressure.NativeMemoryUsageService.getInstance().resetForTesting();
        }
    }

    /**
     * CPU and native trackers are mutually exclusive at install time:
     * {@code isNativeTrackingSupported()} → install native, otherwise install CPU.
     * Exactly one of the two is in {@code TaskResourceUsageTrackers}, never both, never neither.
     * This invariant holds across Linux/non-Linux: on macOS test hosts the predicate is false
     * (Linux-only signal) so CPU is always installed regardless of supplier installation.
     */
    public void testGetTrackersInstallsExactlyOneOfCpuOrNative() {
        try {
            ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

            // No backend installed.
            org.opensearch.search.backpressure.NativeMemoryUsageService.getInstance().resetForTesting();
            TaskResourceUsageTrackers withoutBackend = SearchBackpressureService.getTrackers(
                () -> 1L,
                () -> 1.0,
                () -> 1.0,
                100,
                () -> 1L,
                () -> 0.0,
                clusterSettings,
                SearchTaskSettings.SETTING_HEAP_MOVING_AVERAGE_WINDOW_SIZE
            );
            assertCpuXorNative(withoutBackend);
            // Without the backend's snapshot supplier installed, native cannot be supported on
            // any platform (the Linux + provider + physMem gate fails on the provider check).
            // CPU must be the one that's installed.
            assertTrue(
                "CPU tracker must be installed when no analytics backend is present",
                withoutBackend.getTracker(TaskResourceUsageTrackerType.CPU_USAGE_TRACKER).isPresent()
            );
            assertFalse(withoutBackend.getTracker(TaskResourceUsageTrackerType.NATIVE_MEMORY_USAGE_TRACKER).isPresent());

            // Install a snapshot supplier — same proxy a real backend would set.
            org.opensearch.search.backpressure.NativeMemoryUsageService.getInstance().setSnapshotSupplier(Collections::emptyMap);
            TaskResourceUsageTrackers withBackend = SearchBackpressureService.getTrackers(
                () -> 1L,
                () -> 1.0,
                () -> 1.0,
                100,
                () -> 1L,
                () -> 0.0,
                clusterSettings,
                SearchTaskSettings.SETTING_HEAP_MOVING_AVERAGE_WINDOW_SIZE
            );
            // Mutual exclusion still holds; which one wins depends on the platform.
            assertCpuXorNative(withBackend);
            assertTrue(withBackend.getTracker(TaskResourceUsageTrackerType.ELAPSED_TIME_TRACKER).isPresent());
        } finally {
            org.opensearch.search.backpressure.NativeMemoryUsageService.getInstance().resetForTesting();
        }
    }

    private static void assertCpuXorNative(TaskResourceUsageTrackers trackers) {
        boolean cpu = trackers.getTracker(TaskResourceUsageTrackerType.CPU_USAGE_TRACKER).isPresent();
        boolean native_ = trackers.getTracker(TaskResourceUsageTrackerType.NATIVE_MEMORY_USAGE_TRACKER).isPresent();
        assertTrue("exactly one of CPU/native trackers must be installed (cpu=" + cpu + ", native=" + native_ + ")", cpu ^ native_);
    }

    private TaskResourceUsageTracker getMockedTaskResourceUsageTracker(
        TaskResourceUsageTrackerType type,
        TaskResourceUsageTracker.ResourceUsageBreachEvaluator evaluator
    ) {
        return new TaskResourceUsageTracker() {
            @Override
            public String name() {
                return type.getName();
            }

            @Override
            public void update(Task task) {}

            @Override
            public Optional<TaskCancellation.Reason> checkAndMaybeGetCancellationReason(Task task) {
                return evaluator.evaluate(task);
            }

            @Override
            public Stats stats(List<? extends Task> tasks) {
                return new MockStats(getCancellations());
            }
        };
    }

    private static class MockStats implements TaskResourceUsageTracker.Stats {
        private final long cancellationCount;

        public MockStats(long cancellationCount) {
            this.cancellationCount = cancellationCount;
        }

        public MockStats(StreamInput in) throws IOException {
            this(in.readVLong());
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("cancellation_count", cancellationCount).endObject();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(cancellationCount);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            MockStats mockStats = (MockStats) o;
            return cancellationCount == mockStats.cancellationCount;
        }

        @Override
        public int hashCode() {
            return Objects.hash(cancellationCount);
        }
    }
}
