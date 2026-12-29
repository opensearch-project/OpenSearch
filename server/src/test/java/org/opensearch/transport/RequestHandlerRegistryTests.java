/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import org.opensearch.action.support.ChannelActionListener;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.TaskManager;
import org.opensearch.tasks.TaskManagerTests;
import org.opensearch.tasks.TaskOutcome;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RequestHandlerRegistryTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private TaskManager taskManager;
    private final AtomicInteger completed = new AtomicInteger();
    private final List<Optional<TaskOutcome>> outcomes = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        taskManager.addTaskOutcomeListener(TaskManagerTests.outcomeListener((task, outcome) -> {
            completed.incrementAndGet();
            outcomes.add(Optional.ofNullable(outcome));
        }, "internal:test"));
    }

    @Override
    public void tearDown() throws Exception {
        terminate(threadPool);
        super.tearDown();
    }

    private RequestHandlerRegistry<TransportRequest> registry(TransportRequestHandler<TransportRequest> handler) {
        return new RequestHandlerRegistry<>("internal:test", in -> null, taskManager, handler, ThreadPool.Names.SAME, false, false);
    }

    private TransportChannel channel() {
        TransportChannel channel = mock(TransportChannel.class);
        when(channel.getChannelType()).thenReturn("test");
        return channel;
    }

    public void testTaskUnregisteredOnceWhenSendingResponseFails() throws Exception {
        TransportChannel channel = channel();
        doThrow(new IOException("send failed")).when(channel).sendResponse(any(TransportResponse.class));
        TransportRequest request = new TransportRequest() {
        };

        registry(
            (req, taskChannel, task) -> new ChannelActionListener<TransportResponse, TransportRequest>(taskChannel, "internal:test", req)
                .onResponse(TransportResponse.Empty.INSTANCE)
        ).processMessageReceived(request, channel);

        assertEquals(1, completed.get());
        assertTrue(taskManager.getTasks().isEmpty());
    }

    public void testTaskUnregisteredOnceWhenHandlerThrowsAfterResponding() {
        TransportRequest request = new TransportRequest() {
        };

        expectThrows(IllegalStateException.class, () -> registry((req, taskChannel, task) -> {
            taskChannel.sendResponse(TransportResponse.Empty.INSTANCE);
            throw new IllegalStateException("handler failed");
        }).processMessageReceived(request, channel()));

        assertEquals(1, completed.get());
        assertTrue(taskManager.getTasks().isEmpty());
    }

    public void testInboundTaskCompletesWithoutOutcome() throws Exception {
        TransportRequest request = new TransportRequest() {
        };
        boolean fail = randomBoolean();

        registry((req, taskChannel, task) -> {
            if (fail) {
                taskChannel.sendResponse(new IllegalStateException("handler failed"));
            } else {
                taskChannel.sendResponse(TransportResponse.Empty.INSTANCE);
            }
        }).processMessageReceived(request, channel());

        assertEquals(List.of(Optional.empty()), outcomes);
        assertTrue(taskManager.getTasks().isEmpty());
    }
}
