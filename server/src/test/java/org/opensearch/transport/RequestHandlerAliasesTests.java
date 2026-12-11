/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.transport;

import org.opensearch.Version;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.tasks.TaskManager;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.transport.MockTransportService;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RequestHandlerAliasesTests extends OpenSearchTestCase {
    private static final String CANONICAL = "cluster:monitor/test/canonical";
    private static final String ALIAS = "cluster:monitor/test/legacy";

    public void testAliasUsesCanonicalHandlerAndTask() throws Exception {
        ThreadPool threadPool = new TestThreadPool("aliases");
        try {
            TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Set.of());
            AtomicReference<String> taskAction = new AtomicReference<>();
            var canonical = handler(taskManager, (request, channel, task) -> {
                taskAction.set(task.getAction());
                channel.sendResponse(TransportResponse.Empty.INSTANCE);
            });
            var handlers = registerAlias(canonical);
            assertSame(canonical, handlers.getHandler(ALIAS));
            TransportChannel channel = mock(TransportChannel.class);
            when(channel.getChannelType()).thenReturn("transport");
            handlers.getHandler(ALIAS).processMessageReceived(new TransportRequest.Empty(), channel);
            assertEquals(CANONICAL, taskAction.get());
            assertTrue(taskManager.getTasks().isEmpty());
        } finally {
            terminate(threadPool);
        }
    }

    public void testReplacingCanonicalHandlerAlsoReplacesAlias() {
        var canonical = handler(mock(TaskManager.class), (request, channel, task) -> {});
        var handlers = registerAlias(canonical);
        var replacement = RequestHandlerRegistry.replaceHandler(canonical, canonical.getHandler());

        handlers.forceRegister(replacement);

        assertSame(replacement, handlers.getHandler(CANONICAL));
        assertSame(replacement, handlers.getHandler(ALIAS));
    }

    public void testDuplicateAliasIsRejected() {
        var handlers = registerAlias(handler(mock(TaskManager.class), (request, channel, task) -> {}));
        expectThrows(IllegalArgumentException.class, () -> handlers.registerAlias(ALIAS, CANONICAL));
    }

    public void testAliasForUnknownHandlerIsRejected() {
        var handlers = new Transport.RequestHandlers();
        expectThrows(IllegalArgumentException.class, () -> handlers.registerAlias(ALIAS, CANONICAL));
    }

    public void testClearingRepeatedStubsRestoresCanonicalAndLegacyLookups() {
        ThreadPool threadPool = new TestThreadPool("alias-stubs");
        try (
            var transportService = MockTransportService.createNewService(Settings.EMPTY, Version.CURRENT, threadPool, NoopTracer.INSTANCE)
        ) {
            transportService.registerRequestHandler(
                CANONICAL,
                ThreadPool.Names.SAME,
                TransportRequest.Empty::new,
                (request, channel, task) -> {}
            );
            transportService.registerRequestHandlerAlias(ALIAS, CANONICAL);
            var original = transportService.getRequestHandler(CANONICAL);

            transportService.addRequestHandlingBehavior(CANONICAL, (handler, request, channel, task) -> {});
            transportService.addRequestHandlingBehavior(ALIAS, (handler, request, channel, task) -> {});
            transportService.addRequestHandlingBehavior(CANONICAL, (handler, request, channel, task) -> {});
            assertNotSame(original, transportService.getRequestHandler(CANONICAL));
            assertSame(transportService.getRequestHandler(CANONICAL), transportService.getRequestHandler(ALIAS));

            transportService.clearInboundRules();

            assertSame(original, transportService.getRequestHandler(CANONICAL));
            assertSame(original, transportService.getRequestHandler(ALIAS));
        } finally {
            terminate(threadPool);
        }
    }

    private static RequestHandlerRegistry<TransportRequest.Empty> handler(
        TaskManager taskManager,
        TransportRequestHandler<TransportRequest.Empty> handler
    ) {
        return new RequestHandlerRegistry<>(
            CANONICAL,
            TransportRequest.Empty::new,
            taskManager,
            handler,
            ThreadPool.Names.SAME,
            false,
            true
        );
    }

    private static Transport.RequestHandlers registerAlias(RequestHandlerRegistry<TransportRequest.Empty> handler) {
        var handlers = new Transport.RequestHandlers();
        handlers.registerHandler(handler);
        handlers.registerAlias(ALIAS, CANONICAL);
        return handlers;
    }
}
