/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.tasks;

import org.opensearch.action.admin.cluster.health.ClusterHealthAction;
import org.opensearch.action.search.StreamSearchIntegrationTests;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchSingleNodeTestCase;
import org.opensearch.transport.StreamTransportService;
import org.opensearch.transport.TransportService;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.opensearch.common.util.FeatureFlags.STREAM_TRANSPORT;

/**
 * A plugin {@link ActionCompletionListener} is added once on a node that has a stream transport,
 * so each action completion reaches it once.
 */
public class ActionCompletionListenerRegistrationTests extends OpenSearchSingleNodeTestCase {

    private static final Map<Long, AtomicInteger> COMPLETED = new ConcurrentHashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(StreamSearchIntegrationTests.MockStreamTransportPlugin.class, CountingListenerPlugin.class);
    }

    // The mock stream transport is registered as "FLIGHT", which would collide with the sandbox stack's own.
    @Override
    protected boolean installSandboxPlugins() {
        return false;
    }

    public static class CountingListenerPlugin extends Plugin implements ActionPlugin {
        @Override
        public List<ActionCompletionListener<?>> getActionCompletionListeners() {
            return List.of(new ActionCompletionListener<Boolean>() {
                @Override
                public Boolean onActionStarted(String action) {
                    return ClusterHealthAction.NAME.equals(action) ? Boolean.TRUE : null;
                }

                @Override
                public void onActionCompleted(ActionCompletionEvent event, Boolean state) {
                    COMPLETED.computeIfAbsent(event.getTaskId(), id -> new AtomicInteger()).incrementAndGet();
                }
            });
        }
    }

    @LockFeatureFlag(STREAM_TRANSPORT)
    public void testListenerReceivesEachEventOnceWithStreamTransport() {
        StreamTransportService streamTransportService = getInstanceFromNode(StreamTransportService.class);
        assertNotNull(streamTransportService);
        assertSame(getInstanceFromNode(TransportService.class).getTaskManager(), streamTransportService.getTaskManager());

        COMPLETED.clear();
        client().admin().cluster().prepareHealth().get();

        assertEquals(1, COMPLETED.size());
        assertEquals(1, COMPLETED.values().iterator().next().get());
    }
}
