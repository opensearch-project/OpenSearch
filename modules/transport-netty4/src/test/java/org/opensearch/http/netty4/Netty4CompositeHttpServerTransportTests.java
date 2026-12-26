/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http.netty4;

import org.opensearch.common.network.NetworkService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.http.AbstractHttpServerTransport;
import org.opensearch.http.HttpServerChannel;
import org.opensearch.http.HttpStats;
import org.opensearch.test.OpenSearchTestCase;

import java.net.InetSocketAddress;
import java.util.Collections;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class Netty4CompositeHttpServerTransportTests extends OpenSearchTestCase {

    public void testStatsSumsConnectionsWithoutDoubleCountingWorkers() {
        int[] first = new int[] { 6, 4 };
        int[] second = new int[] { 9 };

        HttpStats combined = new Netty4CompositeHttpServerTransport(
            transport(new HttpStats.Builder().serverOpen(1).totalOpen(2).eventLoopPendingTasks(first).build()),
            transport(new HttpStats.Builder().serverOpen(3).totalOpen(4).eventLoopPendingTasks(second).build())
        ).stats();

        assertThat(combined.getServerOpen(), equalTo(4L));
        assertThat(combined.getTotalOpen(), equalTo(6L));
        // the transports share a worker group, so the queues are taken from the first one instead of being added up
        assertArrayEquals(first, combined.getEventLoopPendingTasks());
    }

    public void testStatsUsesFirstAvailableEventLoop() {
        int[] eventLoopPendingTasks = new int[] { 2 };

        HttpStats combined = new Netty4CompositeHttpServerTransport(
            transport(new HttpStats.Builder().serverOpen(1).totalOpen(1).build()),
            transport(new HttpStats.Builder().serverOpen(2).totalOpen(3).eventLoopPendingTasks(eventLoopPendingTasks).build())
        ).stats();

        assertThat(combined.getServerOpen(), equalTo(3L));
        assertThat(combined.getTotalOpen(), equalTo(4L));
        assertArrayEquals(eventLoopPendingTasks, combined.getEventLoopPendingTasks());
    }

    public void testStatsWithoutEventLoops() {
        HttpStats combined = new Netty4CompositeHttpServerTransport(
            transport(new HttpStats.Builder().serverOpen(1).totalOpen(1).build()),
            transport(new HttpStats.Builder().serverOpen(1).totalOpen(1).build())
        ).stats();

        assertThat(combined.getEventLoopPendingTasks(), nullValue());
    }

    private static AbstractHttpServerTransport transport(HttpStats httpStats) {
        return new AbstractHttpServerTransport(
            Settings.EMPTY,
            new NetworkService(Collections.emptyList()),
            null,
            null,
            null,
            null,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            null
        ) {
            @Override
            public HttpStats stats() {
                return httpStats;
            }

            @Override
            protected void doStart() {}

            @Override
            protected HttpServerChannel bind(InetSocketAddress hostAddress) {
                return null;
            }

            @Override
            protected void stopInternal() {}
        };
    }
}
