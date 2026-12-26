/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import org.opensearch.Version;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.http.HttpStats;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class EventLoopPendingTasksStatsTests extends OpenSearchTestCase {

    public void testTransportXContent() throws IOException {
        TransportStats stats = new TransportStats.Builder().serverOpen(2)
            .totalOutboundConnections(1)
            .rxCount(3)
            .rxSize(4)
            .txCount(5)
            .txSize(6)
            .eventLoopPendingTasks(new int[] { 7, 4 })
            .build();

        String json = toJson(stats);
        assertThat(json, containsString("\"server_open\":2"));
        assertThat(json, containsString("\"event_loop_pending_tasks\":[7,4]"));
    }

    public void testHttpXContent() throws IOException {
        HttpStats stats = new HttpStats.Builder().serverOpen(1).totalOpen(2).eventLoopPendingTasks(new int[] { 9 }).build();

        String json = toJson(stats);
        assertThat(json, containsString("\"current_open\":1"));
        assertThat(json, containsString("\"event_loop_pending_tasks\":[9]"));
    }

    public void testXContentReportsEmptyArrayWhenNoWorkerIsBackedUp() throws IOException {
        assertThat(toJson(transportStats(new int[0])), containsString("\"event_loop_pending_tasks\":[]"));
        assertThat(
            toJson(new HttpStats.Builder().serverOpen(1).totalOpen(2).eventLoopPendingTasks(new int[0]).build()),
            containsString("\"event_loop_pending_tasks\":[]")
        );
    }

    public void testXContentOmitsEventLoopWhenAbsent() throws IOException {
        HttpStats http = new HttpStats.Builder().serverOpen(1).totalOpen(2).build();
        String httpJson = toJson(http);
        assertThat(httpJson, containsString("\"current_open\":1"));
        assertThat(httpJson, not(containsString("event_loop")));
        assertThat(http.getEventLoopPendingTasks(), nullValue());

        TransportStats transport = transportStats(null);
        assertThat(toJson(transport), not(containsString("event_loop")));
        assertThat(transport.getEventLoopPendingTasks(), nullValue());
    }

    public void testRoundTripOnCurrentVersion() throws IOException {
        TransportStats original = transportStats(new int[] { 7, 4, 1 });
        TransportStats deserialized = copyTransport(original, Version.CURRENT);

        assertThat(deserialized.getServerOpen(), equalTo(original.getServerOpen()));
        assertThat(deserialized.getRxCount(), equalTo(original.getRxCount()));
        assertArrayEquals(original.getEventLoopPendingTasks(), deserialized.getEventLoopPendingTasks());

        HttpStats http = new HttpStats.Builder().serverOpen(8).totalOpen(9).eventLoopPendingTasks(new int[] { 5, 2 }).build();
        assertArrayEquals(http.getEventLoopPendingTasks(), copyHttp(http, Version.CURRENT).getEventLoopPendingTasks());
    }

    public void testRoundTripKeepsEmptyAndAbsentApart() throws IOException {
        assertArrayEquals(new int[0], copyTransport(transportStats(new int[0]), Version.CURRENT).getEventLoopPendingTasks());
        assertThat(copyTransport(transportStats(null), Version.CURRENT).getEventLoopPendingTasks(), nullValue());

        HttpStats idle = new HttpStats.Builder().serverOpen(1).totalOpen(1).eventLoopPendingTasks(new int[0]).build();
        assertArrayEquals(new int[0], copyHttp(idle, Version.CURRENT).getEventLoopPendingTasks());
        HttpStats absent = new HttpStats.Builder().serverOpen(1).totalOpen(1).build();
        assertThat(copyHttp(absent, Version.CURRENT).getEventLoopPendingTasks(), nullValue());
    }

    public void testOlderVersionOmitsEventLoopPendingTasks() throws IOException {
        TransportStats original = transportStats(new int[] { 7, 4 });
        TransportStats deserialized = copyTransport(original, Version.V_3_10_0);

        assertThat(deserialized.getServerOpen(), equalTo(9L));
        assertThat(deserialized.getTxCount(), equalTo(3L));
        assertThat(deserialized.getEventLoopPendingTasks(), nullValue());

        HttpStats http = new HttpStats.Builder().serverOpen(4).totalOpen(5).eventLoopPendingTasks(new int[] { 7, 4 }).build();
        HttpStats oldHttp = copyHttp(http, Version.V_3_10_0);
        assertThat(oldHttp.getServerOpen(), equalTo(4L));
        assertThat(oldHttp.getTotalOpen(), equalTo(5L));
        assertThat(oldHttp.getEventLoopPendingTasks(), nullValue());
    }

    public void testStatsAreNotAffectedByLaterChangesToTheInputArray() {
        int[] pendingTasks = new int[] { 3, 1 };
        TransportStats stats = transportStats(pendingTasks);
        pendingTasks[0] = 100;
        stats.getEventLoopPendingTasks()[1] = 100;

        assertArrayEquals(new int[] { 3, 1 }, stats.getEventLoopPendingTasks());
    }

    private static TransportStats transportStats(int[] eventLoopPendingTasks) {
        return new TransportStats.Builder().serverOpen(9)
            .totalOutboundConnections(1)
            .rxCount(2)
            .rxSize(3)
            .txCount(3)
            .txSize(4)
            .eventLoopPendingTasks(eventLoopPendingTasks)
            .build();
    }

    private static String toJson(ToXContent fragment) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        fragment.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        return builder.toString();
    }

    private static TransportStats copyTransport(TransportStats original, Version version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(version);
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setVersion(version);
                return new TransportStats(in);
            }
        }
    }

    private static HttpStats copyHttp(HttpStats original, Version version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(version);
            original.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setVersion(version);
                return new HttpStats(in);
            }
        }
    }
}
