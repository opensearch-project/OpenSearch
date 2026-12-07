/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.SingleThreadEventExecutor;

/**
 * Reads Netty event-loop queue depth without submitting work to those loops.
 * Submitting from a stats call would block when a worker is already saturated.
 */
public final class NettyEventLoopStats {

    /** The maximum number of workers reported, so the response stays small however many workers a node has. */
    static final int MAX_REPORTED_WORKERS = 3;

    private NettyEventLoopStats() {}

    /**
     * Collects the number of pending tasks of the busiest workers in the group.
     * Idle workers (no pending tasks) are left out, so the result stays empty on a healthy node.
     *
     * @return up to {@value #MAX_REPORTED_WORKERS} pending task counts in descending order (empty when no worker has queued work),
     *         or {@code null} when the group is closed or shutting down
     */
    public static int[] collect(EventLoopGroup group) {
        if (group == null || group.isShuttingDown()) {
            return null;
        }
        List<Integer> pendingTasks = new ArrayList<>();
        try {
            for (EventExecutor executor : group) {
                if (executor instanceof SingleThreadEventExecutor eventExecutor) {
                    int pending = eventExecutor.pendingTasks();
                    if (pending > 0) {
                        pendingTasks.add(pending);
                    }
                }
            }
        } catch (RuntimeException e) {
            return null;
        }
        pendingTasks.sort(Comparator.reverseOrder());
        return pendingTasks.stream().limit(MAX_REPORTED_WORKERS).mapToInt(Integer::intValue).toArray();
    }
}
