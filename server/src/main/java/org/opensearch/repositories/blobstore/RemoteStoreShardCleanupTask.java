/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.blobstore;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.core.index.shard.ShardId;

import java.util.Locale;
import java.util.Set;

import static org.opensearch.common.util.concurrent.ConcurrentCollections.newConcurrentSet;

/**
 * A Runnable wrapper for remote-store cleanup of a single shard of a deleted index.
 * <p>
 * It guarantees two things for a given {@code (indexUUID, shardId, kind)}:
 * <ul>
 *   <li>at most one task <em>runs</em> at a time ({@link #ongoingRemoteDirectoryCleanups}), which is the
 *   original behaviour;</li>
 *   <li>at most one task is <em>queued or running</em> at a time ({@link #pendingRemoteDirectoryCleanups}), for
 *   callers that reserve a slot with {@link #tryMarkPending} before submitting.</li>
 * </ul>
 * The second guarantee matters for snapshot deletion. Every deletion of a snapshot that references an
 * already-deleted index re-submits cleanup for each of its shards. The cleanup recomputes which blobs are
 * unreferenced when it runs, so a queued duplicate does no additional work and only holds queue and heap.
 * <p>
 * The slot is released when a task for the shard <em>finishes</em>, not when it starts. A task that is dequeued
 * while a sibling is still running is skipped and leaves the slot held, so no further duplicate can be queued until
 * the running sibling completes and releases it. Blobs released while a task was mid-flight are reclaimed by the
 * cleanup that the next snapshot deletion submits. Callers that need a cleanup to run exactly once, such as force
 * clean when an index leaves its last snapshot, must not use this wrapper.
 */
public class RemoteStoreShardCleanupTask implements Runnable {

    /**
     * The kind of remote-store data a cleanup task operates on. Segment and translog cleanups for the same shard
     * are independent tasks and are tracked separately.
     */
    public enum Kind {
        SEGMENT,
        TRANSLOG
    }

    private final Runnable task;
    private final String shardIdentifier;
    final static Set<String> ongoingRemoteDirectoryCleanups = newConcurrentSet();
    final static Set<String> pendingRemoteDirectoryCleanups = newConcurrentSet();
    private static final Logger staticLogger = LogManager.getLogger(RemoteStoreShardCleanupTask.class);

    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId) {
        this(task, indexUUID, shardId, Kind.SEGMENT);
    }

    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId, Kind kind) {
        this.task = task;
        this.shardIdentifier = indexShardIdentifier(indexUUID, shardId, kind);
    }

    private static String indexShardIdentifier(String indexUUID, ShardId shardId, Kind kind) {
        // SEGMENT keeps the historical identifier so existing callers and tests are unaffected.
        String base = String.join("/", indexUUID, String.valueOf(shardId.id()));
        return kind == Kind.SEGMENT ? base : base + "/" + kind.name().toLowerCase(Locale.ROOT);
    }

    /**
     * Reserves the single slot for the given shard and kind. The slot is held until a task for that key finishes
     * running (see {@link #run()}), or until {@link #clearPending} if the caller fails to submit.
     *
     * @return {@code true} if the caller should submit the task; {@code false} if an identical task is already
     *         queued or running and this one should be skipped.
     */
    public static boolean tryMarkPending(String indexUUID, ShardId shardId, Kind kind) {
        return pendingRemoteDirectoryCleanups.add(indexShardIdentifier(indexUUID, shardId, kind));
    }

    /**
     * Releases the slot for the given shard and kind, for callers that reserved it but then failed to submit the
     * task.
     */
    public static void clearPending(String indexUUID, ShardId shardId, Kind kind) {
        pendingRemoteDirectoryCleanups.remove(indexShardIdentifier(indexUUID, shardId, kind));
    }

    // visible for testing
    Runnable getTask() {
        return task;
    }

    // visible for testing
    String getShardIdentifier() {
        return shardIdentifier;
    }

    @Override
    public void run() {
        // If there is already a same task ongoing for a shard, we need to skip the new task to avoid multiple
        // concurrent cleanup of same shard. The slot (if any) stays held, so no further duplicate is queued until
        // the running sibling finishes and releases it below.
        if (ongoingRemoteDirectoryCleanups.add(shardIdentifier)) {
            try {
                task.run();
            } finally {
                ongoingRemoteDirectoryCleanups.remove(shardIdentifier);
                // Work for this shard is done; whoever reserved the slot, release it so the next snapshot deletion
                // may queue exactly one more cleanup.
                pendingRemoteDirectoryCleanups.remove(shardIdentifier);
            }
        } else {
            staticLogger.warn("one cleanup task for shard {} is already ongoing, need to skip this task", shardIdentifier);
        }
    }
}
