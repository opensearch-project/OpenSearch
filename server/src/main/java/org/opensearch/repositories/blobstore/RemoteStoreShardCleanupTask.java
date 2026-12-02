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
import org.opensearch.common.util.concurrent.RunOnce;
import org.opensearch.core.index.shard.ShardId;

import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;

import static org.opensearch.common.util.concurrent.ConcurrentCollections.newConcurrentSet;

/**
 * A Runnable wrapper for remote-store cleanup of a single shard of a deleted index.
 * <p>
 * It guarantees two things for a given {@code (indexUUID, shardId, kind)}:
 * <ul>
 *   <li>at most one task <em>runs</em> at a time ({@link #ongoingRemoteDirectoryCleanups}), which is the
 *   original behaviour;</li>
 *   <li>at most one task is <em>queued or running</em> at a time ({@link #pendingRemoteDirectoryCleanups}), for
 *   callers that reserve a slot with {@link #tryMarkPending} before submitting and construct the task with
 *   {@code ownsPendingSlot} set.</li>
 * </ul>
 * The second guarantee matters for snapshot deletion. Every deletion of a snapshot that references an
 * already-deleted index re-submits cleanup for each of its shards. The cleanup recomputes which blobs are
 * unreferenced when it runs, so a queued duplicate does no additional work and only holds queue and heap.
 * <p>
 * A task is <em>complete</em> when all of its work has finished, including work it fans out to other threads
 * (see the {@link Consumer} constructor). Both marks are released on completion, not when {@link #run()} returns.
 * The pending slot is released only by the task that reserved it; a task that did not reserve it (coalescing was
 * off when it was queued, or it was submitted through the three-argument constructor) never touches it. A task that
 * owns a slot but is skipped because a sibling is already running releases its slot immediately: that sibling cannot
 * own the slot, so nobody else would. Blobs released while a task was mid-flight are reclaimed by the cleanup that
 * the next snapshot deletion submits. Callers that need a cleanup to run exactly once, such as force clean when an
 * index leaves its last snapshot, must not use this wrapper.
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

    private final Consumer<Runnable> task;
    private final String shardIdentifier;
    private final boolean ownsPendingSlot;
    final static Set<String> ongoingRemoteDirectoryCleanups = newConcurrentSet();
    final static Set<String> pendingRemoteDirectoryCleanups = newConcurrentSet();
    private static final Logger staticLogger = LogManager.getLogger(RemoteStoreShardCleanupTask.class);

    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId) {
        this(task, indexUUID, shardId, Kind.SEGMENT, false);
    }

    /**
     * Wraps a task whose work is complete when {@code task.run()} returns.
     *
     * @param ownsPendingSlot {@code true} if the caller reserved the pending slot for this key with
     *                        {@link #tryMarkPending} and this task is the one that must release it.
     */
    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId, Kind kind, boolean ownsPendingSlot) {
        this(asyncAdapter(task), indexUUID, shardId, kind, ownsPendingSlot);
    }

    /**
     * Wraps a task that fans work out to other threads. The task is handed a completion callback and must invoke it
     * exactly once after all of that work has finished or failed. If {@code task.accept} itself throws, the wrapper
     * treats the task as complete.
     *
     * @param ownsPendingSlot see {@link #RemoteStoreShardCleanupTask(Runnable, String, ShardId, Kind, boolean)}
     */
    public RemoteStoreShardCleanupTask(Consumer<Runnable> task, String indexUUID, ShardId shardId, Kind kind, boolean ownsPendingSlot) {
        this.task = task;
        this.shardIdentifier = indexShardIdentifier(indexUUID, shardId, kind);
        this.ownsPendingSlot = ownsPendingSlot;
    }

    private static Consumer<Runnable> asyncAdapter(Runnable task) {
        return onCompletion -> {
            try {
                task.run();
            } finally {
                onCompletion.run();
            }
        };
    }

    private static String indexShardIdentifier(String indexUUID, ShardId shardId, Kind kind) {
        // SEGMENT keeps the historical identifier so existing callers and tests are unaffected.
        String base = String.join("/", indexUUID, String.valueOf(shardId.id()));
        return kind == Kind.SEGMENT ? base : base + "/" + kind.name().toLowerCase(Locale.ROOT);
    }

    /**
     * Reserves the single slot for the given shard and kind. The slot is held until the task constructed with
     * {@code ownsPendingSlot} for it completes (see {@link #run()}), or until {@link #clearPending} if the caller
     * fails to submit.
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
    String getShardIdentifier() {
        return shardIdentifier;
    }

    private void releasePendingSlotIfOwned() {
        if (ownsPendingSlot) {
            pendingRemoteDirectoryCleanups.remove(shardIdentifier);
        }
    }

    @Override
    public void run() {
        // If there is already a same task ongoing for a shard, we need to skip the new task to avoid multiple
        // concurrent cleanup of same shard.
        if (ongoingRemoteDirectoryCleanups.add(shardIdentifier) == false) {
            staticLogger.warn("one cleanup task for shard {} is already ongoing, need to skip this task", shardIdentifier);
            // The running sibling did not reserve this slot (an owner holds its slot until it completes, so a second
            // owner could not have been queued behind it) and will never release it. Release it here so that the
            // next snapshot deletion can queue a cleanup that runs after the sibling.
            releasePendingSlotIfOwned();
            return;
        }
        final Runnable onCompletion = new RunOnce(() -> {
            ongoingRemoteDirectoryCleanups.remove(shardIdentifier);
            releasePendingSlotIfOwned();
        });
        boolean handedOff = false;
        try {
            task.accept(onCompletion);
            handedOff = true;
        } finally {
            if (handedOff == false) {
                // The task threw before it could take ownership of the callback; nothing else will complete it.
                onCompletion.run();
            }
        }
    }
}
