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
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.common.Nullable;
import org.opensearch.common.util.concurrent.RunOnce;
import org.opensearch.core.index.shard.ShardId;

import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

import static org.opensearch.common.util.concurrent.ConcurrentCollections.newConcurrentMap;
import static org.opensearch.common.util.concurrent.ConcurrentCollections.newConcurrentSet;

/**
 * A Runnable wrapper for remote-store cleanup of a single shard of a deleted index.
 * <p>
 * It guarantees two things for a given {@code (indexUUID, shardId, kind)}:
 * <ul>
 *   <li>at most one task <em>runs</em> at a time ({@link #ongoingRemoteDirectoryCleanups}), which is the
 *   original behaviour;</li>
 *   <li>at most one task is <em>queued or running</em> at a time ({@link #pendingRemoteDirectoryCleanups}), for
 *   callers that reserve the slot with {@link #tryMarkPending} before submitting and construct the task with the
 *   executor it is submitted to.</li>
 * </ul>
 * The second guarantee matters for snapshot deletion. Every deletion of a snapshot that references an
 * already-deleted index re-submits cleanup for each of its shards. The cleanup recomputes which blobs are
 * unreferenced when it runs, so a duplicate queued behind a task that has not started yet does no additional work
 * and only holds queue and heap. A duplicate that arrives while the task is already <em>running</em> may carry
 * releases the running task has already decided about; in that case {@link #tryMarkPending} requests a single
 * follow-up pass, which the running task submits when it completes. Any number of such arrivals collapse into one
 * follow-up.
 * <p>
 * A task is <em>complete</em> when all of its work has finished, including work it fans out to other threads
 * (see the {@link Consumer} constructor). Both marks are released on completion, not when {@link #run()} returns.
 * The slot is released only by the task that reserved it; a task that did not (coalescing was off when it was
 * queued, or it was submitted through the three-argument constructor) never touches it. A task that owns a slot but
 * is skipped because a sibling is already running releases its slot immediately: that sibling cannot own the slot,
 * so nobody else would. Callers that need a cleanup to run exactly once, such as force clean when an index leaves
 * its last snapshot, must not use this wrapper.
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

    /** Lifecycle of the slot a shard and kind may hold. Every transition is a single atomic map operation. */
    enum SlotState {
        /** A task owns the slot and has not started yet. It will observe every deletion submitted before it runs. */
        QUEUED,
        /** The owning task is running. */
        RUNNING,
        /** The owning task is running and a deletion was coalesced meanwhile; it runs once more when it completes. */
        RERUN_REQUESTED
    }

    private final Consumer<Runnable> task;
    private final String shardIdentifier;
    /** Executor the task was submitted to, for the follow-up pass. {@code null} if the task owns no slot. */
    @Nullable
    private final Executor executor;
    final static Set<String> ongoingRemoteDirectoryCleanups = newConcurrentSet();
    final static ConcurrentMap<String, SlotState> pendingRemoteDirectoryCleanups = newConcurrentMap();
    private static final Logger staticLogger = LogManager.getLogger(RemoteStoreShardCleanupTask.class);

    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId) {
        this(task, indexUUID, shardId, Kind.SEGMENT, null);
    }

    /**
     * Wraps a task whose work is complete when {@code task.run()} returns.
     *
     * @param executor the executor the task is submitted to, if the caller reserved the slot for this key with
     *                 {@link #tryMarkPending}: this task then owns the slot, releases it on completion and uses the
     *                 executor to run the follow-up pass if one was requested. {@code null} if the caller did not
     *                 reserve a slot.
     */
    public RemoteStoreShardCleanupTask(Runnable task, String indexUUID, ShardId shardId, Kind kind, @Nullable Executor executor) {
        this(asyncAdapter(task), indexUUID, shardId, kind, executor);
    }

    /**
     * Wraps a task that fans work out to other threads. The task is handed a completion callback and must invoke it
     * exactly once after all of that work has finished or failed. If {@code task.accept} itself throws, the wrapper
     * treats the task as complete.
     *
     * @param executor see {@link #RemoteStoreShardCleanupTask(Runnable, String, ShardId, Kind, Executor)}
     */
    public RemoteStoreShardCleanupTask(Consumer<Runnable> task, String indexUUID, ShardId shardId, Kind kind, @Nullable Executor executor) {
        this.task = task;
        this.shardIdentifier = indexShardIdentifier(indexUUID, shardId, kind);
        this.executor = executor;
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
     * Reserves the slot for the given shard and kind. The slot is held until the task constructed with the executor
     * for it completes (see {@link #run()}), or until {@link #clearPending} if the caller fails to submit.
     * <p>
     * If the slot is held by a task that is already running, a single follow-up pass is requested instead: the
     * running task may have already read the state this caller's deletion changed, so it runs once more when it
     * completes. If the slot is held by a task that has not started yet, nothing is requested: that task will observe
     * the deletion when it runs.
     *
     * @return {@code true} if the caller should submit the task; {@code false} if an identical task is already
     *         queued or running and this one should be skipped.
     */
    public static boolean tryMarkPending(String indexUUID, ShardId shardId, Kind kind) {
        final String key = indexShardIdentifier(indexUUID, shardId, kind);
        while (true) {
            SlotState state = pendingRemoteDirectoryCleanups.putIfAbsent(key, SlotState.QUEUED);
            if (state == null) {
                return true;
            }
            if (state != SlotState.RUNNING) {
                // QUEUED: the task has not started and will observe this deletion. RERUN_REQUESTED: a follow-up
                // pass is already requested and will observe it.
                return false;
            }
            if (pendingRemoteDirectoryCleanups.replace(key, SlotState.RUNNING, SlotState.RERUN_REQUESTED)) {
                return false;
            }
            // The running task completed (or a sibling caller changed the state) between the two operations; retry.
        }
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

    private boolean ownsSlot() {
        return executor != null;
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
            if (ownsSlot()) {
                pendingRemoteDirectoryCleanups.remove(shardIdentifier);
            }
            return;
        }
        if (ownsSlot()) {
            // From now on a coalesced duplicate requests a follow-up pass instead of relying on this run.
            pendingRemoteDirectoryCleanups.replace(shardIdentifier, SlotState.QUEUED, SlotState.RUNNING);
        }
        final Runnable onCompletion = new RunOnce(this::complete);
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

    private void complete() {
        ongoingRemoteDirectoryCleanups.remove(shardIdentifier);
        if (ownsSlot() == false) {
            return;
        }
        while (true) {
            if (pendingRemoteDirectoryCleanups.remove(shardIdentifier, SlotState.RUNNING)) {
                return;
            }
            if (pendingRemoteDirectoryCleanups.replace(shardIdentifier, SlotState.RERUN_REQUESTED, SlotState.QUEUED)) {
                resubmit();
                return;
            }
            if (pendingRemoteDirectoryCleanups.containsKey(shardIdentifier) == false) {
                // Released by someone else (clearPending); nothing to do.
                return;
            }
            // A caller moved RUNNING to RERUN_REQUESTED between the two operations; retry.
        }
    }

    private void resubmit() {
        try {
            executor.execute(this);
        } catch (Exception e) {
            staticLogger.warn(
                new ParameterizedMessage("Failed to submit follow-up cleanup for shard {}; releasing its slot", shardIdentifier),
                e
            );
            pendingRemoteDirectoryCleanups.remove(shardIdentifier);
        }
    }
}
