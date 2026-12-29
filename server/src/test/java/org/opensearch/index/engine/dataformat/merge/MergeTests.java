/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.engine.dataformat.merge;

import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.concurrent.GatedCloseable;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.LogByteSizeMergePolicyProvider;
import org.opensearch.index.MergeSchedulerConfig;
import org.opensearch.index.TieredMergePolicyProvider;
import org.opensearch.index.engine.dataformat.MergeResult;
import org.opensearch.index.engine.dataformat.Merger;
import org.opensearch.index.engine.dataformat.stub.MockCatalogSnapshot;
import org.opensearch.index.engine.dataformat.stub.MockDataFormat;
import org.opensearch.index.engine.exec.Segment;
import org.opensearch.index.engine.exec.WriterFileSet;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static org.opensearch.index.IndexSettingsTests.newIndexMeta;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for the merge flow: {@link OneMerge}, {@link MergeHandler}, and {@link MergeScheduler}.
 */
public class MergeTests extends OpenSearchTestCase {

    private static final ShardId SHARD_ID = new ShardId("test", "_na_", 0);

    private final List<ExecutorService> executors = new CopyOnWriteArrayList<>();

    private ExecutorService daemonPool(String name) {
        ExecutorService pool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setDaemon(true);
            t.setName(name + "-" + t.threadId());
            return t;
        });
        executors.add(pool);
        return pool;
    }

    private ThreadPool mockThreadPool() {
        ThreadPool tp = mock(ThreadPool.class);
        when(tp.executor(eq(ThreadPool.Names.MERGE))).thenReturn(daemonPool(ThreadPool.Names.MERGE));
        when(tp.executor(eq(ThreadPool.Names.FORCE_MERGE))).thenReturn(daemonPool(ThreadPool.Names.FORCE_MERGE));
        return tp;
    }

    /**
     * Runs the given action on a thread whose name contains
     * {@link ThreadPool.Names#FORCE_MERGE} to satisfy the forceMerge assertion.
     */
    private void onForceMergeThread(ThrowingRunnable action) throws Exception {
        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                action.run();
            } catch (Exception e) {
                failure.set(e);
            }
        }, ThreadPool.Names.FORCE_MERGE + "-test");
        t.setDaemon(true);
        t.start();
        t.join(30_000);
        if (failure.get() != null) {
            throw failure.get();
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @Override
    public void tearDown() throws Exception {
        for (ExecutorService pool : executors) {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
        executors.clear();
        super.tearDown();
    }

    private static final MergeHandler.MergePolicy NOOP_MERGE_POLICY = new MergeHandler.MergePolicy() {
        @Override
        public List<List<Segment>> findMergeCandidates(List<Segment> segments) {
            return List.of();
        }

        @Override
        public List<List<Segment>> findForceMergeCandidates(List<Segment> segments, int maxSegmentCount) {
            return List.of();
        }
    };

    private static final MergeHandler.MergeListener NOOP_MERGE_LISTENER = new MergeHandler.MergeListener() {
        @Override
        public void addMergingSegment(Collection<Segment> mergingSegments) {}

        @Override
        public void removeMergingSegment(Collection<Segment> mergingSegments) {}
    };

    private MergeHandler createNoopHandler(Supplier<GatedCloseable<CatalogSnapshot>> snapshotSupplier) {
        Merger noopMerger = mergeInput -> new MergeResult(Map.of());
        return new MergeHandler(snapshotSupplier, noopMerger, SHARD_ID, NOOP_MERGE_POLICY, NOOP_MERGE_LISTENER, () -> 1L);
    }

    private MergeHandler createHandlerWithRealPolicy(Supplier<GatedCloseable<CatalogSnapshot>> snapshotSupplier, Merger merger) {
        DataFormatAwareMergePolicy policy = new DataFormatAwareMergePolicy(
            new IndexSettings(newIndexMeta("test", Settings.EMPTY), Settings.EMPTY).getMergePolicy(true),
            SHARD_ID
        );
        return new MergeHandler(snapshotSupplier, merger, SHARD_ID, policy, policy, () -> 1L);
    }

    private static Supplier<GatedCloseable<CatalogSnapshot>> snapshotSupplierOf(List<Segment> segments) {
        CatalogSnapshot snap = mock(CatalogSnapshot.class);
        when(snap.getSegments()).thenReturn(segments);
        return () -> new GatedCloseable<>(snap, () -> {});
    }

    private static Supplier<GatedCloseable<CatalogSnapshot>> emptySnapshotSupplier() {
        return snapshotSupplierOf(Collections.emptyList());
    }

    private static List<Segment> createSegments(int count) {
        List<Segment> segments = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            segments.add(Segment.builder(i).build());
        }
        return segments;
    }

    private static IndexSettings mergeSchedulerSettings() {
        Settings settings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), "1")
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), "6")
            .build();
        return new IndexSettings(newIndexMeta("test", settings), Settings.EMPTY);
    }

    private MergeScheduler createMergeScheduler() {
        Settings settings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), "1")
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), "6")
            .build();
        IndexSettings idxSettings = new IndexSettings(newIndexMeta("test", settings), Settings.EMPTY);
        return new MergeScheduler(
            createNoopHandler(emptySnapshotSupplier()),
            (mergeResult, oneMerge) -> {},
            () -> {},
            SHARD_ID,
            idxSettings,
            mockThreadPool()
        );
    }

    // ---- OneMerge tests ----

    public void testOneMergeWithEmptySegments() {
        OneMerge merge = new OneMerge(Collections.emptyList());
        assertTrue(merge.getSegmentsToMerge().isEmpty());
        assertEquals(0L, merge.getTotalSizeInBytes());
        assertEquals(0L, merge.getTotalNumDocs());
    }

    public void testOneMergeAggregatesDocCounts() {
        Path dir = createTempDir();
        MockDataFormat format = new MockDataFormat();
        WriterFileSet fs1 = new WriterFileSet(dir.toString(), 1L, Set.of(), 10, 0L);
        WriterFileSet fs2 = new WriterFileSet(dir.toString(), 2L, Set.of(), 20, 0L);

        Segment seg1 = Segment.builder(1L).addSearchableFiles(format, fs1).build();
        Segment seg2 = Segment.builder(2L).addSearchableFiles(format, fs2).build();

        OneMerge merge = new OneMerge(List.of(seg1, seg2));
        assertEquals(2, merge.getSegmentsToMerge().size());
        assertEquals(30L, merge.getTotalNumDocs());
    }

    public void testOneMergeSegmentsListIsUnmodifiable() {
        Segment seg = Segment.builder(1L).build();
        OneMerge merge = new OneMerge(List.of(seg));
        expectThrows(UnsupportedOperationException.class, () -> merge.getSegmentsToMerge().add(seg));
    }

    public void testOneMergeToString() {
        OneMerge merge = new OneMerge(Collections.emptyList());
        assertTrue(merge.toString().contains("Merge"));
    }

    // ---- MergeHandler tests ----

    public void testMergeHandlerInitiallyEmpty() {
        MergeHandler handler = createNoopHandler(() -> new GatedCloseable<>(null, () -> {}));
        assertFalse(handler.hasPendingMerges());
        assertNull(handler.getNextMerge());
    }

    public void testMergeHandlerLifecycleCallbacks() {
        MergeHandler handler = createNoopHandler(emptySnapshotSupplier());
        OneMerge merge = new OneMerge(Collections.emptyList());
        handler.registerMerge(merge);
        handler.findAndRegisterMerges();
        handler.onMergeFinished(merge, false);
        handler.onMergeFailure(merge);
    }

    public void testRegisterMergeWithValidSegments() {
        Segment seg1 = Segment.builder(1L).build();
        Segment seg2 = Segment.builder(2L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(seg1, seg2)));
        OneMerge merge = new OneMerge(List.of(seg1, seg2));
        handler.registerMerge(merge);

        assertTrue(handler.hasPendingMerges());
        assertSame(merge, handler.getNextMerge());
        assertFalse(handler.hasPendingMerges());
    }

    public void testRegisterMergeRejectsSegmentNotInCatalog() {
        Segment catalogSeg = Segment.builder(1L).build();
        Segment unknownSeg = Segment.builder(99L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(catalogSeg)));
        handler.registerMerge(new OneMerge(List.of(unknownSeg)));

        assertFalse(handler.hasPendingMerges());
    }

    public void testRegisterMergeThrowsOnAcquireSnapshotFailure() {
        Supplier<GatedCloseable<CatalogSnapshot>> failingSupplier = () -> { throw new RuntimeException("snapshot unavailable"); };

        MergeHandler handler = createNoopHandler(failingSupplier);
        expectThrows(RuntimeException.class, () -> handler.registerMerge(new OneMerge(Collections.emptyList())));
        assertFalse(handler.hasPendingMerges());
    }

    public void testRegisterMergeWithEmptySegmentsList() {
        MergeHandler handler = createNoopHandler(emptySnapshotSupplier());
        handler.registerMerge(new OneMerge(Collections.emptyList()));
        assertTrue(handler.hasPendingMerges());
    }

    public void testOnMergeFinishedRemovesSegments() {
        Segment seg = Segment.builder(1L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(seg)));
        OneMerge merge = new OneMerge(List.of(seg));
        handler.registerMerge(merge);
        assertTrue(handler.hasPendingMerges());

        handler.onMergeFinished(merge, false);
        assertFalse(handler.hasPendingMerges());
    }

    public void testOnMergeFailureRemovesSegments() {
        Segment seg = Segment.builder(1L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(seg)));
        OneMerge merge = new OneMerge(List.of(seg));
        handler.registerMerge(merge);
        assertTrue(handler.hasPendingMerges());

        handler.onMergeFailure(merge);
        assertFalse(handler.hasPendingMerges());
    }

    public void testGetNextMergeReturnsInOrder() {
        Segment seg1 = Segment.builder(1L).build();
        Segment seg2 = Segment.builder(2L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(seg1, seg2)));
        OneMerge merge1 = new OneMerge(List.of(seg1));
        OneMerge merge2 = new OneMerge(List.of(seg2));

        handler.registerMerge(merge1);
        handler.registerMerge(merge2);

        assertTrue(handler.hasPendingMerges());
        assertSame(merge1, handler.getNextMerge());
        assertSame(merge2, handler.getNextMerge());
        assertNull(handler.getNextMerge());
    }

    public void testRegisterMergeRejectsWhenSecondSegmentNotInCatalog() {
        Segment catalogSeg = Segment.builder(1L).build();
        Segment unknownSeg = Segment.builder(99L).build();

        MergeHandler handler = createNoopHandler(snapshotSupplierOf(List.of(catalogSeg)));
        handler.registerMerge(new OneMerge(List.of(catalogSeg, unknownSeg)));

        assertFalse(handler.hasPendingMerges());
    }

    // ---- MergeHandler doMerge tests ----

    public void testDoMergeReturnsResult() throws IOException {
        Path dir = createTempDir();
        MockDataFormat format = new MockDataFormat();
        WriterFileSet inputWfs = new WriterFileSet(dir.toString(), 1L, Set.of("input.dat"), 10, 0L);
        Segment seg = Segment.builder(1L).addSearchableFiles(format, inputWfs).build();

        WriterFileSet mergedWfs = new WriterFileSet(dir.toString(), 99L, Set.of("merged.dat"), 10, 0L);
        MergeResult expectedResult = new MergeResult(Map.of(format, mergedWfs));
        Merger merger = mergeInput -> expectedResult;

        MergeHandler handler = new MergeHandler(
            snapshotSupplierOf(List.of(seg)),
            merger,
            SHARD_ID,
            NOOP_MERGE_POLICY,
            NOOP_MERGE_LISTENER,
            () -> 1L
        );
        MergeResult result = handler.doMerge(new OneMerge(List.of(seg)));

        assertSame(expectedResult, result);
    }

    // ---- MergeScheduler tests ----

    public void testSchedulerDefaultIOThrottleReturnsInfinity() {
        assertEquals(Double.POSITIVE_INFINITY, createMergeScheduler().getIORateLimitMBPerSec(), 0.0);
    }

    public void testSchedulerEnableAutoIOThrottle() {
        MergeScheduler scheduler = createMergeScheduler();
        scheduler.enableAutoIOThrottle();
        assertEquals(20.0, scheduler.getIORateLimitMBPerSec(), 0.0);
    }

    public void testSchedulerStatsReturnsNonNull() {
        assertNotNull(createMergeScheduler().stats());
    }

    public void testSchedulerRefreshConfigIdempotent() {
        MergeScheduler scheduler = createMergeScheduler();
        scheduler.refreshConfig();
        scheduler.refreshConfig();
    }

    public void testSchedulerTriggerAndForceMerge() throws Exception {
        MergeScheduler scheduler = createMergeScheduler();
        scheduler.triggerMerges();
        onForceMergeThread(() -> scheduler.forceMerge(1));
    }

    @SuppressForbidden(reason = "test needs to set private isShutdown field via reflection")
    public void testTriggerMergesAfterShutdown() throws Exception {
        MergeScheduler scheduler = createMergeScheduler();
        setShutdownFlag(scheduler, true);
        scheduler.triggerMerges();
    }

    public void testTriggerMergesWithNoPendingMerges() {
        MergeScheduler scheduler = createMergeScheduler();
        scheduler.triggerMerges();
        assertEquals(0, scheduler.stats().getCurrent());
    }

    public void testStatsWithAutoThrottleEnabled() {
        Settings autoThrottleSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), "1")
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), "6")
            .put(MergeSchedulerConfig.AUTO_THROTTLE_SETTING.getKey(), "true")
            .build();
        IndexSettings idxSettings = new IndexSettings(newIndexMeta("test", autoThrottleSettings), Settings.EMPTY);
        MergeScheduler scheduler = new MergeScheduler(
            createNoopHandler(emptySnapshotSupplier()),
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            idxSettings,
            mockThreadPool()
        );
        scheduler.enableAutoIOThrottle();
        assertNotNull(scheduler.stats());
    }

    // ---- MergeScheduler: integration with real merge execution ----

    public void testTriggerMergesExecutesMergeThread() throws Exception {
        List<Segment> segments = createSegments(15);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 15, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));
        CountDownLatch latch = new CountDownLatch(1);

        Merger merger = mergeInput -> {
            latch.countDown();
            return mergeResult;
        };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), merger);

        AtomicReference<MergeResult> captured = new AtomicReference<>();
        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> captured.set(mr),
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        scheduler.triggerMerges();
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        Thread.sleep(200);
        assertNotNull(captured.get());
    }

    public void testTriggerMergesHandlesMergeFailure() throws Exception {
        List<Segment> segments = createSegments(15);
        CountDownLatch latch = new CountDownLatch(1);

        Merger failingMerger = mergeInput -> {
            latch.countDown();
            throw new IOException("merge boom");
        };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), failingMerger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        scheduler.triggerMerges();
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        Thread.sleep(200);
    }

    public void testForceMergeExecutesMerges() throws Exception {
        List<Segment> segments = createSegments(3);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 3, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));
        CountDownLatch latch = new CountDownLatch(1);

        Merger merger = mergeInput -> mergeResult;
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), merger);

        AtomicReference<MergeResult> captured = new AtomicReference<>();
        MergeScheduler scheduler = new MergeScheduler(handler, (mr, om) -> {
            captured.set(mr);
            latch.countDown();
        }, () -> {}, SHARD_ID, mergeSchedulerSettings(), mockThreadPool());

        onForceMergeThread(() -> scheduler.forceMerge(1));
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(captured.get());
    }

    @SuppressForbidden(reason = "helper to set private isShutdown field via reflection for testing")
    private static void setShutdownFlag(MergeScheduler scheduler, boolean value) {
        try {
            Field f = MergeScheduler.class.getDeclaredField("isShutdown");
            f.setAccessible(true);
            ((AtomicBoolean) f.get(scheduler)).set(value);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ---- MergeScheduler: forceMerge serialization and lifecycle tests ----

    public void testForceMergeSerializesOnlyConcurrentCallers() throws Exception {
        List<Segment> segments = createSegments(3);
        CountDownLatch mergeStarted = new CountDownLatch(1);
        CountDownLatch allowMergeToFinish = new CountDownLatch(1);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 3, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));

        Merger slowMerger = mergeInput -> {
            mergeStarted.countDown();
            try {
                allowMergeToFinish.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return mergeResult;
        };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), slowMerger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        AtomicBoolean secondStarted = new AtomicBoolean(false);
        AtomicBoolean secondFinished = new AtomicBoolean(false);

        Thread t1 = new Thread(() -> {
            try {
                scheduler.forceMerge(1);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, ThreadPool.Names.FORCE_MERGE + "-t1");

        Thread t2 = new Thread(() -> {
            try {
                mergeStarted.await(5, TimeUnit.SECONDS);
                secondStarted.set(true);
                scheduler.forceMerge(1);
                secondFinished.set(true);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, ThreadPool.Names.FORCE_MERGE + "-t2");

        t1.start();
        t2.start();

        assertTrue(mergeStarted.await(5, TimeUnit.SECONDS));
        Thread.sleep(200);
        // Second caller should be blocked (not finished) while first is in progress
        assertTrue(secondStarted.get());
        assertFalse(secondFinished.get());

        allowMergeToFinish.countDown();
        t1.join(5000);
        t2.join(5000);
        assertTrue(secondFinished.get());
    }

    public void testForceMergeBlocksUntilComplete() throws Exception {
        List<Segment> segments = createSegments(3);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 3, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));

        Merger slowMerger = mergeInput -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return mergeResult;
        };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), slowMerger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        long start = System.nanoTime();
        onForceMergeThread(() -> scheduler.forceMerge(1));
        long elapsed = TimeValue.nsecToMSec(System.nanoTime() - start);

        assertTrue("forceMerge should block until complete, took " + elapsed + "ms", elapsed >= 150);
    }

    public void testForceMergePropagatesFailure() throws Exception {
        List<Segment> segments = createSegments(3);

        Merger failingMerger = mergeInput -> { throw new IOException("simulated merge failure"); };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), failingMerger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        AtomicReference<Exception> caught = new AtomicReference<>();
        onForceMergeThread(() -> {
            try {
                scheduler.forceMerge(1);
            } catch (IOException e) {
                caught.set(e);
            }
        });
        assertNotNull("Expected IOException from forceMerge", caught.get());
        assertTrue(caught.get().getMessage().contains("simulated merge failure"));
    }

    public void testRunMergeInvokesCleanupOnFailure() throws Exception {
        List<Segment> segments = createSegments(3);
        AtomicBoolean cleanupCalled = new AtomicBoolean(false);

        Merger failingMerger = mergeInput -> { throw new IOException("merge failure"); };
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), failingMerger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> cleanupCalled.set(true),
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        // Use forceMerge which catches exceptions from runMerge properly
        onForceMergeThread(() -> {
            try {
                scheduler.forceMerge(1);
            } catch (IOException expected) {
                // expected
            }
        });
        assertTrue("onMergeFailureCleanup should be called", cleanupCalled.get());
    }

    public void testRunMergeInvokesApplyOnSuccess() throws Exception {
        List<Segment> segments = createSegments(3);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 3, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));
        AtomicReference<MergeResult> capturedResult = new AtomicReference<>();

        Merger merger = mergeInput -> mergeResult;
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), merger);

        BiConsumer<MergeResult, OneMerge> applyCallback = (mr, om) -> capturedResult.set(mr);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            applyCallback,
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        onForceMergeThread(() -> scheduler.forceMerge(1));
        assertSame(mergeResult, capturedResult.get());
    }

    public void testForceMergeWithNoSegmentsIsNoop() throws Exception {
        MergeScheduler scheduler = new MergeScheduler(createNoopHandler(emptySnapshotSupplier()), (mr, om) -> {
            fail("applyMergeChanges should not be called");
        }, () -> { fail("onMergeFailureCleanup should not be called"); }, SHARD_ID, mergeSchedulerSettings(), mockThreadPool());

        onForceMergeThread(() -> scheduler.forceMerge(1));
    }

    public void testConcurrentForceMergeAndBackgroundMerge() throws Exception {
        List<Segment> segments = createSegments(15);
        MockDataFormat format = new MockDataFormat();
        WriterFileSet mergedWfs = new WriterFileSet(createTempDir().toString(), 99L, Set.of("merged.dat"), 15, 0L);
        MergeResult mergeResult = new MergeResult(Map.of(format, mergedWfs));

        Merger merger = mergeInput -> mergeResult;
        MergeHandler handler = createHandlerWithRealPolicy(snapshotSupplierOf(segments), merger);

        MergeScheduler scheduler = new MergeScheduler(
            handler,
            (mr, om) -> {},
            () -> {},
            SHARD_ID,
            mergeSchedulerSettings(),
            mockThreadPool()
        );

        AtomicReference<Exception> forceMergeError = new AtomicReference<>();
        AtomicReference<Exception> triggerError = new AtomicReference<>();

        Thread forceMergeThread = new Thread(() -> {
            try {
                scheduler.forceMerge(1);
            } catch (Exception e) {
                forceMergeError.set(e);
            }
        }, ThreadPool.Names.FORCE_MERGE + "-test");

        Thread triggerThread = new Thread(() -> {
            try {
                scheduler.triggerMerges();
            } catch (Exception e) {
                triggerError.set(e);
            }
        });

        forceMergeThread.start();
        triggerThread.start();

        forceMergeThread.join(10000);
        triggerThread.join(10000);

        assertNull("forceMerge should complete without error", forceMergeError.get());
        assertNull("triggerMerges should complete without error", triggerError.get());
    }

    // ---- MergeScheduler: force merge rounds ----

    /**
     * A force merge reaches {@code maxNumSegments} in rounds: the log byte size policy merges at most 10 segments at once
     * and leaves exactly {@code maxNumSegments}; the tiered policy leaves at most that many.
     */
    public void testForceMergeMergesInRoundsDownToMaxNumSegments() throws Exception {
        int[][] cases = { { 20, 5 }, { 25, 1 }, { 25, 8 }, { 40, 5 }, { 100, 1 }, { 1000, 3 }, { 19, 10 }, { 3, 5 }, { 1, 1 } };
        for (String policy : List.of("log_byte_size", "tiered")) {
            for (int[] testCase : cases) {
                assertForceMerge(policy, testCase[0], testCase[1]);
            }
            assertForceMerge(policy, randomIntBetween(1, 300), randomIntBetween(1, 30));
        }
    }

    private void assertForceMerge(String policy, int segmentCount, int maxNumSegments) throws Exception {
        Shard shard = new Shard(segmentCount);
        MergeScheduler scheduler = shard.scheduler(mergePolicy(policy, false), shard::apply);
        onForceMergeThread(() -> scheduler.forceMerge(maxNumSegments));
        String forceMerge = policy + ": " + segmentCount + " segments to " + maxNumSegments;
        if (policy.equals("log_byte_size")) {
            assertEquals(forceMerge, Math.min(segmentCount, maxNumSegments), shard.segments().size());
        } else {
            assertThat(forceMerge, shard.segments().size(), lessThanOrEqualTo(maxNumSegments));
        }
        assertEquals(forceMerge, Shard.ROWS * segmentCount, shard.rows());
    }

    /** Segments of writers created after the first merge are left alone, and the force merge still ends. */
    public void testForceMergeLeavesSegmentsRefreshedMeanwhile() throws Exception {
        Shard shard = new Shard(25);
        List<Segment> refreshed = new ArrayList<>();
        MergeScheduler scheduler = shard.scheduler(mergePolicy("log_byte_size", false), (result, merge) -> {
            shard.apply(result, merge);
            refreshed.add(shard.refresh());
        });
        onForceMergeThread(() -> scheduler.forceMerge(1));
        List<Segment> segments = shard.segments();
        assertEquals("the refreshed segments are left as they are", refreshed, segments.subList(1, segments.size()));
        assertEquals("the force merge merged its 25 segments into one", Shard.ROWS * 25, Shard.rows(segments.subList(0, 1)));
    }

    /** The segment of a writer already open when the force merge started is merged, though refreshed during it. */
    public void testForceMergeMergesTheSegmentOfAWriterOpenWhenItStarted() throws Exception {
        Shard shard = new Shard(25);
        long openWriter = shard.openWriter();
        AtomicBoolean flushed = new AtomicBoolean();
        MergeScheduler scheduler = shard.scheduler(mergePolicy("log_byte_size", false), (result, merge) -> {
            shard.apply(result, merge);
            if (flushed.compareAndSet(false, true)) {
                shard.refresh(openWriter);
            }
        });
        onForceMergeThread(() -> scheduler.forceMerge(1));
        assertEquals("the writer's segment is merged too", 1, shard.segments().size());
        assertEquals(Shard.ROWS * 26, shard.rows());
    }

    /** A freeze lets the running round finish and starts no other. */
    public void testForceMergeStartsNoRoundOnceFrozen() throws Exception {
        Shard shard = new Shard(25);
        List<Integer> merges = new ArrayList<>();
        AtomicReference<MergeScheduler> scheduler = new AtomicReference<>();
        scheduler.set(shard.scheduler(mergePolicy("log_byte_size", false), (result, merge) -> {
            shard.apply(result, merge);
            merges.add(merge.getSegmentsToMerge().size());
            scheduler.get().freeze();
        }));
        onForceMergeThread(() -> scheduler.get().forceMerge(1));
        assertEquals("the first round's two merges, no second round", List.of(10, 10), merges);
        assertEquals(7, shard.segments().size());
    }

    /** A failed merge gives back the segments of its round's later merges, so the next force merge merges them. */
    public void testForceMergeGivesBackTheMergesAFailureKeptFromRunning() throws Exception {
        Shard shard = new Shard(35);
        AtomicInteger merges = new AtomicInteger();
        Merger failsTheSecondMerge = input -> {
            if (merges.incrementAndGet() == 2) {
                throw new IOException("simulated failure of the round's second merge");
            }
            return shard.merger().merge(input);
        };
        MergeScheduler scheduler = shard.scheduler(mergePolicy("log_byte_size", false), failsTheSecondMerge, shard::apply);
        // first round: three merges of 10; the second fails
        expectThrows(IOException.class, () -> onForceMergeThread(() -> scheduler.forceMerge(1)));
        assertEquals("only the first merge ran", 26, shard.segments().size());
        onForceMergeThread(() -> scheduler.forceMerge(1));
        assertEquals("the segments of the merge that did not run are merged", 1, shard.segments().size());
        assertEquals(Shard.ROWS * 35, shard.rows());
    }

    /** A round of only single-segment rewrites ends it: with {@code no_cfs_ratio} 1 the policy rewrites a lone segment. */
    public void testForceMergeEndsOnARoundThatOnlyRewritesSingleSegments() throws Exception {
        Shard shard = new Shard(25);
        List<OneMerge> merges = new ArrayList<>();
        MergeScheduler scheduler = shard.scheduler(mergePolicy("log_byte_size", true), (result, merge) -> {
            shard.apply(result, merge);
            merges.add(merge);
        });
        onForceMergeThread(() -> scheduler.forceMerge(1));
        assertEquals(1, shard.segments().size());
        // 10, 10, then the 7 left, then one rewrite
        assertEquals(List.of(10, 10, 7, 1), merges.stream().map(merge -> merge.getSegmentsToMerge().size()).toList());
    }

    /** The {@code log_byte_size} or {@code tiered} merge policy; {@code compoundFiles} sets the no-compound-file ratio to 1. */
    private static DataFormatAwareMergePolicy mergePolicy(String policy, boolean compoundFiles) {
        String noCfsRatio = policy.equals("tiered")
            ? TieredMergePolicyProvider.INDEX_COMPOUND_FORMAT_SETTING.getKey()
            : LogByteSizeMergePolicyProvider.INDEX_LBS_NO_CFS_RATIO_SETTING.getKey();
        Settings settings = Settings.builder()
            .put(IndexSettings.INDEX_MERGE_POLICY.getKey(), policy)
            .put(noCfsRatio, Boolean.toString(compoundFiles))
            .build();
        IndexSettings indexSettings = new IndexSettings(newIndexMeta("test", settings), Settings.EMPTY);
        return new DataFormatAwareMergePolicy(indexSettings.getMergePolicy(true), SHARD_ID);
    }

    /**
     * A shard's catalog: a merged segment takes the place of its first segment, refreshed segments come last, and
     * segments and merges take generations from one counter.
     */
    private final class Shard {
        static final long ROWS = 10;

        private final MockDataFormat format = new MockDataFormat();
        private final AtomicLong generations = new AtomicLong();
        private final List<Segment> segments = new ArrayList<>();

        Shard(int segmentCount) {
            for (int i = 0; i < segmentCount; i++) {
                refresh();
            }
        }

        synchronized Segment refresh() {
            return refresh(generations.incrementAndGet());
        }

        /** The generation of a writer opened now, refreshed later with {@link #refresh(long)}. */
        long openWriter() {
            return generations.incrementAndGet();
        }

        synchronized Segment refresh(long writerGeneration) {
            Segment segment = segment(writerGeneration, ROWS);
            segments.add(segment);
            return segment;
        }

        synchronized void apply(MergeResult result, OneMerge merge) {
            WriterFileSet files = result.getMergedWriterFileSet().get(format);
            int first = merge.getSegmentsToMerge().stream().mapToInt(segments::indexOf).min().orElseThrow();
            segments.removeAll(merge.getSegmentsToMerge());
            segments.add(first, segment(files.writerGeneration(), files.numRows()));
        }

        synchronized List<Segment> segments() {
            return List.copyOf(segments);
        }

        long rows() {
            return rows(segments());
        }

        static long rows(List<Segment> segments) {
            return segments.stream().flatMap(s -> s.dfGroupedSearchableFiles().values().stream()).mapToLong(WriterFileSet::numRows).sum();
        }

        Merger merger() {
            return input -> new MergeResult(Map.of(format, files(input.newWriterGeneration(), rows(input.segments()))));
        }

        MergeScheduler scheduler(DataFormatAwareMergePolicy policy, BiConsumer<MergeResult, OneMerge> applyMergeChanges) {
            return scheduler(policy, merger(), applyMergeChanges);
        }

        MergeScheduler scheduler(DataFormatAwareMergePolicy policy, Merger merger, BiConsumer<MergeResult, OneMerge> applyMergeChanges) {
            Supplier<GatedCloseable<CatalogSnapshot>> snapshots = () -> new GatedCloseable<>(
                new MockCatalogSnapshot(1L, segments(), format),
                () -> {}
            );
            MergeHandler handler = new MergeHandler(snapshots, merger, SHARD_ID, policy, policy, generations::incrementAndGet);
            return new MergeScheduler(handler, applyMergeChanges, () -> {}, SHARD_ID, mergeSchedulerSettings(), mockThreadPool());
        }

        private Segment segment(long generation, long rows) {
            return Segment.builder(generation).addSearchableFiles(format, files(generation, rows)).build();
        }

        private WriterFileSet files(long generation, long rows) {
            return new WriterFileSet("shard", generation, Set.of(), rows, 0L);
        }
    }
}
