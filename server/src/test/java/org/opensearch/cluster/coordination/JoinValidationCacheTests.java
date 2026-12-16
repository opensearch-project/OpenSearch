/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.coordination;

import org.opensearch.OpenSearchException;
import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class JoinValidationCacheTests extends OpenSearchTestCase {
    private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
    private final AtomicInteger serializations = new AtomicInteger();
    private final AtomicLong term = new AtomicLong(1);
    private final ThreadContext context = new ThreadContext(Settings.EMPTY);
    private final ClusterState state = ClusterState.builder(ClusterName.DEFAULT).build();

    private JoinValidationCache cache(Settings settings, ThreadContext context) {
        return new JoinValidationCache(
            settings,
            tasks::add,
            context,
            term::get,
            (s, v) -> new BytesArray("serialized-" + serializations.incrementAndGet())
        );
    }

    private PlainActionFuture<BytesReference> request(JoinValidationCache cache, ClusterState state, Version version) {
        final PlainActionFuture<BytesReference> result = new PlainActionFuture<>();
        cache.get(state, version, result);
        return result;
    }

    public void testConcurrentRequestsSerializeOnce() throws Exception {
        final ThreadPool pool = new TestThreadPool(getTestName());
        try (JoinValidationCache cache = cache(Settings.EMPTY, pool.getThreadContext())) {
            final List<PlainActionFuture<BytesReference>> futures = new ArrayList<>();
            final CountDownLatch submitted = new CountDownLatch(50);
            for (int i = 0; i < 50; i++) {
                final PlainActionFuture<BytesReference> future = new PlainActionFuture<>();
                futures.add(future);
                pool.generic().execute(() -> {
                    try {
                        cache.get(state, Version.CURRENT, future);
                    } finally {
                        submitted.countDown();
                    }
                });
            }
            assertTrue(submitted.await(10, TimeUnit.SECONDS));
            assertEquals(1, tasks.size());
            assertEquals(0, serializations.get());
            tasks.remove().run();
            final BytesReference bytes = futures.get(0).actionGet();
            for (PlainActionFuture<BytesReference> future : futures) {
                assertSame(bytes, future.actionGet());
            }
            assertSame(bytes, request(cache, state, Version.CURRENT).actionGet());
            assertEquals(1, serializations.get());
            assertTrue(tasks.isEmpty());
        } finally {
            terminate(pool);
        }
    }

    public void testStateIdentityProtocolAndTermAreIsolated() throws Exception {
        try (JoinValidationCache cache = cache(Settings.EMPTY, context)) {
            final PlainActionFuture<BytesReference> first = request(cache, state, Version.CURRENT);
            tasks.remove().run();
            final ClusterState differentState = ClusterState.builder(state).build();
            assertEquals(state.stateUUID(), differentState.stateUUID());
            assertEquals(state.version(), differentState.version());
            final PlainActionFuture<BytesReference> second = request(cache, differentState, Version.CURRENT);
            tasks.remove().run();
            assertNotSame(first.actionGet(), second.actionGet());
            final PlainActionFuture<BytesReference> differentProtocol = request(cache, differentState, Version.V_2_8_0);
            tasks.remove().run();
            assertNotSame(second.actionGet(), differentProtocol.actionGet());
            final int before = serializations.get();
            term.incrementAndGet();
            final PlainActionFuture<BytesReference> newTerm = request(cache, differentState, Version.CURRENT);
            tasks.remove().run();
            assertNotSame(second.actionGet(), newTerm.actionGet());
            assertEquals(before + 1, serializations.get());
        }
    }

    public void testFailedSerializationCanBeRetried() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 2)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        try (JoinValidationCache cache = new JoinValidationCache(settings, tasks::add, context, term::get, (s, v) -> {
            if (serializations.incrementAndGet() == 1) {
                throw new IOException("serialization failed");
            }
            return new BytesArray("ok");
        })) {
            final PlainActionFuture<BytesReference> first = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> second = request(cache, state, Version.CURRENT);
            tasks.remove().run();
            assertTrue(first.isDone());
            assertTrue(second.isDone());
            final Throwable firstFailure = expectThrows(ExecutionException.class, first::get).getCause();
            assertTrue(firstFailure instanceof IOException);
            assertEquals("serialization failed", firstFailure.getMessage());
            assertSame(firstFailure, expectThrows(ExecutionException.class, second::get).getCause());
            final PlainActionFuture<BytesReference> retry = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> sharedRetry = request(cache, state, Version.CURRENT);
            assertFalse(retry.isDone());
            assertFalse(sharedRetry.isDone());
            tasks.remove().run();
            assertEquals("ok", retry.actionGet().utf8ToString());
            assertSame(retry.actionGet(), sharedRetry.actionGet());
            assertEquals(2, serializations.get());
        }
    }

    public void testExecutorRejectionReleasesPendingSlot() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 1)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        try (JoinValidationCache cache = new JoinValidationCache(settings, command -> {
            if (serializations.getAndIncrement() == 0) {
                throw new OpenSearchRejectedExecutionException("queue full");
            }
            tasks.add(command);
        }, context, term::get, (s, v) -> new BytesArray("ok"))) {
            expectThrows(OpenSearchRejectedExecutionException.class, request(cache, state, Version.CURRENT)::actionGet);
            final PlainActionFuture<BytesReference> retry = request(cache, state, Version.CURRENT);
            tasks.remove().run();
            assertEquals("ok", retry.actionGet().utf8ToString());
        }
    }

    public void testPendingListenersAreBounded() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 2)
            .put(JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING.getKey(), 0)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            for (int attempt = 0; attempt < 2; attempt++) {
                final PlainActionFuture<BytesReference> first = request(cache, state, Version.CURRENT);
                final PlainActionFuture<BytesReference> shared = request(cache, state, Version.CURRENT);
                final PlainActionFuture<BytesReference> rejected = request(cache, state, Version.CURRENT);
                assertTrue("shared requests must still respect the pending listener limit", rejected.isDone());
                expectThrows(OpenSearchRejectedExecutionException.class, rejected::actionGet);
                assertEquals(1, tasks.size());
                tasks.remove().run();
                assertSame(first.actionGet(), shared.actionGet());
            }
            assertEquals(2, serializations.get());
        }
    }

    public void testInFlightSerializationsAreBounded() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 4)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 2)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            // Two distinct states start two distinct in-flight serializations and fill the bound.
            final ClusterState firstState = state;
            final ClusterState secondState = ClusterState.builder(state).build();
            final PlainActionFuture<BytesReference> first = request(cache, firstState, Version.CURRENT);
            final PlainActionFuture<BytesReference> second = request(cache, secondState, Version.CURRENT);
            // Sharing is allowed when serialization slots are full but listener slots remain available.
            final PlainActionFuture<BytesReference> shared = request(cache, firstState, Version.CURRENT);
            // A third distinct state would start a new serialization and is rejected while the bound is saturated.
            final ClusterState thirdState = ClusterState.builder(state).build();
            final OpenSearchRejectedExecutionException rejection = expectThrows(
                OpenSearchRejectedExecutionException.class,
                request(cache, thirdState, Version.CURRENT)::actionGet
            );
            assertEquals("too many pending join validation serializations", rejection.getMessage());
            assertEquals(2, tasks.size());
            tasks.remove().run();
            assertSame(first.actionGet(), shared.actionGet());
            // Completing one key releases its serialization slot and every listener slot that shared it.
            final PlainActionFuture<BytesReference> third = request(cache, thirdState, Version.CURRENT);
            final PlainActionFuture<BytesReference> thirdShared = request(cache, thirdState, Version.CURRENT);
            assertFalse(third.isDone());
            assertFalse(thirdShared.isDone());
            assertEquals(2, tasks.size());
            tasks.remove().run();
            tasks.remove().run();
            assertNotSame(first.actionGet(), second.actionGet());
            assertSame(third.actionGet(), thirdShared.actionGet());
        }
    }

    public void testPendingListenerLimitIsGlobal() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 3)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 4)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            final ClusterState otherState = ClusterState.builder(state).build();
            final PlainActionFuture<BytesReference> first = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> shared = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> other = request(cache, otherState, Version.CURRENT);
            for (ClusterState rejectedState : new ClusterState[] { state, otherState, ClusterState.builder(state).build() }) {
                final PlainActionFuture<BytesReference> rejected = request(cache, rejectedState, Version.CURRENT);
                assertTrue(rejected.isDone());
                final OpenSearchRejectedExecutionException failure = expectThrows(
                    OpenSearchRejectedExecutionException.class,
                    rejected::actionGet
                );
                assertEquals("too many pending join validation requests", failure.getMessage());
            }
            assertEquals(2, tasks.size());
            tasks.remove().run();
            assertSame(first.actionGet(), shared.actionGet());
            final PlainActionFuture<BytesReference> otherShared = request(cache, otherState, Version.CURRENT);
            final PlainActionFuture<BytesReference> third = request(cache, ClusterState.builder(state).build(), Version.CURRENT);
            assertFalse(otherShared.isDone());
            assertFalse(third.isDone());
            tasks.remove().run();
            tasks.remove().run();
            assertSame(other.actionGet(), otherShared.actionGet());
            assertNotNull(third.actionGet());
        }
    }

    public void testConcurrentSharedRequestsRespectListenerLimit() throws Exception {
        final int requestCount = 32;
        final int maxListeners = 8;
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), maxListeners)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        final ThreadPool pool = new TestThreadPool(getTestName());
        try (JoinValidationCache cache = cache(settings, pool.getThreadContext())) {
            final AtomicInteger responses = new AtomicInteger();
            final AtomicInteger failures = new AtomicInteger();
            final CountDownLatch submitted = new CountDownLatch(requestCount);
            for (int i = 0; i < requestCount; i++) {
                pool.generic().execute(() -> {
                    try {
                        cache.get(state, Version.CURRENT, ActionListener.wrap(bytes -> responses.incrementAndGet(), e -> {
                            assertTrue(e instanceof OpenSearchRejectedExecutionException);
                            failures.incrementAndGet();
                        }));
                    } finally {
                        submitted.countDown();
                    }
                });
            }
            assertTrue(submitted.await(10, TimeUnit.SECONDS));
            assertEquals(requestCount - maxListeners, failures.get());
            assertEquals(0, responses.get());
            assertEquals(1, tasks.size());
            tasks.remove().run();
            cache.close();
            assertEquals(1, serializations.get());
            assertEquals(maxListeners, responses.get());
            assertEquals(requestCount - maxListeners, failures.get());
        } finally {
            terminate(pool);
        }
    }

    public void testCacheHitDoesNotConsumePendingLimits() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 1)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            final PlainActionFuture<BytesReference> cached = request(cache, state, Version.CURRENT);
            tasks.remove().run();
            final PlainActionFuture<BytesReference> pending = request(cache, ClusterState.builder(state).build(), Version.CURRENT);
            assertSame(cached.actionGet(), request(cache, state, Version.CURRENT).actionGet());
            assertFalse(pending.isDone());
            assertEquals(1, tasks.size());
            expectThrows(
                OpenSearchRejectedExecutionException.class,
                request(cache, ClusterState.builder(state).build(), Version.CURRENT)::actionGet
            );
            tasks.remove().run();
            assertNotNull(pending.actionGet());
        }
    }

    public void testExecutorRejectionReleasesSharedListenerSlots() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 2)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        final AtomicReference<JoinValidationCache> reference = new AtomicReference<>();
        final AtomicReference<PlainActionFuture<BytesReference>> shared = new AtomicReference<>();
        final AtomicInteger submissions = new AtomicInteger();
        try (JoinValidationCache cache = new JoinValidationCache(settings, command -> {
            if (submissions.getAndIncrement() == 0) {
                shared.set(request(reference.get(), state, Version.CURRENT));
                throw new OpenSearchRejectedExecutionException("queue full");
            }
            tasks.add(command);
        }, context, term::get, (s, v) -> new BytesArray("ok"))) {
            reference.set(cache);
            final OpenSearchRejectedExecutionException failure = expectThrows(
                OpenSearchRejectedExecutionException.class,
                request(cache, state, Version.CURRENT)::actionGet
            );
            assertTrue(shared.get().isDone());
            assertSame(failure, expectThrows(OpenSearchRejectedExecutionException.class, shared.get()::actionGet));
            final PlainActionFuture<BytesReference> retry = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> sharedRetry = request(cache, state, Version.CURRENT);
            assertFalse(retry.isDone());
            assertFalse(sharedRetry.isDone());
            assertEquals(1, tasks.size());
            tasks.remove().run();
            assertSame(retry.actionGet(), sharedRetry.actionGet());
        }
    }

    public void testDedicatedExecutorRejectsWhenFullWithoutBlockingGeneric() throws Exception {
        final ThreadPool pool = new TestThreadPool(
            getTestName(),
            Settings.builder().put("thread_pool.join_validation.size", 1).put("thread_pool.join_validation.queue_size", 1).build()
        );
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        try (
            JoinValidationCache cache = new JoinValidationCache(
                Settings.EMPTY,
                pool.executor(ThreadPool.Names.JOIN_VALIDATION),
                pool.getThreadContext(),
                term::get,
                (s, v) -> {
                    started.countDown();
                    try {
                        if (release.await(10, TimeUnit.SECONDS) == false) {
                            throw new IOException("timed out waiting for test release");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                    serializations.incrementAndGet();
                    return new BytesArray("ok");
                }
            )
        ) {
            final PlainActionFuture<BytesReference> running = request(cache, state, Version.CURRENT);
            assertTrue(started.await(10, TimeUnit.SECONDS));
            final PlainActionFuture<BytesReference> queued = request(cache, ClusterState.builder(state).build(), Version.CURRENT);
            final ClusterState rejectedState = ClusterState.builder(state).build();
            expectThrows(OpenSearchRejectedExecutionException.class, request(cache, rejectedState, Version.CURRENT)::actionGet);
            final PlainActionFuture<Void> genericResponse = new PlainActionFuture<>();
            pool.generic().execute(() -> genericResponse.onResponse(null));
            genericResponse.get(10, TimeUnit.SECONDS);
            assertEquals(0, serializations.get());
            release.countDown();
            assertEquals("ok", running.get(10, TimeUnit.SECONDS).utf8ToString());
            assertEquals("ok", queued.get(10, TimeUnit.SECONDS).utf8ToString());
            assertEquals("ok", request(cache, rejectedState, Version.CURRENT).get(10, TimeUnit.SECONDS).utf8ToString());
            assertEquals(3, serializations.get());
        } finally {
            release.countDown();
            terminate(pool);
        }
    }

    public void testCacheEntryAndByteLimits() throws Exception {
        for (Settings settings : new Settings[] {
            Settings.builder().put(JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING.getKey(), 1).build(),
            Settings.builder().put(JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING.getKey(), "12b").build() }) {
            try (JoinValidationCache cache = cache(settings, context)) {
                final PlainActionFuture<BytesReference> first = request(cache, state, Version.CURRENT);
                tasks.remove().run();
                final ClusterState another = ClusterState.builder(state).build();
                request(cache, another, Version.CURRENT);
                tasks.remove().run();
                final PlainActionFuture<BytesReference> evicted = request(cache, state, Version.CURRENT);
                assertFalse(evicted.isDone());
                tasks.remove().run();
                assertNotSame(first.actionGet(), evicted.actionGet());
            }
        }
    }

    public void testOversizedResultStillValidatesWithoutCaching() throws Exception {
        final Settings settings = Settings.builder().put(JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING.getKey(), "0b").build();
        try (JoinValidationCache cache = cache(settings, context)) {
            for (int i = 0; i < 2; i++) {
                final PlainActionFuture<BytesReference> result = request(cache, state, Version.CURRENT);
                assertFalse(result.isDone());
                tasks.remove().run();
                assertNotNull(result.actionGet());
            }
            assertEquals(2, serializations.get());
        }
    }

    public void testTermChangeRejectsQueuedWorkAndAllowsRetry() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 2)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 1)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            final PlainActionFuture<BytesReference> stale = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> sharedStale = request(cache, state, Version.CURRENT);
            term.incrementAndGet();
            tasks.remove().run();
            expectThrows(CoordinationStateRejectedException.class, stale::actionGet);
            expectThrows(CoordinationStateRejectedException.class, sharedStale::actionGet);
            assertEquals(0, serializations.get());
            final PlainActionFuture<BytesReference> retry = request(cache, state, Version.CURRENT);
            final PlainActionFuture<BytesReference> sharedRetry = request(cache, state, Version.CURRENT);
            assertFalse(retry.isDone());
            assertFalse(sharedRetry.isDone());
            tasks.remove().run();
            assertNotNull(retry.actionGet());
            assertSame(retry.actionGet(), sharedRetry.actionGet());
        }
    }

    public void testTermChangeDuringSerializationRejectsResult() throws Exception {
        try (JoinValidationCache cache = new JoinValidationCache(Settings.EMPTY, tasks::add, context, term::get, (s, v) -> {
            term.incrementAndGet();
            return new BytesArray("obsolete");
        })) {
            final PlainActionFuture<BytesReference> result = request(cache, state, Version.CURRENT);
            tasks.remove().run();
            expectThrows(CoordinationStateRejectedException.class, result::actionGet);
        }
    }

    public void testCloseCompletesPendingRequestsOnce() throws Exception {
        final Settings settings = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 3)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 2)
            .build();
        try (JoinValidationCache cache = cache(settings, context)) {
            final AtomicInteger responses = new AtomicInteger();
            final AtomicInteger failures = new AtomicInteger();
            for (ClusterState pendingState : new ClusterState[] { state, state, ClusterState.builder(state).build() }) {
                cache.get(
                    pendingState,
                    Version.CURRENT,
                    ActionListener.wrap(bytes -> responses.incrementAndGet(), e -> failures.incrementAndGet())
                );
            }
            assertEquals(2, tasks.size());
            cache.close();
            tasks.remove().run();
            tasks.remove().run();
            cache.close();
            assertEquals(0, serializations.get());
            assertEquals(0, responses.get());
            assertEquals(3, failures.get());
            expectThrows(OpenSearchRejectedExecutionException.class, request(cache, state, Version.CURRENT)::actionGet);
        }
    }

    public void testCloseNotifiesOtherListenersWhenOneThrows() throws Exception {
        try (JoinValidationCache cache = cache(Settings.EMPTY, context)) {
            IllegalStateException listenerFailure = new IllegalStateException("join failure listener threw");
            cache.get(
                state,
                Version.CURRENT,
                ActionListener.wrap(bytes -> fail("unexpected success"), failure -> { throw listenerFailure; })
            );
            PlainActionFuture<BytesReference> other = request(cache, state, Version.CURRENT);
            assertSame(listenerFailure, expectThrows(OpenSearchException.class, cache::close).getCause());
            expectThrows(OpenSearchRejectedExecutionException.class, other::actionGet);
            tasks.remove().run();
            assertEquals(0, serializations.get());
        }
    }

    public void testEachListenerRestoresItsOwnContext() throws Exception {
        try (JoinValidationCache cache = cache(Settings.EMPTY, context)) {
            final AtomicInteger responses = new AtomicInteger();
            for (String id : new String[] { "first", "second" }) {
                try (ThreadContext.StoredContext ignored = context.stashContext()) {
                    context.putHeader("request-id", id);
                    cache.get(state, Version.CURRENT, ActionListener.wrap(bytes -> {
                        assertEquals(id, context.getHeader("request-id"));
                        responses.incrementAndGet();
                    }, e -> fail(e.toString())));
                }
            }
            tasks.remove().run();
            assertEquals(2, responses.get());
            assertNull(context.getHeader("request-id"));
        }
    }

    public void testCloseDuringSerializationDoesNotDeliverStaleResult() throws Exception {
        final AtomicReference<JoinValidationCache> reference = new AtomicReference<>();
        final AtomicInteger responses = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();
        try (JoinValidationCache cache = new JoinValidationCache(Settings.EMPTY, tasks::add, context, term::get, (s, v) -> {
            reference.get().close();
            return new BytesArray("obsolete");
        })) {
            reference.set(cache);
            cache.get(state, Version.CURRENT, ActionListener.wrap(bytes -> responses.incrementAndGet(), e -> failures.incrementAndGet()));
            tasks.remove().run();
            assertEquals(0, responses.get());
            assertEquals(1, failures.get());
            expectThrows(OpenSearchRejectedExecutionException.class, request(cache, state, Version.CURRENT)::actionGet);
        }
    }

    public void testSettingsRegisteredAndValidated() {
        assertTrue(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS.contains(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING));
        assertTrue(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS.contains(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING));
        assertTrue(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS.contains(JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING));
        assertTrue(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS.contains(JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING));
        assertEquals(1024, JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.get(Settings.EMPTY).intValue());
        assertEquals(1024, JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.get(Settings.EMPTY).intValue());
        for (int invalid : new int[] { 0, -1 }) {
            expectThrows(
                IllegalArgumentException.class,
                () -> JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.get(
                    Settings.builder().put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), invalid).build()
                )
            );
        }
        final Settings independentLimits = Settings.builder()
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 8)
            .put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.getKey(), 2)
            .build();
        assertEquals(8, JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.get(independentLimits).intValue());
        assertEquals(2, JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.get(independentLimits).intValue());
        expectThrows(
            IllegalArgumentException.class,
            () -> JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.get(
                Settings.builder().put(JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.getKey(), 0).build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING.get(
                Settings.builder().put(JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING.getKey(), -1).build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING.get(
                Settings.builder().put(JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING.getKey(), "-1b").build()
            )
        );
    }
}
