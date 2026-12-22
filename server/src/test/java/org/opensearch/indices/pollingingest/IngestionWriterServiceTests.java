/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.index.IngestionWriterFactory;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class IngestionWriterServiceTests extends OpenSearchTestCase {

    private final CountingFactory factory = new CountingFactory();
    private final AtomicLong nanoTime = new AtomicLong();
    // the cluster state the service builds writers from
    private volatile ClusterState current = state(List.of());

    /** Puts indices into the current cluster state, replacing any with the same name, and returns the first. */
    private IndexMetadata publish(IndexMetadata... indices) {
        Metadata.Builder metadata = Metadata.builder(current.metadata());
        for (IndexMetadata index : indices) {
            metadata.put(index, false);
        }
        current = ClusterState.builder(current).metadata(metadata).build();
        return indices[0];
    }

    /** Sets the current cluster state to exactly these indices and tells the service, as the cluster applier does. */
    private void apply(IngestionWriterService service, List<IndexMetadata> indices) {
        ClusterState previous = current;
        current = state(indices);
        service.clusterChanged(new ClusterChangedEvent("test", current, previous));
    }

    public void testCreatesAWriterOnceAndReusesIt() {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            IngestionWriter writer = get(service, index);
            assertSame(writer, get(service, index));
            assertEquals(1, factory.writers.size());
        }
    }

    public void testRejectsIndicesThatCannotBeWritten() {
        try (IngestionWriterService service = service()) {
            IndexMetadata pushBased = IndexMetadata.builder("push")
                .settings(Settings.builder().put(baseSettings("uuid")))
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
            publish(pushBased);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> get(service, pushBased));
            assertEquals("index [push] is not a pull-based index", e.getMessage());

            IndexMetadata notEnabled = publish(
                index(
                    "disabled",
                    "uuid2",
                    1,
                    Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build()
                )
            );
            e = expectThrows(IllegalArgumentException.class, () -> get(service, notEnabled));
            assertEquals(
                "index [disabled] does not accept writes; set [index.ingestion_source.write.enabled] to true to enable them",
                e.getMessage()
            );

            IndexMetadata noWriter = publish(
                index("kafka", "uuid3", 1, Settings.builder().put(IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.getKey(), "kafka").build())
            );
            e = expectThrows(IllegalArgumentException.class, () -> get(service, noWriter));
            assertEquals("ingestion source type [kafka] of index [kafka] does not support writes", e.getMessage());
            assertTrue(factory.writers.isEmpty());
        }
    }

    public void testAFailedCreateIsRememberedBriefly() {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            factory.failNext.set(true);
            IllegalStateException first = expectThrows(IllegalStateException.class, () -> get(service, index));
            assertEquals(1, factory.attempts.get());

            // requests right after it fail fast with the same error, without trying again
            IllegalStateException again = expectThrows(IllegalStateException.class, () -> get(service, index));
            assertSame(first, again);
            assertEquals(1, factory.attempts.get());

            // once the delay has passed the next request tries again
            nanoTime.addAndGet(IngestionWriterService.CREATE_RETRY_DELAY.nanos());
            assertNotNull(get(service, index));
            assertEquals(2, factory.attempts.get());
            assertEquals(1, factory.writers.size());
        }
    }

    public void testAChangedWriterConfigIsTriedAtOnce() {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            factory.failNext.set(true);
            expectThrows(IllegalStateException.class, () -> get(service, index));
            // fixing the writer settings does not wait for the delay
            IndexMetadata fixed = publish(
                index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build())
            );
            assertNotNull(get(service, fixed));
            assertEquals(2, factory.attempts.get());
        }
    }

    public void testConcurrentFirstWritesCreateOneWriter() throws Exception {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            int threads = 8;
            CyclicBarrier barrier = new CyclicBarrier(threads);
            List<Thread> started = new ArrayList<>();
            List<IngestionWriter> seen = Collections.synchronizedList(new ArrayList<>());
            for (int i = 0; i < threads; i++) {
                Thread t = new Thread(() -> {
                    try {
                        barrier.await();
                        seen.add(get(service, index));
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
                t.start();
                started.add(t);
            }
            for (Thread t : started) {
                t.join();
            }
            assertEquals(threads, seen.size());
            assertEquals(1, factory.writers.size());
            assertTrue(seen.stream().allMatch(w -> w == factory.writers.get(0)));
        }
    }

    public void testAWriterParamChangeCreatesANewWriterAndClosesTheOld() {
        try (IngestionWriterService service = service()) {
            IngestionWriter first = get(service, publish(index("test", "uuid", 1, Settings.EMPTY)));
            IngestionWriter second = get(
                service,
                publish(index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()))
            );
            assertNotSame(first, second);
            assertTrue(factory.writers.get(0).closed.get());
            assertFalse(factory.writers.get(1).closed.get());
        }
    }

    public void testOtherSettingChangesKeepTheWriter() {
        try (IngestionWriterService service = service()) {
            IngestionWriter first = get(service, publish(index("test", "uuid", 1, Settings.EMPTY)));
            IndexMetadata changed = publish(
                index(
                    "test",
                    "uuid",
                    2,
                    Settings.builder().put(IndexMetadata.INGESTION_SOURCE_ERROR_STRATEGY_SETTING.getKey(), "block").build()
                )
            );
            assertSame(first, get(service, changed));

            apply(service, List.of(changed));
            assertSame(first, get(service, changed));
            assertFalse(factory.writers.get(0).closed.get());
        }
    }

    public void testWritersAreBuiltFromTheCurrentClusterState() {
        try (IngestionWriterService service = service()) {
            IndexMetadata old = index("test", "uuid", 1, Settings.EMPTY);
            publish(index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()));
            // a request holding older metadata gets a writer for the current settings
            get(service, old);
            assertEquals(1, factory.writers.size());
            assertEquals("all", factory.lastMetadata.getIngestionSource().getWriteParams().get("acks"));
        }
    }

    public void testARequestWithStaleMetadataCannotRecreateARemovedWriter() {
        try (IngestionWriterService service = service()) {
            IndexMetadata deleted = publish(index("deleted", "uuid1", 1, Settings.EMPTY));
            IndexMetadata disabled = publish(index("disabled", "uuid2", 1, Settings.EMPTY));
            get(service, deleted);
            get(service, disabled);

            apply(
                service,
                List.of(
                    index(
                        "disabled",
                        "uuid2",
                        2,
                        Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build()
                    )
                )
            );
            assertTrue(factory.writers.get(0).closed.get());
            assertTrue(factory.writers.get(1).closed.get());

            // requests that read the metadata before the change do not bring the writers back
            expectThrows(IndexNotFoundException.class, () -> get(service, deleted));
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> get(service, disabled));
            assertThat(e.getMessage(), containsString("does not accept writes"));
            assertEquals(2, factory.writers.size());
        }
    }

    public void testAWriterBuiltWhileTheIndexIsDeletedIsNotKept() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        raceWithClusterChange(index, List.of(), IndexNotFoundException.class);
    }

    public void testAWriterBuiltWhileWritesAreDisabledIsNotKept() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        IndexMetadata disabled = index(
            "test",
            "uuid",
            2,
            Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build()
        );
        raceWithClusterChange(index, List.of(disabled), IllegalArgumentException.class);
    }

    /**
     * Applies a cluster change while a writer for the index is being created, as the cluster applier can, and checks
     * that the writer is closed and not kept.
     */
    private void raceWithClusterChange(IndexMetadata index, List<IndexMetadata> changed, Class<? extends Exception> expected)
        throws Exception {
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        factory.beforeCreate = metadata -> {
            creating.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        };
        try (IngestionWriterService service = service()) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread request = new Thread(() -> {
                try {
                    get(service, index);
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            request.start();
            try {
                assertTrue(creating.await(10, TimeUnit.SECONDS));
                apply(service, changed);
            } finally {
                // always let the request finish, so a failure above is reported instead of a leaked thread
                release.countDown();
                request.join(10_000);
            }
            assertFalse("request thread did not finish", request.isAlive());
            assertThat(failure.get(), instanceOf(expected));
            assertEquals(1, factory.writers.size());
            assertTrue("the writer built from the old state is closed", factory.writers.get(0).closed.get());
            factory.beforeCreate = metadata -> {};
            // and it is not handed out later
            expectThrows(expected, () -> get(service, index));
            assertEquals(1, factory.writers.size());
        }
    }

    public void testCreatingAWriterDoesNotBlockOtherIndices() throws Exception {
        // the same String.hashCode, so the same bin of the writers map
        IndexMetadata slow = index("slow", "AaAa", 1, Settings.EMPTY);
        IndexMetadata other = index("other", "BBBB", 1, Settings.EMPTY);
        IndexMetadata dropped = index("dropped", "AaBB", 1, Settings.EMPTY);
        publish(slow, other, dropped);
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (IngestionWriterService service = service()) {
            get(service, dropped);
            factory.beforeCreate = metadata -> {
                if (metadata.getIndex().getName().equals("slow")) {
                    creating.countDown();
                    try {
                        assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            };
            Thread request = new Thread(() -> get(service, slow));
            request.start();
            try {
                assertTrue(creating.await(10, TimeUnit.SECONDS));
                // while the slow writer is being created, a first write to another index and a cluster change do not wait
                assertCompletes(() -> get(service, other));
                assertCompletes(() -> apply(service, List.of(slow, other)));
                assertTrue("the dropped index's writer is closed", factory.writers.get(0).closed.get());
            } finally {
                release.countDown();
                request.join(10_000);
            }
            assertFalse(request.isAlive());
            assertEquals(3, factory.writers.size());
        }
    }

    private static void assertCompletes(Runnable runnable) throws InterruptedException {
        Thread thread = new Thread(runnable);
        thread.start();
        thread.join(2_000);
        assertFalse("blocked while another index's writer was being created", thread.isAlive());
    }

    public void testClusterChangesCloseWritersThatAreNoLongerValid() {
        try (IngestionWriterService service = service()) {
            IndexMetadata deleted = index("deleted", "uuid1", 1, Settings.EMPTY);
            IndexMetadata recreated = index("recreated", "uuid2", 1, Settings.EMPTY);
            IndexMetadata disabled = index("disabled", "uuid3", 1, Settings.EMPTY);
            IndexMetadata paramsChanged = index("params", "uuid4", 1, Settings.EMPTY);
            IndexMetadata unchanged = index("unchanged", "uuid5", 1, Settings.EMPTY);
            publish(deleted, recreated, disabled, paramsChanged, unchanged);
            for (IndexMetadata index : List.of(deleted, recreated, disabled, paramsChanged, unchanged)) {
                get(service, index);
            }

            apply(
                service,
                List.of(
                    index("recreated", "uuid2-new", 1, Settings.EMPTY),
                    index(
                        "disabled",
                        "uuid3",
                        2,
                        Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build()
                    ),
                    index("params", "uuid4", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()),
                    unchanged
                )
            );

            assertTrue(factory.writers.get(0).closed.get());
            assertTrue(factory.writers.get(1).closed.get());
            assertTrue(factory.writers.get(2).closed.get());
            assertTrue(factory.writers.get(3).closed.get());
            assertFalse(factory.writers.get(4).closed.get());

            // the recreated index gets its own writer
            IngestionWriter forRecreated = get(service, index("recreated", "uuid2-new", 1, Settings.EMPTY));
            assertNotSame(factory.writers.get(1), forRecreated);
        }
    }

    public void testCloseClosesAllWritersAndRefusesNewOnes() {
        IngestionWriterService service = service();
        get(service, publish(index("a", "uuid1", 1, Settings.EMPTY)));
        get(service, publish(index("b", "uuid2", 1, Settings.EMPTY)));
        service.close();
        assertTrue(factory.writers.stream().allMatch(w -> w.closed.get()));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> get(service, publish(index("c", "uuid3", 1, Settings.EMPTY)))
        );
        assertEquals("ingestion writer service is closed", e.getMessage());
    }

    public void testCreatingAndClosingRunOnTheGivenExecutor() throws Exception {
        List<Runnable> pending = new ArrayList<>();
        try (
            IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, pending::add, nanoTime::get)
        ) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            PlainActionFuture<IngestionWriter> future = new PlainActionFuture<>();
            service.getWriter(index, future);
            // the writer is created only when the executor runs the creation
            assertFalse(future.isDone());
            assertEquals(1, pending.size());
            pending.remove(0).run();
            assertSame(factory.writers.get(0), future.get(10, TimeUnit.SECONDS));

            apply(service, List.of());
            assertFalse(factory.writers.get(0).closed.get());
            assertEquals(1, pending.size());
            pending.remove(0).run();
            assertTrue(factory.writers.get(0).closed.get());
        }
    }

    public void testRequestsWaitingForACreationShareItsWriter() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        CountDownLatch release = new CountDownLatch(1);
        factory.beforeCreate = metadata -> await(release);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, executor, nanoTime::get)) {
            List<PlainActionFuture<IngestionWriter>> waiting = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                PlainActionFuture<IngestionWriter> future = new PlainActionFuture<>();
                // returns at once: the creation runs on the executor
                service.getWriter(index, future);
                waiting.add(future);
            }
            assertFalse(waiting.get(0).isDone());
            release.countDown();
            List<IngestionWriter> received = new ArrayList<>();
            for (PlainActionFuture<IngestionWriter> future : waiting) {
                received.add(future.get(10, TimeUnit.SECONDS));
            }
            assertEquals(1, factory.writers.size());
            for (IngestionWriter writer : received) {
                assertSame(factory.writers.get(0), writer);
            }
            assertEquals(1, factory.attempts.get());
        } finally {
            terminate(executor);
        }
    }

    public void testAFailedCreationFailsEveryWaitingRequest() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        CountDownLatch release = new CountDownLatch(1);
        factory.beforeCreate = metadata -> await(release);
        factory.failNext.set(true);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, executor, nanoTime::get)) {
            PlainActionFuture<IngestionWriter> first = new PlainActionFuture<>();
            PlainActionFuture<IngestionWriter> second = new PlainActionFuture<>();
            service.getWriter(index, first);
            service.getWriter(index, second);
            release.countDown();
            Exception e1 = expectThrows(Exception.class, () -> first.get(10, TimeUnit.SECONDS));
            Exception e2 = expectThrows(Exception.class, () -> second.get(10, TimeUnit.SECONDS));
            assertSame(e1.getCause(), e2.getCause());
            assertEquals("cannot create writer", e1.getCause().getMessage());
            assertEquals(1, factory.attempts.get());
        } finally {
            terminate(executor);
        }
    }

    public void testAnErrorWhileCreatingDoesNotLeaveRequestsWaiting() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        factory.beforeCreate = metadata -> { throw new NoClassDefFoundError("org/example/MissingClass"); };
        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        // the error is rethrown on the creating thread, as before
        Executor executor = command -> {
            Thread thread = new Thread(command);
            thread.setUncaughtExceptionHandler((t, e) -> uncaught.set(e));
            thread.start();
        };
        try (IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, executor, nanoTime::get)) {
            PlainActionFuture<IngestionWriter> future = new PlainActionFuture<>();
            service.getWriter(index, future);
            Exception e = expectThrows(Exception.class, () -> future.get(10, TimeUnit.SECONDS));
            assertThat(e.getCause(), instanceOf(IllegalStateException.class));
            assertThat(e.getCause().getCause(), instanceOf(NoClassDefFoundError.class));
            assertBusy(() -> assertThat(uncaught.get(), instanceOf(NoClassDefFoundError.class)));
        }
    }

    public void testARequestThatStopsWaitingIsRemoved() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        CountDownLatch release = new CountDownLatch(1);
        factory.beforeCreate = metadata -> await(release);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, executor, nanoTime::get)) {
            PlainActionFuture<IngestionWriter> timedOut = new PlainActionFuture<>();
            PlainActionFuture<IngestionWriter> alsoTimedOut = new PlainActionFuture<>();
            PlainActionFuture<IngestionWriter> stillWaiting = new PlainActionFuture<>();
            Runnable stop = service.getWriter(index, timedOut);
            Runnable alsoStop = service.getWriter(index, alsoTimedOut);
            service.getWriter(index, stillWaiting);
            assertEquals(3, service.waitingRequests(index.getIndex()));

            // as when their requests time out: they no longer hold on to their documents
            stop.run();
            alsoStop.run();
            assertEquals(1, service.waitingRequests(index.getIndex()));

            release.countDown();
            IngestionWriter received = stillWaiting.get(10, TimeUnit.SECONDS);
            assertEquals(1, factory.writers.size());
            assertSame(factory.writers.get(0), received);
            assertFalse("a request that stopped waiting is not answered", timedOut.isDone());
            assertFalse(alsoTimedOut.isDone());
            assertEquals(0, service.waitingRequests(index.getIndex()));
            // stopping after the answer changes nothing
            stop.run();
        } finally {
            terminate(executor);
        }
    }

    public void testRequestsThatStopWaitingWhileMovingToANewHolderAreRemoved() throws Exception {
        IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseRest = new CountDownLatch(1);
        AtomicInteger creations = new AtomicInteger();
        factory.beforeCreate = metadata -> await(creations.incrementAndGet() == 1 ? releaseFirst : releaseRest);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(2);
        try (IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, executor, nanoTime::get)) {
            List<Runnable> stops = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                stops.add(service.getWriter(index, new PlainActionFuture<>()));
            }
            assertBusy(() -> assertEquals(1, creations.get()));
            // a writer param change drops the holder being created, so its requests move to a new one
            apply(
                service,
                List.of(index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()))
            );
            // the requests time out while the finished creation moves them, on another thread
            CyclicBarrier start = new CyclicBarrier(2);
            Thread stopper = new Thread(() -> {
                try {
                    start.await();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                stops.forEach(Runnable::run);
            });
            stopper.start();
            start.await();
            releaseFirst.countDown();
            stopper.join(10_000);
            assertFalse(stopper.isAlive());
            // the first creation task has answered and moved every request
            assertBusy(() -> assertTrue(executor.getCompletedTaskCount() >= 1));
            assertEquals("every request that stopped waiting is removed", 0, service.waitingRequests(index.getIndex()));
        } finally {
            releaseRest.countDown();
            terminate(executor);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /** Gets the writer as a request does, failing with the error the listener gets. */
    private static IngestionWriter get(IngestionWriterService service, IndexMetadata index) {
        PlainActionFuture<IngestionWriter> future = new PlainActionFuture<>();
        service.getWriter(index, future);
        // bounded, so a request that is never answered fails the test instead of hanging the suite
        return future.actionGet(10, TimeUnit.SECONDS);
    }

    private IngestionWriterService service() {
        return new IngestionWriterService(Map.of("FILE", factory), () -> current, Runnable::run, nanoTime::get);
    }

    private static Settings baseSettings(String uuid) {
        return Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
            .build();
    }

    private static IndexMetadata index(String name, String uuid, long settingsVersion, Settings extra) {
        Settings settings = Settings.builder()
            .put(baseSettings(uuid))
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put(IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.getKey(), "file")
            .put("index.ingestion_source.param.stream", "stream")
            .put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), true)
            .put(extra)
            .build();
        return IndexMetadata.builder(name)
            .settings(settings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .settingsVersion(settingsVersion)
            .build();
    }

    private static ClusterState state(List<IndexMetadata> indices) {
        Metadata.Builder metadata = Metadata.builder();
        indices.forEach(index -> metadata.put(index, false));
        return ClusterState.builder(new ClusterName("test")).metadata(metadata).build();
    }

    private static class CountingFactory implements IngestionWriterFactory {
        final List<CountingWriter> writers = Collections.synchronizedList(new ArrayList<>());
        final AtomicBoolean failNext = new AtomicBoolean();
        volatile IndexMetadata lastMetadata;
        volatile Consumer<IndexMetadata> beforeCreate = metadata -> {};
        final AtomicInteger attempts = new AtomicInteger();

        @Override
        public IngestionWriter createWriter(IndexMetadata indexMetadata) {
            attempts.incrementAndGet();
            beforeCreate.accept(indexMetadata);
            lastMetadata = indexMetadata;
            if (failNext.getAndSet(false)) {
                throw new IllegalStateException("cannot create writer");
            }
            CountingWriter writer = new CountingWriter();
            writers.add(writer);
            return writer;
        }
    }

    private static class CountingWriter implements IngestionWriter {
        final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public void write(int partition, String key, byte[] message, ActionListener<IngestionShardPointer> listener) {
            listener.onResponse(null);
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }
}
