/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.opensearch.Version;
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
            IngestionWriter writer = service.getWriter(index);
            assertSame(writer, service.getWriter(index));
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
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> service.getWriter(pushBased));
            assertEquals("index [push] is not a pull-based index", e.getMessage());

            IndexMetadata notEnabled = publish(
                index(
                    "disabled",
                    "uuid2",
                    1,
                    Settings.builder().put(IndexMetadata.INGESTION_SOURCE_WRITE_ENABLED_SETTING.getKey(), false).build()
                )
            );
            e = expectThrows(IllegalArgumentException.class, () -> service.getWriter(notEnabled));
            assertEquals(
                "index [disabled] does not accept writes; set [index.ingestion_source.write.enabled] to true to enable them",
                e.getMessage()
            );

            IndexMetadata noWriter = publish(
                index("kafka", "uuid3", 1, Settings.builder().put(IndexMetadata.INGESTION_SOURCE_TYPE_SETTING.getKey(), "kafka").build())
            );
            e = expectThrows(IllegalArgumentException.class, () -> service.getWriter(noWriter));
            assertEquals("ingestion source type [kafka] of index [kafka] does not support writes", e.getMessage());
            assertTrue(factory.writers.isEmpty());
        }
    }

    public void testAFailedCreateIsRememberedBriefly() {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            factory.failNext.set(true);
            IllegalStateException first = expectThrows(IllegalStateException.class, () -> service.getWriter(index));
            assertEquals(1, factory.attempts.get());

            // requests right after it fail fast with the same error, without trying again
            IllegalStateException again = expectThrows(IllegalStateException.class, () -> service.getWriter(index));
            assertSame(first, again);
            assertEquals(1, factory.attempts.get());

            // once the delay has passed the next request tries again
            nanoTime.addAndGet(IngestionWriterService.CREATE_RETRY_DELAY.nanos());
            assertNotNull(service.getWriter(index));
            assertEquals(2, factory.attempts.get());
            assertEquals(1, factory.writers.size());
        }
    }

    public void testAChangedWriterConfigIsTriedAtOnce() {
        try (IngestionWriterService service = service()) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            factory.failNext.set(true);
            expectThrows(IllegalStateException.class, () -> service.getWriter(index));
            // fixing the writer settings does not wait for the delay
            IndexMetadata fixed = publish(
                index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build())
            );
            assertNotNull(service.getWriter(fixed));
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
                        seen.add(service.getWriter(index));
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
            IngestionWriter first = service.getWriter(publish(index("test", "uuid", 1, Settings.EMPTY)));
            IngestionWriter second = service.getWriter(
                publish(index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()))
            );
            assertNotSame(first, second);
            assertTrue(factory.writers.get(0).closed.get());
            assertFalse(factory.writers.get(1).closed.get());
        }
    }

    public void testOtherSettingChangesKeepTheWriter() {
        try (IngestionWriterService service = service()) {
            IngestionWriter first = service.getWriter(publish(index("test", "uuid", 1, Settings.EMPTY)));
            IndexMetadata changed = publish(
                index(
                    "test",
                    "uuid",
                    2,
                    Settings.builder().put(IndexMetadata.INGESTION_SOURCE_ERROR_STRATEGY_SETTING.getKey(), "block").build()
                )
            );
            assertSame(first, service.getWriter(changed));

            apply(service, List.of(changed));
            assertSame(first, service.getWriter(changed));
            assertFalse(factory.writers.get(0).closed.get());
        }
    }

    public void testWritersAreBuiltFromTheCurrentClusterState() {
        try (IngestionWriterService service = service()) {
            IndexMetadata old = index("test", "uuid", 1, Settings.EMPTY);
            publish(index("test", "uuid", 2, Settings.builder().put("index.ingestion_source.write.param.acks", "all").build()));
            // a request holding older metadata gets a writer for the current settings
            service.getWriter(old);
            assertEquals(1, factory.writers.size());
            assertEquals("all", factory.lastMetadata.getIngestionSource().getWriteParams().get("acks"));
        }
    }

    public void testARequestWithStaleMetadataCannotRecreateARemovedWriter() {
        try (IngestionWriterService service = service()) {
            IndexMetadata deleted = publish(index("deleted", "uuid1", 1, Settings.EMPTY));
            IndexMetadata disabled = publish(index("disabled", "uuid2", 1, Settings.EMPTY));
            service.getWriter(deleted);
            service.getWriter(disabled);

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
            expectThrows(IndexNotFoundException.class, () -> service.getWriter(deleted));
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> service.getWriter(disabled));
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
                    service.getWriter(index);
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
            expectThrows(expected, () -> service.getWriter(index));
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
            service.getWriter(dropped);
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
            Thread request = new Thread(() -> service.getWriter(slow));
            request.start();
            try {
                assertTrue(creating.await(10, TimeUnit.SECONDS));
                // while the slow writer is being created, a first write to another index and a cluster change do not wait
                assertCompletes(() -> service.getWriter(other));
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
                service.getWriter(index);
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
            IngestionWriter forRecreated = service.getWriter(index("recreated", "uuid2-new", 1, Settings.EMPTY));
            assertNotSame(factory.writers.get(1), forRecreated);
        }
    }

    public void testCloseClosesAllWritersAndRefusesNewOnes() {
        IngestionWriterService service = service();
        service.getWriter(publish(index("a", "uuid1", 1, Settings.EMPTY)));
        service.getWriter(publish(index("b", "uuid2", 1, Settings.EMPTY)));
        service.close();
        assertTrue(factory.writers.stream().allMatch(w -> w.closed.get()));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> service.getWriter(publish(index("c", "uuid3", 1, Settings.EMPTY)))
        );
        assertEquals("ingestion writer service is closed", e.getMessage());
    }

    public void testClosingRunsOnTheGivenExecutor() throws Exception {
        List<Runnable> pending = new ArrayList<>();
        try (
            IngestionWriterService service = new IngestionWriterService(Map.of("FILE", factory), () -> current, pending::add, nanoTime::get)
        ) {
            IndexMetadata index = publish(index("test", "uuid", 1, Settings.EMPTY));
            service.getWriter(index);
            apply(service, List.of());
            assertFalse(factory.writers.get(0).closed.get());
            assertEquals(1, pending.size());
            pending.get(0).run();
            assertTrue(factory.writers.get(0).closed.get());
        }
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
