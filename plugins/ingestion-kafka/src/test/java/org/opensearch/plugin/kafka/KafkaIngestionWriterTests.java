/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.Version;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.indices.replication.common.ReplicationType;
import org.opensearch.test.OpenSearchTestCase;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class KafkaIngestionWriterTests extends OpenSearchTestCase {

    private final AtomicReference<Properties> createdWith = new AtomicReference<>();

    public void testWritesGoToTheGivenPartitionKeyedById() throws Exception {
        MockProducer<String, byte[]> producer = producer(3, true);
        try (IngestionWriter writer = factory(producer).createWriter(index(3, Settings.EMPTY))) {
            assertEquals(new KafkaOffset(0), write(writer, 2, "1", "{\"_id\":\"1\"}"));
            assertEquals(new KafkaOffset(0), write(writer, 0, "3", "{\"_id\":\"3\"}"));
            assertEquals(new KafkaOffset(1), write(writer, 2, "1", "{\"_id\":\"1\",\"_op_type\":\"delete\"}"));
        }
        List<ProducerRecord<String, byte[]>> sent = producer.history();
        assertEquals(3, sent.size());
        assertEquals("orders", sent.get(0).topic());
        assertEquals(Integer.valueOf(2), sent.get(0).partition());
        assertEquals("1", sent.get(0).key());
        assertEquals("{\"_id\":\"1\"}", new String(sent.get(0).value(), StandardCharsets.UTF_8));
        assertEquals(Integer.valueOf(0), sent.get(1).partition());
        assertTrue(producer.closed());
    }

    public void testWriteDoesNotWaitForKafka() throws Exception {
        MockProducer<String, byte[]> producer = producer(3, false);
        try (IngestionWriter writer = factory(producer).createWriter(index(3, Settings.EMPTY))) {
            PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
            writer.write(1, "1", bytes("{}"), future);
            // the send returned without an acknowledgement; the listener completes from the producer callback
            assertFalse(future.isDone());
            producer.completeNext();
            assertEquals(new KafkaOffset(0), future.get());
        }
    }

    public void testKafkaErrorsAreMappedToStatuses() throws Exception {
        assertWriteFails(new BufferExhaustedException("full"), OpenSearchRejectedExecutionException.class, RestStatus.TOO_MANY_REQUESTS);
        assertWriteFails(new TimeoutException("expired"), OpenSearchTimeoutException.class, RestStatus.GATEWAY_TIMEOUT);
        assertWriteFails(new TopicAuthorizationException(Set.of("orders")), null, RestStatus.FORBIDDEN);
        assertWriteFails(new RecordTooLargeException("too large"), null, RestStatus.REQUEST_ENTITY_TOO_LARGE);
        assertWriteFails(new IllegalStateException("broken"), null, RestStatus.INTERNAL_SERVER_ERROR);
        // retriable errors reported after the message was queued
        assertWriteFails(new NotEnoughReplicasException("not enough"), OpenSearchStatusException.class, RestStatus.SERVICE_UNAVAILABLE);
        assertWriteFails(new NetworkException("disconnected"), OpenSearchStatusException.class, RestStatus.SERVICE_UNAVAILABLE);
    }

    @SuppressWarnings("unchecked")
    public void testErrorsBeforeTheMessageIsQueuedSayItWasNotSent() throws Exception {
        Producer<String, byte[]> producer = mock(Producer.class);
        when(producer.partitionsFor("orders")).thenReturn(partitionInfos(3));
        try (IngestionWriter writer = new KafkaWriterFactory(properties -> producer).createWriter(index(3, Settings.EMPTY))) {
            // no metadata or buffer space within max.block.ms: Kafka calls back before send() returns
            doAnswer(invocation -> {
                invocation.<Callback>getArgument(1).onCompletion(null, new TimeoutException("not present in metadata"));
                return null;
            }).when(producer).send(any(), any());
            PlainActionFuture<IngestionShardPointer> timedOut = new PlainActionFuture<>();
            writer.write(1, "1", bytes("{}"), timedOut);
            ExecutionException e = expectThrows(ExecutionException.class, timedOut::get);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(e.getCause()));
            assertThat(e.getCause().getMessage(), containsString("was not sent"));

            // a producer closed while the writer is replaced
            // stubbed without calling send(), which would run the answer above
            doThrow(new IllegalStateException("Cannot perform operation after producer has been closed")).when(producer).send(any(), any());
            PlainActionFuture<IngestionShardPointer> closed = new PlainActionFuture<>();
            writer.write(1, "1", bytes("{}"), closed);
            e = expectThrows(ExecutionException.class, closed::get);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(e.getCause()));
            assertThat(e.getCause().getMessage(), containsString("the writer is closed"));
        }
    }

    public void testATimeoutSaysTheMessageMayStillBeWritten() throws Exception {
        MockProducer<String, byte[]> producer = producer(3, false);
        try (IngestionWriter writer = factory(producer).createWriter(index(3, Settings.EMPTY))) {
            PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
            writer.write(1, "1", bytes("{}"), future);
            producer.errorNext(new TimeoutException("expired"));
            ExecutionException e = expectThrows(ExecutionException.class, future::get);
            assertEquals("write to partition [1] of topic [orders] timed out; it may still be written", e.getCause().getMessage());
        }
    }

    public void testAPartitionOutsideTheTopicFails() throws Exception {
        MockProducer<String, byte[]> producer = producer(3, true);
        try (IngestionWriter writer = factory(producer).createWriter(index(3, Settings.EMPTY))) {
            PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
            writer.write(3, "1", bytes("{}"), future);
            ExecutionException e = expectThrows(ExecutionException.class, future::get);
            assertEquals("partition [3] does not exist in topic [orders]", e.getCause().getMessage());
        }
        assertTrue(producer.history().isEmpty());
    }

    public void testATopicWithFewerPartitionsThanShardsIsRejected() {
        MockProducer<String, byte[]> producer = producer(2, true);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> factory(producer).createWriter(index(3, Settings.EMPTY))
        );
        assertEquals(
            "topic [orders] has [2] partitions but index [orders] has [3] shards; each shard needs its own partition",
            e.getMessage()
        );
        // the producer is not leaked
        assertTrue(producer.closed());
    }

    public void testAMoreThanEnoughPartitionsTopicIsAccepted() throws Exception {
        try (IngestionWriter writer = factory(producer(6, true)).createWriter(index(3, Settings.EMPTY))) {
            assertEquals(new KafkaOffset(0), write(writer, 2, "1", "{}"));
        }
    }

    public void testTheProducerIsBuiltFromTheIndexSettings() throws Exception {
        Settings settings = Settings.builder()
            .put("index.ingestion_source.param.security.protocol", "SASL_SSL")
            .put("index.ingestion_source.param.auto.offset.reset", "earliest")
            .put("index.ingestion_source.write.param.linger.ms", "5")
            .build();
        try (IngestionWriter ignored = factory(producer(3, true)).createWriter(index(3, settings))) {
            Properties properties = createdWith.get();
            assertEquals("localhost:9092", properties.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
            assertTrue(((String) properties.get(ProducerConfig.CLIENT_ID_CONFIG)).startsWith("ingestion-writer-orders-"));
            assertEquals("SASL_SSL", properties.get("security.protocol"));
            assertEquals("5", properties.get(ProducerConfig.LINGER_MS_CONFIG));
            assertEquals("all", properties.get(ProducerConfig.ACKS_CONFIG));
            assertFalse(properties.containsKey("auto.offset.reset"));
        }
    }

    public void testInvalidProducerSettingsAreBadRequests() {
        KafkaWriterFactory factory = new KafkaWriterFactory(properties -> {
            throw new ConfigException("linger.ms", -1, "Value must be at least 0");
        });
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> factory.createWriter(index(3, Settings.EMPTY)));
        assertEquals(
            "invalid Kafka producer settings for index [orders]: Invalid value -1 for configuration linger.ms: Value must be at least 0",
            e.getMessage()
        );
    }

    @SuppressWarnings("unchecked")
    public void testPartitionsAreFetchedAgainUntilTheTimeout() {
        Producer<String, byte[]> producer = mock(Producer.class);
        AtomicInteger calls = new AtomicInteger();
        when(producer.partitionsFor("orders")).thenAnswer(invocation -> {
            calls.incrementAndGet();
            // max.block.ms of 0: each attempt fails at once
            throw new TimeoutException("not present in metadata");
        });
        Settings settings = Settings.builder().put("index.ingestion_source.param.topic_metadata_fetch_timeout_ms", "300").build();
        KafkaWriterFactory factory = new KafkaWriterFactory(properties -> producer);

        // retryable: Kafka may be briefly unreachable
        OpenSearchStatusException e = expectThrows(OpenSearchStatusException.class, () -> factory.createWriter(index(3, settings)));
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.status());
        assertEquals("could not fetch the partitions of topic [orders] within [300ms]", e.getMessage());
        // attempts are spaced out instead of spinning
        assertThat(calls.get(), lessThan(20));
        verify(producer).close();
    }

    @SuppressWarnings("unchecked")
    public void testNotBeingAllowedToDescribeTheTopicIsForbidden() {
        Producer<String, byte[]> producer = mock(Producer.class);
        when(producer.partitionsFor("orders")).thenThrow(new TopicAuthorizationException(Set.of("orders")));
        OpenSearchStatusException e = expectThrows(
            OpenSearchStatusException.class,
            () -> new KafkaWriterFactory(properties -> producer).createWriter(index(3, Settings.EMPTY))
        );
        assertEquals(RestStatus.FORBIDDEN, e.status());
        assertEquals("not authorized to describe topic [orders]", e.getMessage());
        verify(producer).close();
    }

    public void testEachProducerHasItsOwnClientId() throws Exception {
        List<String> clientIds = new ArrayList<>();
        KafkaWriterFactory factory = new KafkaWriterFactory(properties -> {
            clientIds.add((String) properties.get(ProducerConfig.CLIENT_ID_CONFIG));
            return producer(3, true);
        });
        // a writer replaced on a settings change can still be closing when the next one starts
        factory.createWriter(index(3, Settings.EMPTY)).close();
        factory.createWriter(index(3, Settings.EMPTY)).close();
        assertEquals(2, clientIds.size());
        assertNotEquals(clientIds.get(0), clientIds.get(1));
        assertTrue(clientIds.get(0), clientIds.get(0).startsWith("ingestion-writer-orders-"));
    }

    public void testTheProducerUsesTheBrokersTheConsumerUses() throws Exception {
        Settings settings = Settings.builder().put("index.ingestion_source.param.bootstrap.servers", "other:9092").build();
        try (IngestionWriter ignored = factory(producer(3, true)).createWriter(index(3, settings))) {
            assertEquals("other:9092", createdWith.get().get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
        }
    }

    public void testWriteParamsThatRepeatAParamAreRejected() {
        Settings settings = Settings.builder()
            .put("index.ingestion_source.param.security.protocol", "SSL")
            .put("index.ingestion_source.write.param.security.protocol", "PLAINTEXT")
            .build();
        MockProducer<String, byte[]> producer = producer(3, true);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> factory(producer).createWriter(index(3, settings)));
        assertEquals(
            "[index.ingestion_source.write.param.security.protocol] is already set as [index.ingestion_source.param.security.protocol]: "
                + "write params can only add settings, so that writes go to the stream the index reads",
            e.getMessage()
        );
        // rejected before a producer is created
        assertNull(createdWith.get());
    }

    public void testConsumerAndProducerInterceptorsCannotBothBeSet() {
        // core rejects this combination when the index is created or updated; the writer rejects it the same way
        Settings settings = Settings.builder()
            .put("index.ingestion_source.param.interceptor.classes", "com.example.ConsumerInterceptor")
            .put("index.ingestion_source.write.param.interceptor.classes", "com.example.ProducerInterceptor")
            .build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> factory(producer(3, true)).createWriter(index(3, settings))
        );
        assertThat(e.getMessage(), containsString("is already set as [index.ingestion_source.param.interceptor.classes]"));
    }

    public void testProducerInterceptorsAreUsedWithoutConsumerInterceptors() throws Exception {
        Settings settings = Settings.builder()
            .put("index.ingestion_source.write.param.interceptor.classes", "com.example.ProducerInterceptor")
            .build();
        try (IngestionWriter ignored = factory(producer(3, true)).createWriter(index(3, settings))) {
            assertEquals("com.example.ProducerInterceptor", createdWith.get().get(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG));
        }
    }

    public void testProducerPropertiesAreLoggedRedacted() {
        Properties properties = new Properties();
        properties.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required password=\"secret\";");
        properties.put("ssl.keystore.password", "secret");
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        String logged = KafkaWriterFactory.toRedactedString(properties);
        assertFalse(logged, logged.contains("secret"));
        assertThat(logged, containsString("acks=\"all\""));
    }

    private void assertWriteFails(RuntimeException kafkaError, Class<? extends Exception> type, RestStatus status) throws Exception {
        MockProducer<String, byte[]> producer = producer(3, false);
        try (IngestionWriter writer = factory(producer).createWriter(index(3, Settings.EMPTY))) {
            PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
            writer.write(1, "1", bytes("{}"), future);
            producer.errorNext(kafkaError);
            ExecutionException e = expectThrows(ExecutionException.class, future::get);
            if (type != null) {
                assertThat(e.getCause(), instanceOf(type));
            }
            assertEquals(kafkaError.getClass().getSimpleName(), status, ExceptionsHelper.status(e.getCause()));
        }
    }

    private KafkaWriterFactory factory(MockProducer<String, byte[]> producer) {
        return new KafkaWriterFactory(properties -> {
            createdWith.set(properties);
            return producer;
        });
    }

    private static List<PartitionInfo> partitionInfos(int partitions) {
        Node node = new Node(0, "localhost", 9092);
        List<PartitionInfo> infos = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            infos.add(new PartitionInfo("orders", i, node, new Node[] { node }, new Node[] { node }));
        }
        return infos;
    }

    private static MockProducer<String, byte[]> producer(int partitions, boolean autoComplete) {
        Node node = new Node(0, "localhost", 9092);
        List<PartitionInfo> infos = partitionInfos(partitions);
        Cluster cluster = new Cluster("test", List.of(node), infos, Collections.emptySet(), Collections.emptySet());
        return new MockProducer<>(cluster, autoComplete, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static IndexMetadata index(int shards, Settings extra) {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SEGMENT)
            .put("index.ingestion_source.type", "kafka")
            .put("index.ingestion_source.param.topic", "orders")
            .put("index.ingestion_source.param.bootstrap_servers", "localhost:9092")
            .put("index.ingestion_source.write.enabled", true)
            .put(extra)
            .build();
        return IndexMetadata.builder("orders").settings(settings).numberOfShards(shards).numberOfReplicas(0).build();
    }

    private static IngestionShardPointer write(IngestionWriter writer, int partition, String key, String message) throws Exception {
        PlainActionFuture<IngestionShardPointer> future = new PlainActionFuture<>();
        writer.write(partition, key, bytes(message), future);
        return future.get();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
