/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.opensearch.OpenSearchParseException;
import org.opensearch.test.OpenSearchTestCase;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class KafkaWriterConfigTests extends OpenSearchTestCase {

    public void testOnlyProducerSettingsArePassedOn() {
        Map<String, Object> params = new HashMap<>(base());
        params.put("security.protocol", "SASL_SSL");
        params.put("sasl.mechanism", "PLAIN");
        params.put("auto.offset.reset", "earliest");
        params.put("max.poll.records", "100");
        params.put("isolation.level", "read_committed");

        Map<String, Object> producer = new KafkaWriterConfig(params).getProducerConfigurations();

        assertEquals("SASL_SSL", producer.get("security.protocol"));
        assertEquals("PLAIN", producer.get("sasl.mechanism"));
        assertFalse(producer.containsKey("auto.offset.reset"));
        assertFalse(producer.containsKey("max.poll.records"));
        assertFalse(producer.containsKey("isolation.level"));
        assertFalse(producer.containsKey("topic"));
        assertFalse(producer.containsKey("bootstrap_servers"));
    }

    public void testDefaultsAndFixedSettings() {
        KafkaWriterConfig config = new KafkaWriterConfig(base());
        Map<String, Object> producer = config.getProducerConfigurations();

        assertEquals("orders", config.getTopic());
        assertEquals("localhost:9092", config.getBootstrapServers());
        assertEquals(true, producer.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
        assertEquals("all", producer.get(ProducerConfig.ACKS_CONFIG));
        assertEquals(KafkaWriterConfig.DEFAULT_MAX_BLOCK_MS, producer.get(ProducerConfig.MAX_BLOCK_MS_CONFIG));
        assertEquals(KafkaWriterConfig.DEFAULT_DELIVERY_TIMEOUT_MS, producer.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        assertEquals(KafkaWriterConfig.DEFAULT_BUFFER_MEMORY, producer.get(ProducerConfig.BUFFER_MEMORY_CONFIG));
        assertEquals(16 * 1024 * 1024L, KafkaWriterConfig.DEFAULT_BUFFER_MEMORY);
        // Kafka's batching and compression defaults are kept
        assertFalse(producer.containsKey(ProducerConfig.LINGER_MS_CONFIG));
        assertFalse(producer.containsKey(ProducerConfig.COMPRESSION_TYPE_CONFIG));
    }

    public void testDefaultsCanBeOverridden() {
        Map<String, Object> params = new HashMap<>(base());
        params.put("max.block.ms", "5000");
        params.put("delivery.timeout.ms", "90000");
        params.put("buffer.memory", "67108864");
        params.put("linger.ms", "5");
        params.put("compression.type", "snappy");
        params.put("acks", "-1");
        params.put("enable.idempotence", "true");
        params.put("max.in.flight.requests.per.connection", "5");

        Map<String, Object> producer = new KafkaWriterConfig(params).getProducerConfigurations();

        assertEquals("5000", producer.get(ProducerConfig.MAX_BLOCK_MS_CONFIG));
        assertEquals("90000", producer.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        assertEquals("67108864", producer.get(ProducerConfig.BUFFER_MEMORY_CONFIG));
        assertEquals("5", producer.get(ProducerConfig.LINGER_MS_CONFIG));
        assertEquals("snappy", producer.get(ProducerConfig.COMPRESSION_TYPE_CONFIG));
        assertEquals("all", producer.get(ProducerConfig.ACKS_CONFIG));
    }

    public void testSettingsThatCouldReorderMessagesAreRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new KafkaWriterConfig(with("enable.idempotence", "false"))
        );
        assertEquals(
            "[enable.idempotence] must be [true] for ingestion writes, so messages stay in order within a partition, got [false]",
            e.getMessage()
        );

        e = expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(with("acks", "1")));
        assertEquals("[acks] must be [all] for ingestion writes, so messages stay in order within a partition, got [1]", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(with("max.in.flight.requests.per.connection", "6")));
        assertEquals(
            "[max.in.flight.requests.per.connection] must be at most [5] for ingestion writes, so messages stay in order "
                + "within a partition, got [6]",
            e.getMessage()
        );
    }

    public void testTheDeliveryTimeoutDefaultFitsTheRequestTimeoutAndLinger() throws Exception {
        // request.timeout.ms is shared with the consumer, so it may come from param.*
        KafkaWriterConfig config = new KafkaWriterConfig(with("request.timeout.ms", "60000"));
        assertEquals(60000, config.getProducerConfigurations().get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        // Kafka accepts the result
        new KafkaProducer<>(KafkaWriterFactory.producerProperties("test", config), new StringSerializer(), new ByteArraySerializer()).close(
            Duration.ZERO
        );

        Map<String, Object> params = new HashMap<>(base());
        params.put("request.timeout.ms", "40000");
        params.put("linger.ms", "20000");
        assertEquals(60000, new KafkaWriterConfig(params).getProducerConfigurations().get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
    }

    public void testATooShortDeliveryTimeoutIsRejected() {
        Map<String, Object> params = new HashMap<>(base());
        params.put("request.timeout.ms", "60000");
        params.put("delivery.timeout.ms", "50000");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(params));
        assertEquals("[delivery.timeout.ms] must be at least [linger.ms] + [request.timeout.ms] = [60000], got [50000]", e.getMessage());
    }

    public void testADeliveryTimeoutMinimumTooLargeForKafkaIsRejected() {
        // delivery.timeout.ms is an int in Kafka, while linger.ms is a long
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new KafkaWriterConfig(with("linger.ms", "3000000000"))
        );
        assertEquals("[linger.ms] + [request.timeout.ms] must be at most [2147483647] ms, got [3000000000] + [30000]", e.getMessage());

        // a sum that overflows a long is rejected the same way
        e = expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(with("linger.ms", String.valueOf(Long.MAX_VALUE))));
        assertEquals(
            "[linger.ms] + [request.timeout.ms] must be at most [2147483647] ms, got [" + Long.MAX_VALUE + "] + [30000]",
            e.getMessage()
        );
    }

    public void testNumbersAreParsedWithClearErrors() {
        for (String key : List.of("linger.ms", "request.timeout.ms", "delivery.timeout.ms", "max.in.flight.requests.per.connection")) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(with(key, "abc")));
            assertEquals("[" + key + "] must be a number, got [abc]", e.getMessage());
        }
        // surrounding spaces are ignored
        KafkaWriterConfig config = new KafkaWriterConfig(with("request.timeout.ms", " 60000 "));
        assertEquals(60000, config.getProducerConfigurations().get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
    }

    public void testTransactionsAreRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new KafkaWriterConfig(with("transactional.id", "tx"))
        );
        assertEquals("[transactional.id] is not supported for ingestion writes, which do not use transactions", e.getMessage());
    }

    public void testOnlyCompressionTypesWhoseLibraryIsBundledAreAccepted() {
        for (String type : List.of("none", "gzip", "snappy")) {
            assertEquals(type, new KafkaWriterConfig(with("compression.type", type)).getProducerConfigurations().get("compression.type"));
        }
        for (String type : List.of("lz4", "zstd")) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new KafkaWriterConfig(with("compression.type", type))
            );
            assertEquals(
                "[compression.type] ["
                    + type
                    + "] is not available: the ingestion-kafka plugin does not include its library; use [snappy] or [gzip]",
                e.getMessage()
            );
        }
    }

    public void testTheBrokersAndTopicAreTheOnesTheShardsRead() {
        // as for the consumer, bootstrap.servers in param.* wins over bootstrap_servers
        Map<String, Object> params = new HashMap<>(base());
        params.put("bootstrap.servers", "other:9092");
        assertEquals("other:9092", new KafkaWriterConfig(params, Map.of()).getBootstrapServers());

        for (String key : List.of("topic", "bootstrap_servers", "bootstrap.servers")) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new KafkaWriterConfig(base(), Map.of(key, "other"))
            );
            assertEquals(
                "[index.ingestion_source.write.param." + key + "] is not supported: the writer uses the brokers and topic the index reads",
                e.getMessage()
            );
        }
    }

    public void testInterceptorsComeOnlyFromWriteParams() {
        Map<String, Object> params = new HashMap<>(base());
        params.put("interceptor.classes", "com.example.ConsumerInterceptor");
        // a consumer interceptor does not reach the producer
        assertFalse(new KafkaWriterConfig(params, Map.of()).getProducerConfigurations().containsKey("interceptor.classes"));
        assertEquals(
            "com.example.ProducerInterceptor",
            new KafkaWriterConfig(base(), Map.of("interceptor.classes", "com.example.ProducerInterceptor")).getProducerConfigurations()
                .get("interceptor.classes")
        );
    }

    public void testWriteParamsOverrideParams() {
        Map<String, Object> params = new HashMap<>(base());
        params.put("security.protocol", "SASL_SSL");
        KafkaWriterConfig config = new KafkaWriterConfig(params, Map.of("linger.ms", "5", "max.block.ms", "2000"));
        assertEquals("SASL_SSL", config.getProducerConfigurations().get("security.protocol"));
        assertEquals("5", config.getProducerConfigurations().get("linger.ms"));
        assertEquals("2000", config.getProducerConfigurations().get("max.block.ms"));
    }

    public void testTopicAndBrokersAreRequired() {
        // the same errors as for the consumer
        OpenSearchParseException e = expectThrows(
            OpenSearchParseException.class,
            () -> new KafkaWriterConfig(Map.of("bootstrap_servers", "localhost:9092"))
        );
        assertEquals("[topic] required property is missing", e.getMessage());
        e = expectThrows(OpenSearchParseException.class, () -> new KafkaWriterConfig(Map.of("topic", "orders")));
        assertEquals("[bootstrap_servers] required property is missing", e.getMessage());
    }

    public void testMetadataFetchTimeoutMustBePositive() {
        expectThrows(IllegalArgumentException.class, () -> new KafkaWriterConfig(with("topic_metadata_fetch_timeout_ms", "0")));
    }

    private static Map<String, Object> base() {
        return Map.of("topic", "orders", "bootstrap_servers", "localhost:9092");
    }

    private static Map<String, Object> with(String key, String value) {
        Map<String, Object> params = new HashMap<>(base());
        params.put(key, value);
        return params;
    }
}
