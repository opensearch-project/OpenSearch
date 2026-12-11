/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.util.ConfigurationUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The configuration of a {@link KafkaIngestionWriter}, read from an index's {@code param.*} and {@code write.param.*}
 * settings. Only Kafka producer settings are passed to the producer, so the consumer's settings, including security,
 * are shared and consumer-only ones are left out. Writes are idempotent with {@code acks=all}, and settings that could
 * reorder messages within a partition are rejected.
 */
public class KafkaWriterConfig {

    private static final String PROP_TOPIC = "topic";
    private static final String PROP_BOOTSTRAP_SERVERS = "bootstrap_servers";
    private static final String PROP_TOPIC_METADATA_FETCH_TIMEOUT_MS = "topic_metadata_fetch_timeout_ms";
    private static final int DEFAULT_TOPIC_METADATA_FETCH_TIMEOUT_MS = 30000;

    // a send waits this long at most for metadata or buffer space, as it runs on the thread handling the request
    static final int DEFAULT_MAX_BLOCK_MS = 1000;
    // below the write API's default timeout, so a write fails before the request times out
    static final int DEFAULT_DELIVERY_TIMEOUT_MS = 50000;
    // one producer per write-enabled index, so less than Kafka's 32 MB
    static final long DEFAULT_BUFFER_MEMORY = new ByteSizeValue(16, ByteSizeUnit.MB).getBytes();
    // idempotence keeps the order of messages within a partition with at most this many requests in flight
    private static final int MAX_IN_FLIGHT_REQUESTS = 5;

    private static final Set<String> PRODUCER_CONFIGS = ProducerConfig.configNames();

    private final String topic;
    private final String bootstrapServers;
    private final int topicMetadataFetchTimeoutMs;
    private final Map<String, Object> producerConfigs = new HashMap<>();

    /**
     * @param params      the index's {@code param.*} settings, which the shards read with
     * @param writeParams the index's {@code write.param.*} settings, for the producer only
     */
    public KafkaWriterConfig(Map<String, Object> params, Map<String, Object> writeParams) {
        // the writer must write to the brokers and topic the shards read
        for (String key : List.of(PROP_TOPIC, PROP_BOOTSTRAP_SERVERS, ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
            if (writeParams.containsKey(key)) {
                throw new IllegalArgumentException(
                    "[index.ingestion_source.write.param."
                        + key
                        + "] is not supported: the writer uses the brokers and topic the index reads"
                );
            }
        }
        this.topic = ConfigurationUtils.readStringProperty(params, PROP_TOPIC);
        // the same precedence as the consumer: bootstrap.servers overrides bootstrap_servers
        String brokers = ConfigurationUtils.readStringProperty(params, PROP_BOOTSTRAP_SERVERS);
        Object bootstrapServersOverride = params.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
        this.bootstrapServers = bootstrapServersOverride != null ? bootstrapServersOverride.toString() : brokers;

        Map<String, Object> merged = new HashMap<>(params);
        // a consumer's interceptors are not a producer's, so param.interceptor.classes is not passed to the producer;
        // producer interceptors are set with write.param.interceptor.classes, which core allows only when
        // param.interceptor.classes is not set
        merged.remove(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG);
        merged.putAll(writeParams);
        this.topicMetadataFetchTimeoutMs = ConfigurationUtils.readIntProperty(
            merged,
            PROP_TOPIC_METADATA_FETCH_TIMEOUT_MS,
            DEFAULT_TOPIC_METADATA_FETCH_TIMEOUT_MS
        );
        if (topicMetadataFetchTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                PROP_TOPIC_METADATA_FETCH_TIMEOUT_MS + " must be positive, got: " + topicMetadataFetchTimeoutMs
            );
        }
        for (Map.Entry<String, Object> entry : merged.entrySet()) {
            if (PRODUCER_CONFIGS.contains(entry.getKey())) {
                producerConfigs.put(entry.getKey(), entry.getValue());
            }
        }
        // set from bootstrapServers when the producer is created
        producerConfigs.remove(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);

        checkCompression();
        if (producerConfigs.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG)) {
            throw new IllegalArgumentException(
                "[" + ProducerConfig.TRANSACTIONAL_ID_CONFIG + "] is not supported for ingestion writes, which do not use transactions"
            );
        }
        requireValue(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true", Set.of("true"));
        requireValue(ProducerConfig.ACKS_CONFIG, "all", Set.of("all", "-1"));
        Object inFlight = producerConfigs.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION);
        if (inFlight != null && parseNumber(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, inFlight) > MAX_IN_FLIGHT_REQUESTS) {
            throw new IllegalArgumentException(
                "["
                    + ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION
                    + "] must be at most ["
                    + MAX_IN_FLIGHT_REQUESTS
                    + "] for ingestion writes, so messages stay in order within a partition, got ["
                    + inFlight
                    + "]"
            );
        }

        producerConfigs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerConfigs.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfigs.putIfAbsent(ProducerConfig.MAX_BLOCK_MS_CONFIG, DEFAULT_MAX_BLOCK_MS);
        setDeliveryTimeout();
        producerConfigs.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, DEFAULT_BUFFER_MEMORY);
    }

    /**
     * Kafka requires {@code delivery.timeout.ms >= linger.ms + request.timeout.ms}, and rejects a set value that is
     * lower, so the default grows with those settings and a set value below them is rejected with a clear message.
     */
    // for tests: param.* settings only
    KafkaWriterConfig(Map<String, Object> params) {
        this(params, Map.of());
    }

    // the codecs the plugin can use: gzip is part of the JDK and snappy is bundled; lz4 and zstd need libraries the
    // plugin does not include, so every send would fail
    private static final Set<String> AVAILABLE_COMPRESSION_TYPES = Set.of("none", "gzip", "snappy");

    private void checkCompression() {
        Object type = producerConfigs.get(ProducerConfig.COMPRESSION_TYPE_CONFIG);
        if (type != null && AVAILABLE_COMPRESSION_TYPES.contains(type.toString().trim().toLowerCase(Locale.ROOT)) == false) {
            throw new IllegalArgumentException(
                "["
                    + ProducerConfig.COMPRESSION_TYPE_CONFIG
                    + "] ["
                    + type
                    + "] is not available: the ingestion-kafka plugin does not include its library; use [snappy] or [gzip]"
            );
        }
    }

    private void setDeliveryTimeout() {
        long linger = longValue(ProducerConfig.LINGER_MS_CONFIG);
        long requestTimeout = longValue(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG);
        long minimum;
        try {
            minimum = Math.addExact(linger, requestTimeout);
        } catch (ArithmeticException e) {
            minimum = Long.MAX_VALUE;
        }
        // delivery.timeout.ms is an int in Kafka, while linger.ms is a long
        if (minimum > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                "["
                    + ProducerConfig.LINGER_MS_CONFIG
                    + "] + ["
                    + ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG
                    + "] must be at most ["
                    + Integer.MAX_VALUE
                    + "] ms, got ["
                    + linger
                    + "] + ["
                    + requestTimeout
                    + "]"
            );
        }
        Object configured = producerConfigs.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG);
        if (configured == null) {
            producerConfigs.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) Math.max(DEFAULT_DELIVERY_TIMEOUT_MS, minimum));
        } else if (parseNumber(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, configured) < minimum) {
            throw new IllegalArgumentException(
                "["
                    + ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG
                    + "] must be at least ["
                    + ProducerConfig.LINGER_MS_CONFIG
                    + "] + ["
                    + ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG
                    + "] = ["
                    + minimum
                    + "], got ["
                    + configured
                    + "]"
            );
        }
    }

    // the configured value, or Kafka's default
    private long longValue(String key) {
        return parseNumber(key, producerConfigs.getOrDefault(key, ProducerConfig.configDef().defaultValues().get(key)));
    }

    private static long parseNumber(String key, Object value) {
        try {
            return Long.parseLong(value.toString().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[" + key + "] must be a number, got [" + value + "]", e);
        }
    }

    private void requireValue(String key, String required, Set<String> allowed) {
        Object value = producerConfigs.get(key);
        if (value != null && allowed.contains(value.toString().toLowerCase(Locale.ROOT)) == false) {
            throw new IllegalArgumentException(
                "["
                    + key
                    + "] must be ["
                    + required
                    + "] for ingestion writes, so messages stay in order within a partition, got ["
                    + value
                    + "]"
            );
        }
    }

    /** The topic written to. */
    public String getTopic() {
        return topic;
    }

    /** The Kafka brokers. */
    public String getBootstrapServers() {
        return bootstrapServers;
    }

    /** How long to wait for the topic's partitions when the writer is created. */
    public int getTopicMetadataFetchTimeoutMs() {
        return topicMetadataFetchTimeoutMs;
    }

    /** The producer settings, without the brokers and client id. */
    public Map<String, Object> getProducerConfigurations() {
        return producerConfigs;
    }
}
