/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.ConfigUtils;
import org.apache.kafka.common.utils.Utils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IngestionSource;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IngestionWriter;
import org.opensearch.index.IngestionWriterFactory;
import org.opensearch.secure_sm.AccessController;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Creates the {@link KafkaIngestionWriter} of a write-enabled index whose source is Kafka. The topic's partitions are
 * fetched when the writer is created, so the first write does not wait for them, and a topic with fewer partitions
 * than the index has shards is rejected.
 */
public class KafkaWriterFactory implements IngestionWriterFactory {

    private static final Logger logger = LogManager.getLogger(KafkaWriterFactory.class);
    private static final long METADATA_RETRY_PAUSE_MS = 100;
    private static final AtomicLong PRODUCER_IDS = new AtomicLong();

    private final Function<Properties, Producer<String, byte[]>> producerSupplier;

    /**
     * Creates writers backed by Kafka producers.
     */
    public KafkaWriterFactory() {
        this(KafkaWriterFactory::createProducer);
    }

    KafkaWriterFactory(Function<Properties, Producer<String, byte[]>> producerSupplier) {
        this.producerSupplier = producerSupplier;
    }

    @Override
    public IngestionWriter createWriter(IndexMetadata indexMetadata) {
        IngestionSource source = indexMetadata.getIngestionSource();
        // rejects write params that repeat a param, so the writer stays on the settings the shards read
        source.getWriterParams();
        KafkaWriterConfig config = new KafkaWriterConfig(source.params(), source.getWriteParams());
        // unique per producer: a replaced writer may still be closing when the next one starts
        String clientId = "ingestion-writer-" + indexMetadata.getIndex().getName() + "-" + PRODUCER_IDS.incrementAndGet();
        Properties properties = producerProperties(clientId, config);
        logger.info(
            "Kafka producer properties for index [{}], topic [{}]: {}",
            indexMetadata.getIndex().getName(),
            config.getTopic(),
            toRedactedString(properties)
        );
        Producer<String, byte[]> producer;
        try {
            producer = producerSupplier.apply(properties);
        } catch (KafkaException e) {
            ConfigException invalid = e instanceof ConfigException ? (ConfigException) e : null;
            if (invalid == null && e.getCause() instanceof ConfigException) {
                invalid = (ConfigException) e.getCause();
            }
            if (invalid != null) {
                throw new IllegalArgumentException(
                    "invalid Kafka producer settings for index [" + indexMetadata.getIndex().getName() + "]: " + invalid.getMessage(),
                    e
                );
            }
            throw e;
        }
        try {
            int partitions = partitions(producer, config);
            if (partitions < indexMetadata.getNumberOfShards()) {
                throw new IllegalArgumentException(
                    "topic ["
                        + config.getTopic()
                        + "] has ["
                        + partitions
                        + "] partitions but index ["
                        + indexMetadata.getIndex().getName()
                        + "] has ["
                        + indexMetadata.getNumberOfShards()
                        + "] shards; each shard needs its own partition"
                );
            }
            return new KafkaIngestionWriter(config.getTopic(), partitions, producer);
        } catch (RuntimeException e) {
            AccessController.doPrivileged(() -> producer.close());
            throw e;
        }
    }

    static Properties producerProperties(String clientId, KafkaWriterConfig config) {
        Properties properties = new Properties();
        properties.putAll(config.getProducerConfigurations());
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        return properties;
    }

    static String toRedactedString(Properties properties) {
        return ConfigUtils.configMapToRedactedString(Utils.propsToMap(properties), ProducerConfig.configDef());
    }

    // each partitionsFor call waits at most max.block.ms, so retry, spaced out, until the metadata fetch timeout
    private static int partitions(Producer<String, byte[]> producer, KafkaWriterConfig config) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.getTopicMetadataFetchTimeoutMs());
        while (true) {
            try {
                List<PartitionInfo> partitions = AccessController.doPrivileged(() -> producer.partitionsFor(config.getTopic()));
                if (partitions == null || partitions.isEmpty()) {
                    throw new IllegalArgumentException("topic [" + config.getTopic() + "] has no partitions");
                }
                return partitions.size();
            } catch (TopicAuthorizationException e) {
                throw new OpenSearchStatusException(
                    "not authorized to describe topic [" + config.getTopic() + "]",
                    RestStatus.FORBIDDEN,
                    e
                );
            } catch (TimeoutException e) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    // retryable: Kafka may be briefly unreachable
                    throw new OpenSearchStatusException(
                        "could not fetch the partitions of topic ["
                            + config.getTopic()
                            + "] within ["
                            + config.getTopicMetadataFetchTimeoutMs()
                            + "ms]",
                        RestStatus.SERVICE_UNAVAILABLE,
                        e
                    );
                }
                try {
                    Thread.sleep(Math.min(METADATA_RETRY_PAUSE_MS, TimeUnit.NANOSECONDS.toMillis(remainingNanos) + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while fetching the partitions of topic [" + config.getTopic() + "]", e);
                }
            }
        }
    }

    private static Producer<String, byte[]> createProducer(Properties properties) {
        // the plugin's class loader, so that classes named in the settings (such as security providers) are found
        final ClassLoader restore = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(KafkaPlugin.class.getClassLoader());
            return AccessController.doPrivileged(() -> new KafkaProducer<>(properties, new StringSerializer(), new ByteArraySerializer()));
        } finally {
            Thread.currentThread().setContextClassLoader(restore);
        }
    }
}
