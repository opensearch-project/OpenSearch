/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.kafka;

import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.IngestionWriter;
import org.opensearch.secure_sm.AccessController;

import java.time.Duration;

/**
 * Writes messages to a pull-based index's Kafka topic, each to the partition the write API chose, keyed by the
 * document id. A send does not wait for Kafka: the listener completes from the producer's callback with the message's
 * offset, or with an error whose status says whether the client should retry.
 */
public class KafkaIngestionWriter implements IngestionWriter {

    private static final Logger logger = LogManager.getLogger(KafkaIngestionWriter.class);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private final String topic;
    private final int partitions;
    private final Producer<String, byte[]> producer;

    /**
     * @param topic      the topic to write to
     * @param partitions the number of partitions of the topic
     * @param producer   the producer, which the writer closes
     */
    KafkaIngestionWriter(String topic, int partitions, Producer<String, byte[]> producer) {
        this.topic = topic;
        this.partitions = partitions;
        this.producer = producer;
    }

    @Override
    public void write(int partition, String key, byte[] message, ActionListener<IngestionShardPointer> listener) {
        if (partition < 0 || partition >= partitions) {
            listener.onFailure(new IllegalArgumentException("partition [" + partition + "] does not exist in topic [" + topic + "]"));
            return;
        }
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, partition, key, message);
        try {
            // the request thread may have other code on its stack, so the send runs with the plugin's permissions
            AccessController.doPrivileged(() -> producer.send(record, (metadata, e) -> {
                if (e != null) {
                    listener.onFailure(toWriteException(e, partition));
                } else {
                    listener.onResponse(new KafkaOffset(metadata.offset()));
                }
            }));
        } catch (Exception e) {
            listener.onFailure(toWriteException(e, partition));
        }
    }

    /** Maps a Kafka error to an exception whose status tells the client whether to retry. */
    Exception toWriteException(Exception e, int partition) {
        String target = "partition [" + partition + "] of topic [" + topic + "]";
        if (e instanceof BufferExhaustedException) {
            // Kafka is not keeping up; the client should back off and retry
            OpenSearchRejectedExecutionException rejected = new OpenSearchRejectedExecutionException(
                "the producer buffer is full, write to " + target + " was not sent; retry later"
            );
            rejected.initCause(e);
            return rejected;
        }
        if (e instanceof TimeoutException) {
            return new OpenSearchTimeoutException("write to " + target + " timed out; it may still be written", e);
        }
        if (e instanceof AuthorizationException) {
            return new OpenSearchStatusException("not authorized to write to " + target, RestStatus.FORBIDDEN, e);
        }
        if (e instanceof RecordTooLargeException) {
            return new OpenSearchStatusException(
                "the message is too large for " + target + ": " + e.getMessage(),
                RestStatus.REQUEST_ENTITY_TOO_LARGE,
                e
            );
        }
        return new OpenSearchException("failed to write to " + target, e);
    }

    @Override
    public void close() {
        // sends or fails the messages still pending
        try {
            AccessController.doPrivileged(() -> producer.close(CLOSE_TIMEOUT));
        } catch (Exception e) {
            logger.warn("failed to close the Kafka producer for topic [{}]", topic, e);
        }
    }
}
