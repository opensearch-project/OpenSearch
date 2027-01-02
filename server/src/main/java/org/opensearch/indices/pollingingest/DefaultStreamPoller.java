/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IngestionSource;
import org.opensearch.common.Nullable;
import org.opensearch.common.metrics.CounterMetric;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IngestionConsumerFactory;
import org.opensearch.index.IngestionPayloadDecoder;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.IngestionShardPointer;
import org.opensearch.index.Message;
import org.opensearch.index.engine.IngestionEngine;
import org.opensearch.indices.pollingingest.mappers.IngestionMessageMapper;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Default implementation of {@link StreamPoller}
 */
public class DefaultStreamPoller implements StreamPoller {
    private static final Logger logger = LogManager.getLogger(DefaultStreamPoller.class);
    private static final int DEFAULT_POLLER_SLEEP_PERIOD_MS = 100;
    private static final int CONSUMER_INIT_RETRY_INTERVAL_MS = 10000;

    private volatile State state = State.NONE;

    // goal state
    private volatile boolean started;
    private volatile boolean closed;
    private volatile boolean paused;
    private volatile IngestionErrorStrategy errorStrategy;

    // indicates if a local or global cluster write block is in effect
    private volatile boolean isWriteBlockEnabled;

    // flag to indicate if consumer needs to be reinitialized
    private volatile boolean reinitializeConsumer;

    // the index metadata used to create the consumer; updated on settings changes
    private volatile IndexMetadata currentIndexMetadata;

    private volatile long lastPolledMessageTimestamp = 0;
    private volatile long cachedPointerBasedLag = -1; // -1 indicates poller has not consumed any message yet
    private volatile long lastPointerBasedLagUpdateTime = 0;

    // Warmup configuration and state
    private volatile IngestionSource.WarmupConfig warmupConfig;
    private volatile boolean warmupComplete = false;
    private volatile long warmupStartTime = 0;
    private final CountDownLatch warmupLatch = new CountDownLatch(1);

    @Nullable
    private volatile IngestionShardConsumer consumer;
    private IngestionConsumerFactory consumerFactory;
    private String consumerClientId;
    private int shardId;

    private ExecutorService consumerThread;

    // start of the batch, inclusive
    private volatile IngestionShardPointer initialBatchStartPointer;

    private ResetState resetState;
    private final String resetValue;

    private long maxPollSize;
    private int pollTimeout;
    private long pointerBasedLagUpdateIntervalMs;
    private final IngestionMessageMapper messageMapper;
    private final IngestionPayloadDecoder payloadDecoder;

    private final String indexName;

    private final CounterMetric totalPolledCount = new CounterMetric();
    private final CounterMetric totalConsumerErrorCount = new CounterMetric();
    private final CounterMetric totalPollerMessageFailureCount = new CounterMetric();
    // indicates number of messages dropped due to error
    private final CounterMetric totalPollerMessageDroppedCount = new CounterMetric();

    private PartitionedBlockingQueueContainer blockingQueueContainer;

    // Force the consumer to start reading from this pointer. This is used in case of failures, or during initialization/reinitialization.
    private IngestionShardPointer forcedShardPointer = null;

    private DefaultStreamPoller(
        IngestionShardPointer startPointer,
        IngestionConsumerFactory consumerFactory,
        String consumerClientId,
        int shardId,
        IngestionEngine ingestionEngine,
        ResetState resetState,
        String resetValue,
        IngestionErrorStrategy errorStrategy,
        State initialState,
        long maxPollSize,
        int pollTimeout,
        int numProcessorThreads,
        int blockingQueueSize,
        long pointerBasedLagUpdateIntervalMs,
        IngestionMessageMapper.MapperType mapperType,
        Map<String, Object> mapperSettings,
        IngestPipelineExecutor pipelineExecutor,
        IngestionSource.WarmupConfig warmupConfig,
        IndexMetadata indexMetadata,
        IngestionPayloadDecoder payloadDecoder
    ) {
        this(
            startPointer,
            consumerFactory,
            consumerClientId,
            shardId,
            new PartitionedBlockingQueueContainer(
                numProcessorThreads,
                shardId,
                ingestionEngine,
                errorStrategy,
                blockingQueueSize,
                pipelineExecutor
            ),
            resetState,
            resetValue,
            errorStrategy,
            initialState,
            maxPollSize,
            pollTimeout,
            pointerBasedLagUpdateIntervalMs,
            ingestionEngine.config().getIndexSettings(),
            IngestionMessageMapper.create(mapperType.getName(), shardId, mapperSettings),
            warmupConfig,
            indexMetadata,
            payloadDecoder
        );
    }

    /**
     * Visible for testing.
     */
    DefaultStreamPoller(
        IngestionShardPointer startPointer,
        IngestionConsumerFactory consumerFactory,
        String consumerClientId,
        int shardId,
        PartitionedBlockingQueueContainer blockingQueueContainer,
        ResetState resetState,
        String resetValue,
        IngestionErrorStrategy errorStrategy,
        State initialState,
        long maxPollSize,
        int pollTimeout,
        long pointerBasedLagUpdateIntervalMs,
        IndexSettings indexSettings,
        IngestionMessageMapper messageMapper,
        IngestionSource.WarmupConfig warmupConfig,
        IndexMetadata indexMetadata,
        IngestionPayloadDecoder payloadDecoder
    ) {
        this.consumerFactory = Objects.requireNonNull(consumerFactory);
        this.consumerClientId = Objects.requireNonNull(consumerClientId);
        this.shardId = shardId;
        this.resetState = resetState;
        this.resetValue = resetValue;
        this.initialBatchStartPointer = startPointer;
        this.state = initialState;
        this.maxPollSize = maxPollSize;
        this.pollTimeout = pollTimeout;
        this.pointerBasedLagUpdateIntervalMs = pointerBasedLagUpdateIntervalMs;
        this.blockingQueueContainer = blockingQueueContainer;
        this.consumerThread = Executors.newSingleThreadExecutor(
            r -> new Thread(r, String.format(Locale.ROOT, "stream-poller-consumer-%d-%d", shardId, System.currentTimeMillis()))
        );
        this.errorStrategy = errorStrategy;
        this.indexName = indexSettings.getIndex().getName();
        this.messageMapper = Objects.requireNonNull(messageMapper);
        this.payloadDecoder = Objects.requireNonNull(payloadDecoder);
        this.warmupConfig = Objects.requireNonNull(warmupConfig);
        this.currentIndexMetadata = Objects.requireNonNull(indexMetadata);

        // handle initial poller states
        this.paused = initialState == State.PAUSED;
        // If warmup is disabled, mark as complete immediately
        if (!warmupConfig.isEnabled()) {
            this.warmupComplete = true;
        }
    }

    @Override
    public void start() {
        if (closed) {
            throw new RuntimeException("poller is closed!");
        }

        if (started) {
            throw new RuntimeException("poller is already running");
        }

        started = true;
        consumerThread.submit(this::startPoll);
        blockingQueueContainer.startProcessorThreads();
    }

    /**
     * Start the poller. visibile for testing
     */
    protected void startPoll() {
        if (!started) {
            throw new IllegalStateException("poller is not started!");
        }
        if (closed) {
            throw new IllegalStateException("poller is closed!");
        }
        logger.info("Starting poller for shard {}", shardId);

        // Initialize warmup if enabled
        if (warmupConfig.isEnabled() && !warmupComplete) {
            warmupStartTime = System.currentTimeMillis();
            state = State.WARMING_UP;
            logger.info("Starting warmup phase for index {} shard {}, waiting for lag to catch up", indexName, shardId);
        }

        while (true) {
            try {
                if (closed) {
                    setStateWithWarmupAwareness(State.CLOSED);
                    closeConsumer();
                    break;
                }

                // Initialize/reinitialization consumer
                if (this.consumer == null || reinitializeConsumer) {
                    handleConsumerInitialization();
                    continue;
                }

                // Update lag periodically. Lag is updated even if the poller is paused.
                updatePointerBasedLagIfNeeded();

                // Check warmup status if not yet complete
                if (!warmupComplete) {
                    updateWarmupStatus();
                }

                if (paused || isWriteBlockEnabled) {
                    setStateWithWarmupAwareness(State.PAUSED);
                    try {
                        Thread.sleep(DEFAULT_POLLER_SLEEP_PERIOD_MS);
                    } catch (Throwable e) {
                        logger.error("Error in pausing the poller of shard {}: {}", shardId, e);
                    }
                    continue;
                }

                setStateWithWarmupAwareness(State.POLLING);
                List<IngestionShardConsumer.ReadResult<? extends IngestionShardPointer, ? extends Message>> results;

                // Force the consumer to start from forcedShardPointer if available
                if (forcedShardPointer != null) {
                    results = consumer.readNext(forcedShardPointer, true, maxPollSize, pollTimeout);
                    forcedShardPointer = null;
                } else {
                    results = consumer.readNext(maxPollSize, pollTimeout);
                }

                if (results.isEmpty()) {
                    // no new records
                    setLastPolledMessageTimestamp(0);
                    Thread.sleep(DEFAULT_POLLER_SLEEP_PERIOD_MS);
                    continue;
                }

                setStateWithWarmupAwareness(State.PROCESSING);
                // processRecords returns failed shard pointers. Update forcedShardPointer to the failed pointer to retry on next iteration
                // in case of failures
                forcedShardPointer = processRecords(results);
            } catch (Exception e) {
                // Pause ingestion when an error is encountered while polling the streaming source.
                // Currently we do not have a good way to skip past the failing messages.
                // The user will have the option to manually update the offset and resume ingestion.
                // todo: support retry?
                logger.error("Pausing ingestion. Fatal error occurred in polling the shard {} for index {}: {}", shardId, indexName, e);
                totalConsumerErrorCount.inc();
                pause();
            }
        }
    }

    /**
     * Process records and write to the blocking queue. In case of error, return the shard pointer of the failed message.
     * Messages must be written to the blocking queue in the same order in which they were received from the consumer to
     * ensure ordering guarantees.
     */
    private IngestionShardPointer processRecords(
        List<IngestionShardConsumer.ReadResult<? extends IngestionShardPointer, ? extends Message>> results
    ) {
        IngestionShardPointer failedShardPointer = null;

        for (IngestionShardConsumer.ReadResult<? extends IngestionShardPointer, ? extends Message> result : results) {
            try {
                totalPolledCount.inc();

                // Decode payload to a field map before the mapper sees the message.
                // Errors here are caught below and handled by the configured DROP/BLOCK strategy.
                Map<String, Object> decodedPayload = payloadDecoder.decode(result.getMessage());

                // Use mapper to create ShardUpdateMessage
                ShardUpdateMessage shardUpdateMessage = messageMapper.mapAndProcess(
                    result.getPointer(),
                    result.getMessage(),
                    decodedPayload
                );

                blockingQueueContainer.add(shardUpdateMessage);
                setLastPolledMessageTimestamp(result.getMessage().getTimestamp() == null ? 0 : result.getMessage().getTimestamp());
                logger.debug(
                    "Put message {} with pointer {} to the blocking queue",
                    String.valueOf(result.getMessage().getPayload()),
                    result.getPointer().asString()
                );
            } catch (Exception e) {
                logger.error(
                    "[Default Poller] Error processing record. Index={}, Shard={}, pointer={}: error={}",
                    indexName,
                    shardId,
                    result.getPointer().asString(),
                    e
                );
                errorStrategy.handleError(e, IngestionErrorStrategy.ErrorStage.POLLING);
                totalPollerMessageFailureCount.inc();

                if (errorStrategy.shouldIgnoreError(e, IngestionErrorStrategy.ErrorStage.POLLING) == false) {
                    // Blocking error encountered. Pause poller to stop processing remaining updates.
                    pause();
                    failedShardPointer = result.getPointer();
                    break;
                } else {
                    totalPollerMessageDroppedCount.inc();
                }
            }
        }

        return failedShardPointer;
    }

    @Override
    public void pause() {
        if (closed) {
            throw new RuntimeException("consumer is closed!");
        }
        paused = true;
    }

    @Override
    public void resume() {
        if (closed) {
            throw new RuntimeException("consumer is closed!");
        }
        paused = false;
    }

    @Override
    public void close() {
        closed = true;
        synchronized (this) {
            notifyAll(); // wake the poller if it is waiting to retry consumer creation, so it can reach CLOSED promptly
        }
        if (!started) {
            logger.info("consumer thread not started");
            closePayloadDecoder();
            return;
        }
        long startTime = System.currentTimeMillis(); // Record the start time
        long timeout = 5000;
        while (state != State.CLOSED) {
            // Check if the timeout has been reached
            if (System.currentTimeMillis() - startTime > timeout) {
                logger.error("Timeout reached while waiting for shard {} to close", shardId);
                break; // Exit the loop if the timeout is reached
            }
            try {
                Thread.sleep(100);
            } catch (Throwable e) {
                logger.error("Error in closing the poller of shard {}: {}", shardId, e);
            }
        }
        consumerThread.shutdown();
        blockingQueueContainer.close();
        // Close only after the consumer thread has reached CLOSED (or the wait timed out), so any
        // in-flight decode() call on the consumer thread is not racing with resource cleanup here.
        closePayloadDecoder();
        logger.info("closed the poller of shard {}", shardId);
    }

    private void closePayloadDecoder() {
        try {
            payloadDecoder.close();
        } catch (Exception e) {
            logger.warn("Error closing payload decoder for shard {}: {}", shardId, e.getMessage());
        }
    }

    @Override
    public boolean isPaused() {
        return paused;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean isWarmupComplete() {
        return warmupComplete || !warmupConfig.isEnabled();
    }

    /**
     * Sets the poller state with warmup-aware logic.
     * During warmup, POLLING and PROCESSING states are reported as WARMING_UP
     * to allow monitoring via the ingestion state API.
     *
     * @param newState the desired state to set
     */
    private void setStateWithWarmupAwareness(State newState) {
        // CLOSED and PAUSED always take effect
        if (newState == State.CLOSED || newState == State.PAUSED) {
            this.state = newState;
            return;
        }

        // During warmup, stay in WARMING_UP instead of POLLING/PROCESSING
        if (!isWarmupComplete()) {
            this.state = State.WARMING_UP;
            return;
        }

        this.state = newState;
    }

    @Override
    public boolean awaitWarmupComplete(long timeoutMs) throws InterruptedException {
        if (!warmupConfig.isEnabled() || isWarmupComplete()) {
            return true;
        }

        boolean completed = warmupLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
        if (!completed) {
            logger.warn(
                "Warmup timeout for index {} shard {} - proceeding with current lag (warmupComplete={})",
                indexName,
                shardId,
                isWarmupComplete()
            );
        }
        return completed;
    }

    /**
     * Updates the warmup configuration dynamically.
     * Called when index settings are changed at runtime.
     * The updated config takes effect on the next polling loop iteration via updateWarmupStatus().
     */
    @Override
    public void updateWarmupConfig(IngestionSource.WarmupConfig newConfig) {
        this.warmupConfig = newConfig;
        logger.info(
            "Warmup config updated for index {} shard {}: timeout={}, lagThreshold={}",
            indexName,
            shardId,
            newConfig.timeout(),
            newConfig.lagThreshold()
        );
    }

    /**
     * Check if warmup conditions are met and mark warmup as complete if so.
     *
     * Warmup uses offset-based lag (cachedPointerBasedLag) which tracks the difference between
     * the current consumer position and the end of the stream. This is the preferred mode for
     * Kafka and other sources that support offset-based lag calculation.
     * Note: cachedPointerBasedLag is -1 by default (indicating no messages consumed yet) and is only updated after updatePointerBasedLagIfNeeded()
     * is called.
     */
    private void updateWarmupStatus() {
        // Skip warmup if poller is paused or warmup is disabled
        if (paused || !warmupConfig.isEnabled()) {
            warmupComplete = true;
            warmupLatch.countDown();
            logger.info(
                "Warmup skipped for index {} shard {} - {}",
                indexName,
                shardId,
                paused ? "poller is paused" : "warmup is disabled"
            );
            return;
        }

        long currentLag = cachedPointerBasedLag;
        long threshold = warmupConfig.lagThreshold();

        long elapsedTime = System.currentTimeMillis() - warmupStartTime;
        boolean lagBelowThreshold = currentLag >= 0 && currentLag <= threshold;
        boolean timeoutReached = elapsedTime >= warmupConfig.timeout().millis();

        if (lagBelowThreshold) {
            warmupComplete = true;
            warmupLatch.countDown();
            logger.info(
                "Warmup complete for index {} shard {} - lag {} is at or below threshold {}",
                indexName,
                shardId,
                currentLag,
                threshold
            );
        } else if (timeoutReached) {
            warmupComplete = true;
            warmupLatch.countDown();
            logger.warn(
                "Warmup timeout for index {} shard {} after {}ms - proceeding with lag {} (threshold was {})",
                indexName,
                shardId,
                elapsedTime,
                currentLag,
                threshold
            );
        }
    }

    /**
     * Returns the batch start pointer from where the poller can resume in case of shard recovery. The poller and
     * processor are decoupled in this implementation, and hence the latest pointer tracked by the processor acts as the
     * recovery/start point. In case the processor has not started tracking, then the initial batchStartPointer used by
     * the poller acts as the start point. If multiple processor threads are used, the minimum shard pointer across
     * processors indicates the start point.
     */
    @Override
    public IngestionShardPointer getBatchStartPointer() {
        return blockingQueueContainer.getCurrentShardPointers()
            .stream()
            .filter(Objects::nonNull)
            .min(Comparator.naturalOrder())
            .orElseGet(() -> initialBatchStartPointer);
    }

    @Override
    public PollingIngestStats getStats() {
        MessageProcessorRunnable.MessageProcessorMetrics processorMetrics = blockingQueueContainer.getMessageProcessorMetrics();
        PollingIngestStats.Builder builder = new PollingIngestStats.Builder();
        // set processor stats
        builder.setTotalProcessedCount(processorMetrics.processedCounter().count());
        builder.setTotalInvalidMessageCount(processorMetrics.invalidMessageCounter().count());
        builder.setTotalProcessorVersionConflictsCount(processorMetrics.versionConflictCounter().count());
        builder.setTotalProcessorFailedCount(processorMetrics.failedMessageCounter().count());
        builder.setTotalProcessorFailuresDroppedCount(processorMetrics.failedMessageDroppedCounter().count());
        builder.setTotalProcessorThreadInterruptCount(processorMetrics.processorThreadInterruptCounter().count());
        // set consumer stats
        builder.setTotalPolledCount(totalPolledCount.count());
        builder.setTotalConsumerErrorCount(totalConsumerErrorCount.count());
        builder.setTotalPollerMessageFailureCount(totalPollerMessageFailureCount.count());
        builder.setTotalPollerMessageDroppedCount(totalPollerMessageDroppedCount.count());
        builder.setLagInMillis(computeTimeBasedLag());
        builder.setPointerBasedLag(cachedPointerBasedLag);
        return builder.build();
    }

    /**
     * Returns the lag in milliseconds since the last polled message
     */
    private long computeTimeBasedLag() {
        if (lastPolledMessageTimestamp == 0 || paused) {
            return 0;
        }

        return System.currentTimeMillis() - lastPolledMessageTimestamp;
    }

    private void setLastPolledMessageTimestamp(long timestamp) {
        if (lastPolledMessageTimestamp != timestamp) {
            lastPolledMessageTimestamp = timestamp;
        }
    }

    /**
     * Update the cached pointer-based lag if enough time has elapsed since the last update.
     * If pointerBasedLagUpdateIntervalMs is 0, pointer-based lag calculation is disabled.
     */
    private void updatePointerBasedLagIfNeeded() {
        // If interval is 0, pointer-based lag is disabled
        if (pointerBasedLagUpdateIntervalMs == 0) {
            return;
        }

        long currentTime = System.currentTimeMillis();
        if (consumer != null && (currentTime - lastPointerBasedLagUpdateTime >= pointerBasedLagUpdateIntervalMs)) {
            try {
                // update the lastPointerBasedLagUpdateTime first, to avoid load on streaming source in case of errors
                lastPointerBasedLagUpdateTime = currentTime;
                cachedPointerBasedLag = consumer.getPointerBasedLag(initialBatchStartPointer);
            } catch (Exception e) {
                logger.warn("Failed to update lag for index {} shard {}: {}", indexName, shardId, e.getMessage());
            }
        }
    }

    public State getState() {
        return this.state;
    }

    @Override
    public IngestionErrorStrategy getErrorStrategy() {
        return this.errorStrategy;
    }

    @Override
    public void updateErrorStrategy(IngestionErrorStrategy errorStrategy) {
        this.errorStrategy = errorStrategy;
        blockingQueueContainer.updateErrorStrategy(errorStrategy);
    }

    @Override
    public boolean isWriteBlockEnabled() {
        return isWriteBlockEnabled;
    }

    @Override
    public void setWriteBlockEnabled(boolean isWriteBlockEnabled) {
        this.isWriteBlockEnabled = isWriteBlockEnabled;
    }

    @Nullable
    @Override
    public IngestionShardConsumer getConsumer() {
        return consumer;
    }

    /**
     * Mark the poller's consumer for reinitialization. A new consumer will be initialized and start consuming from the
     * latest batchStartPointer using the updated index metadata.
     * @param updatedIndexMetadata the updated index metadata with new configuration parameters
     */
    @Override
    public synchronized void requestConsumerReinitialization(IndexMetadata updatedIndexMetadata) {
        if (closed) {
            logger.warn("Cannot reinitialize consumer for closed poller of shard {}", shardId);
            return;
        }

        this.currentIndexMetadata = updatedIndexMetadata;
        logger.info("Configuration parameters updated for index {} shard {}, requesting consumer reinitialization", indexName, shardId);
        reinitializeConsumer = true;
        notifyAll(); // wake the poller if it is waiting to retry consumer creation
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        try {
            if (event.blocksChanged() == false) {
                return;
            }

            final ClusterState state = event.state();
            isWriteBlockEnabled = state.blocks().indexBlocked(ClusterBlockLevel.WRITE, indexName);

        } catch (Exception e) {
            logger.error("Error applying cluster state in stream poller", e);
            throw e;
        }
    }

    /**
     * Handles the reset state logic.
     * Returns the resulting IngestionShardPointer for reset or null if no reset required.
     */
    private IngestionShardPointer getResetShardPointer() {
        IngestionShardPointer resetPointer = null;
        if (resetState != ResetState.NONE && consumer != null) {
            switch (resetState) {
                case EARLIEST:
                    resetPointer = consumer.earliestPointer();
                    logger.info("Resetting pointer by seeking to earliest pointer {}", resetPointer.asString());
                    break;
                case LATEST:
                    resetPointer = consumer.latestPointer();
                    logger.info("Resetting pointer by seeking to latest pointer {}", resetPointer.asString());
                    break;
                case RESET_BY_OFFSET:
                    resetPointer = consumer.pointerFromOffset(resetValue);
                    logger.info("Resetting pointer by seeking to pointer {}", resetPointer.asString());
                    break;
                case RESET_BY_TIMESTAMP:
                    resetPointer = consumer.pointerFromTimestampMillis(Long.parseLong(resetValue));
                    logger.info(
                        "Resetting pointer by seeking to timestamp {}, corresponding pointer {}",
                        resetValue,
                        resetPointer.asString()
                    );
                    break;
            }
            resetState = ResetState.NONE;
        }

        return resetPointer;
    }

    /**
     * Handles consumer initialization and reinitialization logic. Closes existing consumer if available and clears the
     * blocking queues before initializing a new consumer. Also forces the consumer to start reading from the initial
     * batchStartPointer if first time initialization, or from the latest available batchStartPointer on reinitialization.
     */
    private void handleConsumerInitialization() {
        // retrieve batchStartPointer before clearing the partition blocking queues
        IngestionShardPointer restartPointer = getBatchStartPointer();
        closeConsumer();
        blockingQueueContainer.clearAllQueues();
        initializeConsumer();

        if (this.consumer == null) {
            return;
        }

        // Handle consumer offset reset the first time an index is created. The reset offset takes precedence if available.
        IngestionShardPointer resetShardPointer = getResetShardPointer();
        if (resetShardPointer != null) {
            initialBatchStartPointer = resetShardPointer;
            restartPointer = resetShardPointer;
        }

        // Force the consumer to start from the batchStartPointer. This will be the initialBatchStartPointer for first
        // time initialization, or the latest batchStartPointer based on processed messages.
        forcedShardPointer = restartPointer;
    }

    /**
     * Initializes the consumer using the provided consumerFactory. If an error is encountered during initialization,
     * the poller thread sleeps for the provided duration before retrying/proceeding with the polling loop.
     */
    private void initializeConsumer() {
        // Only snapshot state under the lock. Consumer creation and the retry sleep can block for a long time and must not
        // hold the monitor, otherwise requestConsumerReinitialization (called on the cluster state applier thread) would block.
        final IndexMetadata metadataToUse;
        synchronized (this) {
            reinitializeConsumer = false;
            metadataToUse = currentIndexMetadata;
        }
        try {
            this.consumer = consumerFactory.createShardConsumer(consumerClientId, shardId, metadataToUse);
            logger.info("Successfully initialized consumer for shard {}", shardId);
        } catch (Exception e) {
            logger.warn("Failed to create consumer for shard {}: {}", shardId, e.getMessage());
            totalConsumerErrorCount.inc();
            awaitConsumerInitRetry();
        }
    }

    /**
     * Waits up to {@link #CONSUMER_INIT_RETRY_INTERVAL_MS} before the next consumer creation attempt. Returns early if
     * a reinitialization is requested (e.g. a corrected ingestion source config) or the poller is closed. Uses a timed
     * wait on this monitor, which releases the lock, so requestConsumerReinitialization is never blocked.
     */
    private synchronized void awaitConsumerInitRetry() {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CONSUMER_INIT_RETRY_INTERVAL_MS);
        long remaining;
        // loop guards against spurious wakeups
        while (reinitializeConsumer == false && closed == false && (remaining = deadline - System.nanoTime()) > 0) {
            try {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Closes the consumer gracefully. This should be called when reinitializing or shutting down the poller.
     */
    private void closeConsumer() {
        if (this.consumer != null) {
            try {
                logger.info("Closing consumer for index {} shard {}", indexName, shardId);
                this.consumer.close();
                this.consumer = null;
            } catch (Exception e) {
                logger.warn("Error closing consumer for index {} shard {}: {}", indexName, shardId, e.getMessage());
            }
        }
    }

    /**
     * Builder for DefaultStreamPoller
     */
    public static class Builder {
        private IngestionShardPointer startPointer;
        private IngestionConsumerFactory consumerFactory;
        private String consumerClientId;
        private int shardId;
        private IngestionEngine ingestionEngine;
        private ResetState resetState = ResetState.LATEST;
        private String resetValue = "";
        private IngestionErrorStrategy errorStrategy;
        private State initialState = State.NONE;
        private long maxPollSize = 1000;
        private int pollTimeout = 1000;
        private int numProcessorThreads = 1;
        private int blockingQueueSize = 100;
        private long pointerBasedLagUpdateIntervalMs = 10000;
        private IngestionMessageMapper.MapperType mapperType = IngestionMessageMapper.MapperType.DEFAULT;
        private Map<String, Object> mapperSettings = Collections.emptyMap();
        private IngestPipelineExecutor pipelineExecutor;
        // Warmup configuration - default matches IndexMetadata settings
        private IngestionSource.WarmupConfig warmupConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 100L);
        private IndexMetadata indexMetadata;
        private IngestionPayloadDecoder payloadDecoder = new XContentIngestionPayloadDecoder();

        /**
         * Initialize the builder with mandatory parameters
         */
        public Builder(
            IngestionShardPointer startPointer,
            IngestionConsumerFactory consumerFactory,
            String consumerClientId,
            int shardId,
            IngestionEngine ingestionEngine
        ) {
            this.startPointer = startPointer;
            this.consumerFactory = Objects.requireNonNull(consumerFactory);
            this.consumerClientId = Objects.requireNonNull(consumerClientId);
            this.shardId = shardId;
            this.ingestionEngine = Objects.requireNonNull(ingestionEngine);
            this.errorStrategy = new DropIngestionErrorStrategy("poller");
        }

        /**
         * Set error strategy
         */
        public Builder errorStrategy(IngestionErrorStrategy errorStrategy) {
            this.errorStrategy = Objects.requireNonNull(errorStrategy);
            return this;
        }

        /**
         * Set reset state
         */
        public Builder resetState(ResetState resetState) {
            this.resetState = resetState;
            return this;
        }

        /**
         * Set reset value
         */
        public Builder resetValue(String resetValue) {
            this.resetValue = resetValue;
            return this;
        }

        /**
         * Set initial state
         */
        public Builder initialState(State initialState) {
            this.initialState = initialState;
            return this;
        }

        /**
         * Set max poll size
         */
        public Builder maxPollSize(long maxPollSize) {
            this.maxPollSize = maxPollSize;
            return this;
        }

        /**
         * Set poll timeout
         */
        public Builder pollTimeout(int pollTimeout) {
            this.pollTimeout = pollTimeout;
            return this;
        }

        /**
         * Set number of processor threads
         */
        public Builder numProcessorThreads(int numProcessorThreads) {
            this.numProcessorThreads = numProcessorThreads;
            return this;
        }

        /**
         * Set blocking queue size
         */
        public Builder blockingQueueSize(int blockingQueueSize) {
            this.blockingQueueSize = blockingQueueSize;
            return this;
        }

        /**
         * Set pointer-based lag update interval in milliseconds
         */
        public Builder pointerBasedLagUpdateInterval(long pointerBasedLagUpdateInterval) {
            this.pointerBasedLagUpdateIntervalMs = pointerBasedLagUpdateInterval;
            return this;
        }

        /**
         * Set mapper type
         */
        public Builder mapperType(IngestionMessageMapper.MapperType mapperType) {
            this.mapperType = mapperType;
            return this;
        }

        /**
         * Set mapper settings
         */
        public Builder mapperSettings(Map<String, Object> mapperSettings) {
            this.mapperSettings = mapperSettings != null ? mapperSettings : Collections.emptyMap();
            return this;
        }

        /**
         * Set pipeline executor for ingest pipeline execution
         */
        public Builder pipelineExecutor(IngestPipelineExecutor pipelineExecutor) {
            this.pipelineExecutor = pipelineExecutor;
            return this;
        }

        /**
         * Set the payload decoder to use for deserializing raw message bytes.
         */
        public Builder payloadDecoder(IngestionPayloadDecoder payloadDecoder) {
            this.payloadDecoder = payloadDecoder;
            return this;
        }

        /**
         * Set warmup configuration
         */
        public Builder warmupConfig(IngestionSource.WarmupConfig warmupConfig) {
            this.warmupConfig = Objects.requireNonNull(warmupConfig);
            return this;
        }

        /**
         * Set the index metadata used to create the consumer.
         */
        public Builder indexMetadata(IndexMetadata indexMetadata) {
            this.indexMetadata = Objects.requireNonNull(indexMetadata);
            return this;
        }

        /**
         * Build the DefaultStreamPoller instance
         */
        public DefaultStreamPoller build() {
            return new DefaultStreamPoller(
                startPointer,
                consumerFactory,
                consumerClientId,
                shardId,
                ingestionEngine,
                resetState,
                resetValue,
                errorStrategy,
                initialState,
                maxPollSize,
                pollTimeout,
                numProcessorThreads,
                blockingQueueSize,
                pointerBasedLagUpdateIntervalMs,
                mapperType,
                mapperSettings,
                pipelineExecutor,
                warmupConfig,
                indexMetadata,
                payloadDecoder
            );
        }
    }
}
