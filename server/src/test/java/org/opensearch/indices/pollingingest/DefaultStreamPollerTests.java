/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.indices.pollingingest;

import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlock;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.block.ClusterBlocks;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IngestionSource;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.IngestionConsumerFactory;
import org.opensearch.index.IngestionShardConsumer;
import org.opensearch.index.engine.FakeIngestionSource;
import org.opensearch.index.engine.IngestionEngine;
import org.opensearch.indices.pollingingest.mappers.DefaultIngestionMessageMapper;
import org.opensearch.test.IndexSettingsModule;
import org.opensearch.test.OpenSearchTestCase;
import org.junit.After;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DefaultStreamPollerTests extends OpenSearchTestCase {
    private DefaultStreamPoller poller;
    private FakeIngestionSource.FakeIngestionConsumerFactory fakeConsumerFactory;
    private MessageProcessorRunnable processorRunnable;
    private MessageProcessorRunnable.MessageProcessor processor;
    private List<byte[]> messages;
    private final int awaitTime = 300;
    private final int sleepTime = 300;
    private DropIngestionErrorStrategy errorStrategy;
    private PartitionedBlockingQueueContainer partitionedBlockingQueueContainer;
    private IngestionEngine engine;
    private IndexSettings indexSettings;
    private IndexMetadata indexMetadata;

    @Before
    public void setUp() throws Exception {
        super.setUp();
        messages = new ArrayList<>();
        messages.add("{\"_id\":\"1\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"2\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));
        fakeConsumerFactory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages);
        processor = mock(MessageProcessorRunnable.MessageProcessor.class);
        errorStrategy = new DropIngestionErrorStrategy("ingestion_source");
        processorRunnable = new MessageProcessorRunnable(new ArrayBlockingQueue<>(5), processor, errorStrategy, "test_index", 0);
        partitionedBlockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        engine = mock(IngestionEngine.class);
        indexSettings = IndexSettingsModule.newIndexSettings("index", Settings.EMPTY);
        indexMetadata = indexSettings.getIndexMetadata();
        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        partitionedBlockingQueueContainer.startProcessorThreads();
    }

    @After
    public void tearDown() throws Exception {
        if (!poller.isClosed()) {
            poller.close();
        }
        partitionedBlockingQueueContainer.close();
        super.tearDown();
    }

    public void testPauseAndResume() throws InterruptedException {
        // We'll use a latch that counts the number of messages processed.
        CountDownLatch pauseLatch = new CountDownLatch(2);
        doAnswer(invocation -> {
            pauseLatch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.pause();
        poller.start();

        // Wait briefly to ensure that no processing occurs.
        boolean processedWhilePaused = pauseLatch.await(awaitTime, TimeUnit.MILLISECONDS);
        // Expecting the latch NOT to reach zero because we are paused.
        assertFalse("Messages should not be processed while paused", processedWhilePaused);
        assertEquals(DefaultStreamPoller.State.PAUSED, poller.getState());
        assertTrue(poller.isPaused());
        verify(processor, never()).process(any(), any());

        CountDownLatch resumeLatch = new CountDownLatch(2);
        doAnswer(invocation -> {
            resumeLatch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.resume();
        resumeLatch.await();
        assertFalse(poller.isPaused());
        // 2 messages are processed
        verify(processor, times(2)).process(any(), any());
    }

    public void testCloseWithoutStart() {
        poller.close();
        assertTrue(poller.isClosed());
    }

    public void testClose() throws InterruptedException {
        poller.start();
        waitUntil(() -> poller.getState() == DefaultStreamPoller.State.POLLING, awaitTime, TimeUnit.MILLISECONDS);
        poller.close();
        assertTrue(poller.isClosed());
        assertEquals(DefaultStreamPoller.State.CLOSED, poller.getState());
    }

    public void testResetStateEarliest() throws InterruptedException {
        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(1),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.EARLIEST,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        CountDownLatch latch = new CountDownLatch(2);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.start();
        latch.await();

        // 2 messages are processed
        verify(processor, times(2)).process(any(), any());
    }

    public void testResetStateLatest() throws InterruptedException {
        // Clear messages first and add them after poller starts
        // This ensures latestPointer() returns the correct value at initialization time
        messages.clear();

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.LATEST,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Set up latch to wait for 2 messages to be processed
        CountDownLatch latch = new CountDownLatch(2);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.start();
        waitUntil(() -> poller.getState() == DefaultStreamPoller.State.POLLING, awaitTime, TimeUnit.MILLISECONDS);

        // Verify batch start pointer was set to latest (which is 0 since messages list was empty)
        assertEquals(new FakeIngestionSource.FakeIngestionShardPointer(0), poller.getBatchStartPointer());

        // Now add messages after poller has started with LATEST reset
        messages.add("{\"_id\":\"1\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"2\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));

        // Wait for messages to be processed
        latch.await();

        // Verify that the messages added after starting from latest are processed
        verify(processor, times(2)).process(any(), any());
    }

    public void testResetStateRewindByOffset() throws InterruptedException {
        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(2),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.RESET_BY_OFFSET,
            "1",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.start();
        latch.await();
        // 1 message is processed
        verify(processor, times(1)).process(any(), any());
    }

    public void testStartPollWithoutStart() {
        try {
            poller.startPoll();
            fail("Expected an exception to be thrown");
        } catch (IllegalStateException e) {
            assertEquals("poller is not started!", e.getMessage());
        }
    }

    public void testStartClosedPoller() throws InterruptedException {
        poller.start();
        waitUntil(() -> poller.getState() == DefaultStreamPoller.State.POLLING, awaitTime, TimeUnit.MILLISECONDS);
        poller.close();
        try {
            poller.startPoll();
            fail("Expected an exception to be thrown");
        } catch (IllegalStateException e) {
            assertEquals("poller is closed!", e.getMessage());
        }
    }

    public void testDropErrorIngestionStrategy() throws TimeoutException, InterruptedException {
        messages.add("{\"_id\":\"3\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"4\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));
        FakeIngestionSource.FakeIngestionConsumer fakeConsumer = fakeConsumerFactory.createShardConsumer("", 0, indexMetadata);
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch1 = fakeConsumer.readNext(
                    fakeConsumer.earliestPointer(),
                    true,
                    2,
                    100
                );
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch2 = fakeConsumer.readNext(
                    new FakeIngestionSource.FakeIngestionShardPointer(1),
                    true,
                    2,
                    100
                );
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockConsumer.getShardId()).thenReturn(0);
        when(mockConsumer.readNext(any(), anyBoolean(), anyLong(), anyInt())).thenReturn(readResultsBatch1);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(readResultsBatch2).thenReturn(Collections.emptyList());

        IngestionErrorStrategy errorStrategy = spy(new DropIngestionErrorStrategy("ingestion_source"));
        ArrayBlockingQueue mockQueue = mock(ArrayBlockingQueue.class);
        doThrow(new RuntimeException()).doNothing().when(mockQueue).put(any());
        processorRunnable = new MessageProcessorRunnable(mockQueue, processor, errorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        blockingQueueContainer.startProcessorThreads();

        IngestionConsumerFactory mockConsumerFactory = mock(IngestionConsumerFactory.class);
        when(mockConsumerFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        poller.start();
        Thread.sleep(sleepTime);
        PollingIngestStats pollingIngestStats = poller.getStats();

        assertThat(pollingIngestStats.getConsumerStats().totalPollerMessageFailureCount(), is(1L));
        assertThat(pollingIngestStats.getConsumerStats().totalPollerMessageDroppedCount(), is(1L));
        verify(errorStrategy, times(1)).handleError(any(), eq(IngestionErrorStrategy.ErrorStage.POLLING));
        verify(mockQueue, times(4)).put(any());
        blockingQueueContainer.close();
    }

    public void testBlockErrorIngestionStrategy() throws TimeoutException, InterruptedException {
        messages.add("{\"_id\":\"3\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"4\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));
        FakeIngestionSource.FakeIngestionConsumer fakeConsumer = fakeConsumerFactory.createShardConsumer("", 0, indexMetadata);
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch1 = fakeConsumer.readNext(
                    fakeConsumer.earliestPointer(),
                    true,
                    2,
                    100
                );
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch2 = fakeConsumer.readNext(
                    new FakeIngestionSource.FakeIngestionShardPointer(1),
                    true,
                    2,
                    100
                );
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockConsumer.getShardId()).thenReturn(0);
        when(mockConsumer.readNext(any(), anyBoolean(), anyLong(), anyInt())).thenReturn(readResultsBatch1);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(readResultsBatch2).thenReturn(Collections.emptyList());

        IngestionErrorStrategy errorStrategy = spy(new BlockIngestionErrorStrategy("ingestion_source"));
        ArrayBlockingQueue mockQueue = mock(ArrayBlockingQueue.class);
        doThrow(new RuntimeException()).doNothing().when(mockQueue).put(any());
        processorRunnable = new MessageProcessorRunnable(mockQueue, processor, errorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        blockingQueueContainer.startProcessorThreads();
        IngestionConsumerFactory mockConsumerFactory = mock(IngestionConsumerFactory.class);
        when(mockConsumerFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        poller.start();
        Thread.sleep(sleepTime);

        PollingIngestStats pollingIngestStats = poller.getStats();
        assertThat(pollingIngestStats.getConsumerStats().totalPollerMessageDroppedCount(), is(0L));
        verify(errorStrategy, times(1)).handleError(any(), eq(IngestionErrorStrategy.ErrorStage.POLLING));
        assertEquals(DefaultStreamPoller.State.PAUSED, poller.getState());
        assertTrue(poller.isPaused());
        blockingQueueContainer.close();
    }

    public void testProcessingErrorWithBlockErrorIngestionStrategy() throws TimeoutException, InterruptedException {
        messages.add("{\"_id\":\"3\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"4\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));

        doThrow(new RuntimeException("Error processing update")).when(processor).process(any(), any());
        BlockIngestionErrorStrategy mockErrorStrategy = spy(new BlockIngestionErrorStrategy("ingestion_source"));
        processorRunnable = new MessageProcessorRunnable(new ArrayBlockingQueue<>(5), processor, mockErrorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        blockingQueueContainer.startProcessorThreads();

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            mockErrorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        poller.start();
        Thread.sleep(sleepTime);

        verify(mockErrorStrategy, times(1)).handleError(any(), eq(IngestionErrorStrategy.ErrorStage.PROCESSING));
        verify(processor, times(1)).process(any(), any());
        // poller will continue to poll if an error is encountered during message processing but will be blocked by
        // the write to blockingQueue
        assertEquals(DefaultStreamPoller.State.POLLING, poller.getState());
        blockingQueueContainer.close();
    }

    public void testUpdateErrorStrategy() {
        assertTrue(poller.getErrorStrategy() instanceof DropIngestionErrorStrategy);
        assertTrue(processorRunnable.getErrorStrategy() instanceof DropIngestionErrorStrategy);
        poller.updateErrorStrategy(new BlockIngestionErrorStrategy("ingestion_source"));
        assertTrue(poller.getErrorStrategy() instanceof BlockIngestionErrorStrategy);
        assertTrue(processorRunnable.getErrorStrategy() instanceof BlockIngestionErrorStrategy);
    }

    public void testPersistedBatchStartPointer() throws TimeoutException, InterruptedException {
        messages.add("{\"_id\":\"3\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"4\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));
        FakeIngestionSource.FakeIngestionConsumer fakeConsumer = fakeConsumerFactory.createShardConsumer("", 0, indexMetadata);
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch1 = fakeConsumer.readNext(
                    fakeConsumer.earliestPointer(),
                    true,
                    2,
                    100
                );
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> readResultsBatch2 = fakeConsumer.readNext(
                    new FakeIngestionSource.FakeIngestionShardPointer(2),
                    true,
                    2,
                    100
                );

        // This test publishes 4 messages, so use blocking queue of size 3. This ensures the poller is blocked when adding the 4th message
        // for validation.
        IngestionErrorStrategy errorStrategy = spy(new BlockIngestionErrorStrategy("ingestion_source"));
        doThrow(new RuntimeException()).when(processor).process(any(), any());
        processorRunnable = new MessageProcessorRunnable(new ArrayBlockingQueue<>(3), processor, errorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        blockingQueueContainer.startProcessorThreads();
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockConsumer.getShardId()).thenReturn(0);
        when(mockConsumer.readNext(any(), anyBoolean(), anyLong(), anyInt())).thenReturn(readResultsBatch1);

        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(readResultsBatch2).thenReturn(Collections.emptyList());
        IngestionConsumerFactory mockConsumerFactory = mock(IngestionConsumerFactory.class);
        when(mockConsumerFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        poller.start();
        Thread.sleep(sleepTime);

        assertEquals(new FakeIngestionSource.FakeIngestionShardPointer(0), poller.getBatchStartPointer());
        blockingQueueContainer.close();
    }

    public void testBatchStartPointerUsesFirstQueuedPointerWhenProcessorPointerIsNull() throws InterruptedException {
        MessageProcessorRunnable processorRunnable = new MessageProcessorRunnable(
            new ArrayBlockingQueue<>(5),
            processor,
            errorStrategy,
            "test_index",
            0
        );
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);
        DefaultStreamPoller poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        blockingQueueContainer.add(createShardUpdateMessage(5, "1"));

        assertNull(processorRunnable.getCurrentShardPointer());
        assertEquals(new FakeIngestionSource.FakeIngestionShardPointer(5), poller.getBatchStartPointer());
        blockingQueueContainer.close();
        poller.close();
    }

    public void testFirstQueuedPointerIsClearedWhenQueuePutFails() throws InterruptedException {
        ArrayBlockingQueue mockQueue = mock(ArrayBlockingQueue.class);
        doThrow(new RuntimeException("put failed")).when(mockQueue).put(any());
        MessageProcessorRunnable processorRunnable = new MessageProcessorRunnable(mockQueue, processor, errorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);

        RuntimeException exception = expectThrows(
            RuntimeException.class,
            () -> blockingQueueContainer.add(createShardUpdateMessage(5, "1"))
        );
        assertEquals("put failed", exception.getMessage());
        assertEquals(Collections.singletonList(null), blockingQueueContainer.getCurrentShardPointers());
        blockingQueueContainer.close();
    }

    public void testConsumerReinitializationUsesRestartPointerCapturedBeforeClearingQueues() throws Exception {
        ArrayBlockingQueue mockQueue = mock(ArrayBlockingQueue.class);
        processorRunnable = new MessageProcessorRunnable(mockQueue, processor, errorStrategy, "test_index", 0);
        PartitionedBlockingQueueContainer blockingQueueContainer = new PartitionedBlockingQueueContainer(processorRunnable, 0);

        IngestionShardConsumer initialConsumer = mock(IngestionShardConsumer.class);
        IngestionShardConsumer reinitializedConsumer = mock(IngestionShardConsumer.class);
        when(initialConsumer.getShardId()).thenReturn(0);
        when(reinitializedConsumer.getShardId()).thenReturn(0);

        FakeIngestionSource.FakeIngestionShardPointer initialPointer = new FakeIngestionSource.FakeIngestionShardPointer(3);
        FakeIngestionSource.FakeIngestionShardPointer queuedPointer = new FakeIngestionSource.FakeIngestionShardPointer(7);
        FakeIngestionSource.FakeIngestionMessage message = new FakeIngestionSource.FakeIngestionMessage(
            "{\"_id\":\"1\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8)
        );
        List<
            IngestionShardConsumer.ReadResult<
                FakeIngestionSource.FakeIngestionShardPointer,
                FakeIngestionSource.FakeIngestionMessage>> results = Collections.singletonList(
                    new IngestionShardConsumer.ReadResult<>(queuedPointer, message)
                );

        when(initialConsumer.readNext(eq(initialPointer), eq(true), anyLong(), anyInt())).thenReturn(results);
        when(initialConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());
        when(reinitializedConsumer.readNext(eq(queuedPointer), eq(true), anyLong(), anyInt())).thenReturn(Collections.emptyList());
        when(reinitializedConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        IngestionConsumerFactory mockConsumerFactory = mock(IngestionConsumerFactory.class);
        when(mockConsumerFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(initialConsumer)
            .thenReturn(reinitializedConsumer);

        poller = new DefaultStreamPoller(
            initialPointer,
            mockConsumerFactory,
            "",
            0,
            blockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        poller.start();
        assertBusy(() -> assertEquals(queuedPointer, poller.getBatchStartPointer()), 30, TimeUnit.SECONDS);

        poller.requestConsumerReinitialization(indexMetadata);

        assertBusy(() -> verify(reinitializedConsumer).readNext(eq(queuedPointer), eq(true), anyLong(), anyInt()), 30, TimeUnit.SECONDS);
        blockingQueueContainer.close();
    }

    public void testReinitializationRequestedWhileTheConsumerCannotBeCreatedUsesTheNewMetadata() throws Exception {
        IndexMetadata corrected = IndexMetadata.builder(indexMetadata).version(indexMetadata.getVersion() + 1).build();
        IngestionShardConsumer consumer = mock(IngestionShardConsumer.class);
        when(consumer.getShardId()).thenReturn(0);
        when(consumer.readNext(any(), anyBoolean(), anyLong(), anyInt())).thenReturn(Collections.emptyList());
        when(consumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        // creation fails for as long as the poller only has the original (misconfigured) metadata
        IngestionConsumerFactory factory = mock(IngestionConsumerFactory.class);
        when(factory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenAnswer(invocation -> {
            if (invocation.getArgument(2) != corrected) {
                throw new IllegalArgumentException("misconfigured");
            }
            return consumer;
        });

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            factory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
        poller.start();
        assertBusy(
            () -> verify(factory, atLeastOnce()).createShardConsumer(anyString(), anyInt(), eq(indexMetadata)),
            30,
            TimeUnit.SECONDS
        );
        assertNull(poller.getConsumer());

        // the request must not block while the poller thread is in the creation retry sleep
        long startNanos = System.nanoTime();
        poller.requestConsumerReinitialization(corrected);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue("requestConsumerReinitialization blocked for " + elapsedMillis + " ms", elapsedMillis < 2000);

        // the creation retry picks up the corrected metadata
        assertBusy(() -> assertSame(consumer, poller.getConsumer()), 30, TimeUnit.SECONDS);
    }

    /**
     * The poller waits before retrying a failed consumer creation. A reinitialization request (e.g. a corrected ingestion
     * source config) must end that wait early instead of leaving the corrected metadata unused for the full retry interval.
     */
    public void testReinitializationRequestWakesPollerWaitingToRetryConsumerCreation() throws Exception {
        IndexMetadata corrected = IndexMetadata.builder(indexMetadata).version(indexMetadata.getVersion() + 1).build();
        IngestionShardConsumer consumer = mock(IngestionShardConsumer.class);
        when(consumer.getShardId()).thenReturn(0);
        when(consumer.readNext(any(), anyBoolean(), anyLong(), anyInt())).thenReturn(Collections.emptyList());
        when(consumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        // creation fails for as long as the poller only has the original (misconfigured) metadata
        IngestionConsumerFactory factory = mock(IngestionConsumerFactory.class);
        when(factory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenAnswer(invocation -> {
            if (invocation.getArgument(2) != corrected) {
                throw new IllegalArgumentException("misconfigured");
            }
            return consumer;
        });

        poller = createPoller(factory);
        poller.start();
        assertBusy(() -> assertEquals(1, poller.getStats().getConsumerStats().totalConsumerErrorCount()), 30, TimeUnit.SECONDS);
        assertNull(poller.getConsumer());

        poller.requestConsumerReinitialization(corrected);

        // well under the 10s retry interval
        assertBusy(() -> assertSame(consumer, poller.getConsumer()), 2, TimeUnit.SECONDS);
    }

    /**
     * Closing a poller whose consumer keeps failing to initialize must not have to wait out the consumer creation retry
     * interval, which is longer than the time close() waits for the poller thread to reach CLOSED.
     */
    public void testCloseDoesNotWaitForConsumerCreationRetryInterval() throws Exception {
        IngestionConsumerFactory factory = mock(IngestionConsumerFactory.class);
        when(factory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenThrow(
            new IllegalArgumentException("misconfigured")
        );

        poller = createPoller(factory);
        poller.start();
        assertBusy(() -> assertEquals(1, poller.getStats().getConsumerStats().totalConsumerErrorCount()), 30, TimeUnit.SECONDS);

        long startNanos = System.nanoTime();
        poller.close();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertEquals(StreamPoller.State.CLOSED, poller.getState());
        assertTrue("close() took " + elapsedMillis + " ms", elapsedMillis < 3000);
    }

    private DefaultStreamPoller createPoller(IngestionConsumerFactory factory) {
        return new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            factory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );
    }

    public void testClusterStateChange() {
        // set write block
        ClusterState state1 = ClusterState.builder(ClusterName.DEFAULT).build();
        ClusterState state2 = ClusterState.builder(ClusterName.DEFAULT)
            .blocks(
                ClusterBlocks.builder()
                    .addGlobalBlock(
                        new ClusterBlock(1, "description", true, true, true, RestStatus.ACCEPTED, EnumSet.allOf((ClusterBlockLevel.class)))
                    )
            )
            .build();

        ClusterChangedEvent event1 = new ClusterChangedEvent("test", state2, state1);
        poller.clusterChanged(event1);
        assertTrue(poller.isWriteBlockEnabled());

        // remove write block
        ClusterState state3 = ClusterState.builder(ClusterName.DEFAULT).build();
        ClusterChangedEvent event2 = new ClusterChangedEvent("test", state3, state2);
        poller.clusterChanged(event2);
        assertFalse(poller.isWriteBlockEnabled());

        // test no block change
        ClusterChangedEvent event3 = new ClusterChangedEvent("test", state3, state3);
        poller.clusterChanged(event3);
        assertFalse(poller.isWriteBlockEnabled());
    }

    public void testErrorApplyingClusterChange() {
        ClusterChangedEvent event = mock(ClusterChangedEvent.class);
        doThrow(new RuntimeException()).when(event).blocksChanged();
        assertThrows(RuntimeException.class, () -> poller.clusterChanged(event));
    }

    public void testConsumerInitializationRetry() throws Exception {
        // Create a mock consumer that will be returned on successful initialization
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockConsumer.getShardId()).thenReturn(0);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        // Create a mock consumer factory that fails on first call but succeeds on second call
        IngestionConsumerFactory mockConsumerFactory = mock(IngestionConsumerFactory.class);
        when(mockConsumerFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenThrow(
            new RuntimeException("Simulated consumer initialization failure")
        ).thenReturn(mockConsumer);

        // Create a poller with the mock factory
        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        poller.start();
        assertBusy(() -> {
            PollingIngestStats stats = poller.getStats();
            assertEquals(1, stats.getConsumerStats().totalConsumerErrorCount());
            assertEquals(StreamPoller.State.POLLING, poller.getState());
        }, 30, TimeUnit.SECONDS);

        // Verify the consumer factory was called twice (once for failure, once for success)
        verify(mockConsumerFactory, times(2)).createShardConsumer(anyString(), anyInt(), (IndexMetadata) any());
        assertNotNull(poller.getConsumer());
    }

    public void testConsumerReinitializationAfterProcessingMessages() throws Exception {
        // Initially publish 2 messages, and later publish 3rd message after consumer reinitialization
        messages.clear();
        messages.add("{\"_id\":\"1\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));
        messages.add("{\"_id\":\"2\",\"_source\":{\"name\":\"alice\", \"age\": 21}}".getBytes(StandardCharsets.UTF_8));

        FakeIngestionSource.FakeIngestionConsumerFactory consumerFactory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages);

        CountDownLatch initialLatch = new CountDownLatch(2);
        doAnswer(invocation -> {
            initialLatch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            consumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Start and wait for 2 messages to be processed
        poller.start();
        initialLatch.await();
        verify(processor, times(2)).process(any(), any());

        // Request consumer reinitialization
        CountDownLatch reinitLatch = new CountDownLatch(2);  // Expect 2 more messages: message 2 (reprocessed) and message 3 (new)
        doAnswer(invocation -> {
            reinitLatch.countDown();
            return null;
        }).when(processor).process(any(), any());

        poller.requestConsumerReinitialization(indexMetadata);

        // Add a 3rd message
        messages.add("{\"_id\":\"3\",\"_source\":{\"name\":\"charlie\", \"age\": 30}}".getBytes(StandardCharsets.UTF_8));

        // Wait for reprocessing of message 2 and processing of message 3
        reinitLatch.await();

        // Expect total 4 messages, as 2nd message is processed twice due to consumer reinitialization
        verify(processor, times(4)).process(any(), any());
    }

    public void testConsumerReinitializationWithNoInitialMessages() throws Exception {
        // Start with no messages
        messages.clear();

        // Set up latch to wait for message processing
        CountDownLatch latch = new CountDownLatch(1);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(processor).process(any(), any());

        FakeIngestionSource.FakeIngestionConsumerFactory consumerFactory = new FakeIngestionSource.FakeIngestionConsumerFactory(messages);

        poller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            consumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Start poller
        poller.start();
        Thread.sleep(sleepTime);

        // Verify no messages processed
        verify(processor, never()).process(any(), any());

        // Request consumer reinitialization and wait for it to complete before adding messages
        IngestionShardConsumer oldConsumer = poller.getConsumer();
        poller.requestConsumerReinitialization(indexMetadata);

        assertBusy(() -> {
            IngestionShardConsumer currentConsumer = poller.getConsumer();
            assertNotNull(currentConsumer);
            assertNotSame(oldConsumer, currentConsumer);
        }, 30, TimeUnit.SECONDS);

        // Add a message after reinitialization is complete
        messages.add("{\"_id\":\"1\",\"_source\":{\"name\":\"bob\", \"age\": 24}}".getBytes(StandardCharsets.UTF_8));

        // Wait for the message to be processed
        assertTrue("Message should be processed within timeout", latch.await(30, TimeUnit.SECONDS));

        // Verify 1 message was processed
        verify(processor, times(1)).process(any(), any());
    }

    public void testGetBatchStartPointerWithNullInitialPointer() {
        // Create a mock blocking queue container that returns null pointers
        PartitionedBlockingQueueContainer mockContainer = mock(PartitionedBlockingQueueContainer.class);
        when(mockContainer.getCurrentShardPointers()).thenReturn(Arrays.asList(null, null, null));

        // Create poller with null initial batch start pointer
        poller = new DefaultStreamPoller(
            null,
            fakeConsumerFactory,
            "",
            0,
            mockContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // When all queues return null and initialBatchStartPointer is null, getBatchStartPointer should return null
        assertNull(poller.getBatchStartPointer());
    }

    // ==================== Warmup Tests ====================

    public void testWarmupDisabledBehavior() {
        // When warmup is disabled, isWarmupComplete should return true immediately
        // The default poller in setUp has warmup disabled (timeout=-1)
        assertTrue(poller.isWarmupComplete()); // Warmup disabled means it's considered complete

        // Create another poller with warmup explicitly disabled
        DefaultStreamPoller warmupDisabledPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Warmup should be considered complete when disabled
        assertTrue(warmupDisabledPoller.isWarmupComplete());
        warmupDisabledPoller.close();
    }

    public void testWarmupCompletesImmediatelyWhenLagIsZero() throws InterruptedException {
        // Create a poller with warmup enabled and lag threshold of 0
        // FakeIngestionSource returns 0 for lag by default
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(300000), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Initially warmup is not complete
        assertFalse(warmupPoller.isWarmupComplete());

        // Start the poller - it should complete warmup quickly since lag is 0
        warmupPoller.start();

        // Wait for warmup with timeout
        boolean completed = warmupPoller.awaitWarmupComplete(5000);
        assertTrue("Warmup should complete when lag is at threshold", completed);
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testWarmupTimesOutAndProceeds() throws InterruptedException, TimeoutException {
        // Create a mock consumer factory that always reports high lag
        IngestionConsumerFactory mockFactory = mock(IngestionConsumerFactory.class);
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);
        when(mockConsumer.getPointerBasedLag(any())).thenReturn(1000L); // High lag
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(500), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        warmupPoller.start();

        // Wait for timeout - should eventually complete due to timeout
        boolean completed = warmupPoller.awaitWarmupComplete(2000);
        // Even if lag never reaches threshold, warmup completes on timeout
        assertTrue("Warmup should complete after timeout", warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testWarmupStateTransitions() throws InterruptedException {
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(300000), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Initial state should be NONE
        assertEquals(StreamPoller.State.NONE, warmupPoller.getState());

        warmupPoller.start();

        // Give it time to start
        Thread.sleep(200);

        // State should eventually transition from WARMING_UP to POLLING/PROCESSING
        // (since lag should be 0 from fake source)
        warmupPoller.awaitWarmupComplete(5000);
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testWarmupCompletesViaTimeoutWhenPointerLagNegative() throws InterruptedException, TimeoutException {
        // Create a mock consumer factory that returns negative pointer-based lag (unsupported)
        IngestionConsumerFactory mockFactory = mock(IngestionConsumerFactory.class);
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);
        when(mockConsumer.getPointerBasedLag(any())).thenReturn(-1L); // Negative means unsupported
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(500), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        warmupPoller.start();

        // Should eventually complete via timeout since negative lag won't satisfy threshold
        boolean completed = warmupPoller.awaitWarmupComplete(2000);
        assertTrue("Warmup should complete after timeout when pointer lag is unsupported", warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testWarmupWithNonZeroLagThreshold() throws InterruptedException, TimeoutException {
        // Create a mock consumer factory that reports lag slightly above threshold then drops to threshold
        IngestionConsumerFactory mockFactory = mock(IngestionConsumerFactory.class);
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);
        // Return lag of 50 which is below threshold of 100
        when(mockConsumer.getPointerBasedLag(any())).thenReturn(50L);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(30000), 100),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        warmupPoller.start();

        // Should complete quickly since lag (50) is below threshold (100)
        boolean completed = warmupPoller.awaitWarmupComplete(5000);
        assertTrue("Warmup should complete when lag is below threshold", completed);
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testWarmupAwaitReturnsImmediatelyWhenAlreadyComplete() throws InterruptedException {
        // Create a poller with warmup disabled (which means warmup is considered complete)
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 0),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Should return immediately without blocking since warmup is disabled
        long startTime = System.currentTimeMillis();
        boolean completed = warmupPoller.awaitWarmupComplete(60000);
        long elapsed = System.currentTimeMillis() - startTime;

        assertTrue("Should return true when warmup is disabled", completed);
        assertTrue("Should return immediately (< 1000ms)", elapsed < 1000);

        warmupPoller.close();
    }

    public void testWarmupSkippedWhenPollerStartsInPausedState() throws InterruptedException, TimeoutException {
        // Create a poller with warmup enabled but starting in PAUSED state
        IngestionConsumerFactory mockFactory = mock(IngestionConsumerFactory.class);
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);
        when(mockConsumer.getPointerBasedLag(any())).thenReturn(1000L);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.PAUSED,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(5), 100L),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Start the poller - it will be paused, so warmup should be skipped
        warmupPoller.start();

        // Warmup should complete because poller is paused (updateWarmupStatus handles this)
        boolean completed = warmupPoller.awaitWarmupComplete(5000);
        assertTrue("Warmup should be skipped when poller is paused", completed);
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    // ==================== Dynamic Warmup Config Update Tests ====================

    public void testUpdateWarmupConfigDisableWhileInProgress() throws Exception {
        // Create a poller with warmup enabled
        IngestionSource.WarmupConfig enabledConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(5), 100L);
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            enabledConfig,
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Warmup should not be complete yet
        assertFalse(warmupPoller.isWarmupComplete());

        // Dynamically disable warmup (timeout=-1)
        IngestionSource.WarmupConfig disabledConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 100L);
        warmupPoller.updateWarmupConfig(disabledConfig);

        // isWarmupComplete() checks warmupConfig.isEnabled(), so disabling makes it return true immediately
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testUpdateWarmupConfigDisableWithRunningPoller() throws InterruptedException, TimeoutException {
        // Create a mock consumer that always reports high lag so warmup never completes on its own
        IngestionConsumerFactory mockFactory = mock(IngestionConsumerFactory.class);
        IngestionShardConsumer mockConsumer = mock(IngestionShardConsumer.class);
        when(mockFactory.createShardConsumer(anyString(), anyInt(), (IndexMetadata) any())).thenReturn(mockConsumer);
        when(mockConsumer.getPointerBasedLag(any())).thenReturn(1000L);
        when(mockConsumer.readNext(anyLong(), anyInt())).thenReturn(Collections.emptyList());

        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            mockFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(10), 100L),
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Start the poller
        warmupPoller.start();
        assertFalse(warmupPoller.isWarmupComplete());

        // Dynamically disable warmup - updateWarmupStatus will handle completion on next poll loop
        warmupPoller.updateWarmupConfig(new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 100L));

        // Wait for the poll loop to call updateWarmupStatus() which counts down the latch
        assertTrue("Warmup should complete after being dynamically disabled", warmupPoller.awaitWarmupComplete(30000));
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testUpdateWarmupConfigThresholdAndTimeoutWhileInProgress() {
        // Create a poller with warmup enabled
        IngestionSource.WarmupConfig initialConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(5), 100L);
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            initialConfig,
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Warmup should not be complete yet
        assertFalse(warmupPoller.isWarmupComplete());

        // Update both threshold and timeout while warmup is in progress
        IngestionSource.WarmupConfig updatedConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(10), 50L);
        warmupPoller.updateWarmupConfig(updatedConfig);

        // Warmup should still not be complete (we just changed config values, not disabled it)
        assertFalse(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    public void testUpdateWarmupConfigDoesNotReEnableAfterCompletion() {
        // Create a poller with warmup disabled (warmup immediately complete)
        IngestionSource.WarmupConfig disabledConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMillis(-1), 100L);
        DefaultStreamPoller warmupPoller = new DefaultStreamPoller(
            new FakeIngestionSource.FakeIngestionShardPointer(0),
            fakeConsumerFactory,
            "",
            0,
            partitionedBlockingQueueContainer,
            StreamPoller.ResetState.NONE,
            "",
            errorStrategy,
            StreamPoller.State.NONE,
            1000,
            1000,
            10000,
            indexSettings,
            new DefaultIngestionMessageMapper(),
            disabledConfig,
            indexMetadata,
            new XContentIngestionPayloadDecoder()
        );

        // Warmup should be complete since it was disabled
        assertTrue(warmupPoller.isWarmupComplete());

        // Dynamically enable warmup - should NOT re-trigger since shard is already serving
        IngestionSource.WarmupConfig enabledConfig = new IngestionSource.WarmupConfig(TimeValue.timeValueMinutes(5), 50L);
        warmupPoller.updateWarmupConfig(enabledConfig);

        // Warmup should still be complete (not re-triggered)
        assertTrue(warmupPoller.isWarmupComplete());

        warmupPoller.close();
    }

    private
        ShardUpdateMessage<FakeIngestionSource.FakeIngestionShardPointer, FakeIngestionSource.FakeIngestionMessage>
        createShardUpdateMessage(long pointer, String id) {
        byte[] payload = ("{\"_id\":\"" + id + "\",\"_source\":{\"name\":\"bob\", \"age\": 24}}").getBytes(StandardCharsets.UTF_8);
        Map<String, Object> payloadMap = IngestionUtils.getParsedPayloadMap(payload);
        return new ShardUpdateMessage<>(
            new FakeIngestionSource.FakeIngestionShardPointer(pointer),
            new FakeIngestionSource.FakeIngestionMessage(payload),
            payloadMap,
            -1
        );
    }
}
