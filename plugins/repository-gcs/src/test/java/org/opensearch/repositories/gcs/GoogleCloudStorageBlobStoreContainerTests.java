/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.repositories.gcs;

import com.google.cloud.BatchResult;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.lucene.store.InputStreamIndexInput;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GoogleCloudStorageBlobStoreContainerTests extends OpenSearchTestCase {

    @SuppressWarnings("unchecked")
    public void testDeleteBlobsIgnoringIfNotExistsThrowsIOException() throws Exception {
        final List<String> blobs = Arrays.asList("blobA", "blobB");

        final StorageBatch batch = mock(StorageBatch.class);
        if (randomBoolean()) {
            StorageBatchResult<Boolean> result = mock(StorageBatchResult.class);
            when(batch.delete(any(BlobId.class))).thenReturn(result);
            doThrow(new StorageException(new IOException("Batch submit throws a storage exception"))).when(batch).submit();
        } else {
            StorageBatchResult<Boolean> resultA = mock(StorageBatchResult.class);
            doReturn(resultA).when(batch).delete(eq(BlobId.of("bucket", "blobA")));
            doAnswer(invocation -> {
                StorageException storageException = new StorageException(new IOException("Batched delete throws a storage exception"));
                ((BatchResult.Callback) invocation.getArguments()[0]).error(storageException);
                return null;
            }).when(resultA).notify(any(StorageBatchResult.Callback.class));

            StorageBatchResult<Boolean> resultB = mock(StorageBatchResult.class);
            doReturn(resultB).when(batch).delete(eq(BlobId.of("bucket", "blobB")));
            doAnswer(invocation -> {
                if (randomBoolean()) {
                    StorageException storageException = new StorageException(new IOException("Batched delete throws a storage exception"));
                    ((BatchResult.Callback) invocation.getArguments()[0]).error(storageException);
                } else {
                    ((BatchResult.Callback) invocation.getArguments()[0]).success(randomBoolean());
                }
                return null;
            }).when(resultB).notify(any(StorageBatchResult.Callback.class));

            doNothing().when(batch).submit();
        }

        final Storage storage = mock(Storage.class);
        when(storage.get("bucket")).thenReturn(mock(Bucket.class));
        when(storage.batch()).thenReturn(batch);

        final GoogleCloudStorageService storageService = mock(GoogleCloudStorageService.class);
        when(storageService.client(any(String.class), any(String.class), any(GoogleCloudStorageOperationsStats.class))).thenReturn(storage);

        try (BlobStore store = new GoogleCloudStorageBlobStore("bucket", "test", "repo", storageService, randomIntBetween(1, 8) * 1024)) {
            final BlobContainer container = store.blobContainer(new BlobPath());

            IOException e = expectThrows(IOException.class, () -> container.deleteBlobsIgnoringIfNotExists(blobs));
            assertThat(e.getCause(), instanceOf(StorageException.class));
        }
    }

    public void testRewindToMarkInputStreamResetsToOwnMark() throws IOException {
        final byte[] data = randomByteArrayOfLength(randomIntBetween(10, 1 << 16));
        final InputStream stream = new GoogleCloudStorageBlobStore.RewindToMarkInputStream(markedStream(data));

        int chunkStart = 0;
        while (chunkStart < data.length) {
            final int chunkEnd = randomIntBetween(chunkStart + 1, data.length);
            stream.mark(1);
            assertArrayEquals(Arrays.copyOfRange(data, chunkStart, chunkEnd), stream.readNBytes(chunkEnd - chunkStart));

            final int resumeAt = randomIntBetween(chunkStart, chunkEnd);
            stream.reset();
            assertEquals(resumeAt - chunkStart, stream.skip(resumeAt - chunkStart));
            assertArrayEquals(Arrays.copyOfRange(data, resumeAt, chunkEnd), stream.readNBytes(chunkEnd - resumeAt));
            chunkStart = chunkEnd;
        }
        assertEquals(-1, stream.read());
    }

    /**
     * The blobs own mark still points at its start after the uploader moved its mark.
     */
    public void testRewindToMarkInputStreamRestartsFromWrappedMark() throws IOException {
        final byte[] data = randomByteArrayOfLength(randomIntBetween(10, 1000));
        final InputStream blob = markedStream(data);

        final InputStream firstAttempt = new GoogleCloudStorageBlobStore.RewindToMarkInputStream(blob);
        firstAttempt.readNBytes(randomIntBetween(1, data.length / 2));
        firstAttempt.mark(1);
        firstAttempt.readNBytes(randomIntBetween(1, data.length / 2));
        firstAttempt.close();

        blob.reset();
        assertArrayEquals(data, new GoogleCloudStorageBlobStore.RewindToMarkInputStream(blob).readAllBytes());
    }

    private static InputStream markedStream(byte[] data) {
        final InputStream stream = new InputStreamIndexInput(new ByteArrayIndexInput("test", data), data.length);
        stream.mark(Integer.MAX_VALUE);
        return stream;
    }
}
