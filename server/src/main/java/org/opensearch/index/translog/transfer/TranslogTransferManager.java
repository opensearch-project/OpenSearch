/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.translog.transfer;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.OutputStreamIndexOutput;
import org.opensearch.action.LatchedActionListener;
import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.common.Nullable;
import org.opensearch.common.SetOnce;
import org.opensearch.common.blobstore.BlobMetadata;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.InputStreamWithMetadata;
import org.opensearch.common.blobstore.stream.write.WritePriority;
import org.opensearch.common.io.VersionedCodecStreamWrapper;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.util.concurrent.CountDown;
import org.opensearch.common.util.concurrent.RunOnce;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.remote.RemoteStoreUtils;
import org.opensearch.index.remote.RemoteTranslogTransferTracker;
import org.opensearch.index.translog.Translog;
import org.opensearch.index.translog.TranslogCorruptedException;
import org.opensearch.index.translog.TranslogFooter;
import org.opensearch.index.translog.TranslogReader;
import org.opensearch.index.translog.transfer.FileSnapshot.TransferFileSnapshot;
import org.opensearch.index.translog.transfer.FileSnapshot.TranslogFileSnapshot;
import org.opensearch.index.translog.transfer.listener.TranslogTransferListener;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.opensearch.index.translog.transfer.TranslogTransferMetadata.METADATA_SEPARATOR;

/**
 * The class responsible for orchestrating the transfer of a {@link TransferSnapshot} via a {@link TransferService}
 *
 * @opensearch.internal
 */
public class TranslogTransferManager {

    private final ShardId shardId;
    private final TransferService transferService;
    private final BlobPath remoteDataTransferPath;
    private final BlobPath remoteMetadataTransferPath;
    private final FileTransferTracker fileTransferTracker;
    private final RemoteTranslogTransferTracker remoteTranslogTransferTracker;
    private final RemoteStoreSettings remoteStoreSettings;
    @Nullable
    private final RemoteStoreFence fence;
    private static final int METADATA_FILES_TO_FETCH = 10;
    // Flag to include checkpoint file data as translog file metadata during upload/download
    private final boolean isTranslogMetadataEnabled;
    final static String CHECKPOINT_FILE_DATA_KEY = "ckp-data";

    private final Logger logger;

    private static final VersionedCodecStreamWrapper<TranslogTransferMetadata> metadataStreamWrapper = new VersionedCodecStreamWrapper<>(
        new TranslogTransferMetadataHandlerFactory(),
        TranslogTransferMetadata.CURRENT_VERSION,
        TranslogTransferMetadata.CURRENT_VERSION,
        TranslogTransferMetadata.METADATA_CODEC
    );

    public TranslogTransferManager(
        ShardId shardId,
        TransferService transferService,
        BlobPath remoteDataTransferPath,
        BlobPath remoteMetadataTransferPath,
        FileTransferTracker fileTransferTracker,
        RemoteTranslogTransferTracker remoteTranslogTransferTracker,
        RemoteStoreSettings remoteStoreSettings,
        boolean isTranslogMetadataEnabled
    ) {
        this(
            shardId,
            transferService,
            remoteDataTransferPath,
            remoteMetadataTransferPath,
            fileTransferTracker,
            remoteTranslogTransferTracker,
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            null
        );
    }

    public TranslogTransferManager(
        ShardId shardId,
        TransferService transferService,
        BlobPath remoteDataTransferPath,
        BlobPath remoteMetadataTransferPath,
        FileTransferTracker fileTransferTracker,
        RemoteTranslogTransferTracker remoteTranslogTransferTracker,
        RemoteStoreSettings remoteStoreSettings,
        boolean isTranslogMetadataEnabled,
        @Nullable RemoteStoreFence fence
    ) {
        this.shardId = shardId;
        this.transferService = transferService;
        this.remoteDataTransferPath = remoteDataTransferPath;
        this.remoteMetadataTransferPath = remoteMetadataTransferPath;
        this.fileTransferTracker = fileTransferTracker;
        this.logger = Loggers.getLogger(getClass(), shardId);
        this.remoteTranslogTransferTracker = remoteTranslogTransferTracker;
        this.remoteStoreSettings = remoteStoreSettings;
        this.isTranslogMetadataEnabled = isTranslogMetadataEnabled;
        this.fence = fence;
    }

    /**
     * Hands ownership of this term's acknowledgement path to {@code targetAllocationId}, as the final act of a primary
     * relocation handoff. Performed by the current owner while its uploads are drained, so it is uncontested; the token
     * it produces is retained, which is what lets {@link #revertFenceOwnership} distinguish a target that took over
     * from one that never wrote. No-op when fencing is disabled.
     */
    public void transferFenceOwnership(long primaryTerm, String targetAllocationId) throws IOException {
        if (fence != null) {
            fence.transferOwnershipTo(primaryTerm, targetAllocationId);
        }
    }

    /**
     * Reclaims ownership after an aborted handoff. Returns {@code true} if ownership was reclaimed - meaning the target
     * never wrote, so it never took over and this copy may resume - and {@code false} if the target had already
     * written, in which case the handoff effectively completed and this copy must stand down.
     */
    public boolean revertFenceOwnership(long primaryTerm) throws IOException {
        return fence == null || fence.revertOwnership(primaryTerm);
    }

    /**
     * Whether a strictly higher primary term has taken the fence, i.e. this copy has been superseded. Always
     * {@code false} when fencing is disabled, so callers gate on it without having to know whether the feature is on.
     */
    public boolean isFenceSuperseded(long primaryTerm) throws IOException {
        return fence != null && fence.isSuperseded(primaryTerm);
    }

    public RemoteTranslogTransferTracker getRemoteTranslogTransferTracker() {
        return remoteTranslogTransferTracker;
    }

    public ShardId getShardId() {
        return this.shardId;
    }

    /**
     * Reads the latest N translog metadata files from remote store using filename parsing.
     *
     * @param count Number of metadata files to read
     * @return Map of filename to parsed TranslogTransferMetadata
     * @throws IOException if the fetch or parsing fails
     */
    public Map<String, TranslogTransferMetadata> readLatestNMetadataFiles(int count) throws IOException {
        List<BlobMetadata> metadataFiles = transferService.listAllInSortedOrder(
            remoteMetadataTransferPath,
            TranslogTransferMetadata.METADATA_PREFIX,
            count
        );

        Map<String, TranslogTransferMetadata> result = new LinkedHashMap<>();
        for (BlobMetadata metadata : metadataFiles) {
            String fileName = metadata.name();
            try {
                TranslogTransferMetadata meta = readMetadata(fileName);
                result.put(fileName, meta);
            } catch (Exception e) {
                logger.error("Failed to read translog metadata file ", e);
            }
        }

        return result;
    }

    public boolean transferSnapshot(
        TransferSnapshot transferSnapshot,
        TranslogTransferListener translogTransferListener,
        CryptoMetadata cryptoMetadata
    ) throws IOException {
        List<Exception> exceptionList = new ArrayList<>(transferSnapshot.getTranslogTransferMetadata().getCount());
        Set<TransferFileSnapshot> toUpload = new HashSet<>(transferSnapshot.getTranslogTransferMetadata().getCount());
        long metadataBytesToUpload;
        long metadataUploadStartTime;
        long uploadStartTime;
        long prevUploadBytesSucceeded = remoteTranslogTransferTracker.getUploadBytesSucceeded();
        long prevUploadTimeInMillis = remoteTranslogTransferTracker.getTotalUploadTimeInMillis();

        try {
            if (isTranslogMetadataEnabled) {
                toUpload.addAll(fileTransferTracker.exclusionFilter(transferSnapshot.getTranslogFileSnapshotWithMetadata()));
            } else {
                toUpload.addAll(fileTransferTracker.exclusionFilter(transferSnapshot.getTranslogFileSnapshots()));
                toUpload.addAll(fileTransferTracker.exclusionFilter((transferSnapshot.getCheckpointFileSnapshots())));
            }
            if (toUpload.isEmpty()) {
                logger.trace("Nothing to upload for transfer");
                return true;
            }

            fileTransferTracker.recordBytesForFiles(toUpload);
            captureStatsBeforeUpload();
            final CountDownLatch latch = new CountDownLatch(toUpload.size());
            LatchedActionListener<TransferFileSnapshot> latchedActionListener = new LatchedActionListener<>(
                ActionListener.wrap(fileTransferTracker::onSuccess, ex -> {
                    assert ex instanceof FileTransferException;
                    logger.error(
                        () -> new ParameterizedMessage(
                            "Exception during transfer for file {}",
                            ((FileTransferException) ex).getFileSnapshot().getName()
                        ),
                        ex
                    );
                    FileTransferException e = (FileTransferException) ex;
                    TransferFileSnapshot file = e.getFileSnapshot();
                    fileTransferTracker.onFailure(file, ex);
                    exceptionList.add(ex);
                }),
                latch
            );
            Map<Long, BlobPath> blobPathMap = new HashMap<>();
            toUpload.forEach(
                fileSnapshot -> blobPathMap.put(
                    fileSnapshot.getPrimaryTerm(),
                    remoteDataTransferPath.add(String.valueOf(fileSnapshot.getPrimaryTerm()))
                )
            );

            uploadStartTime = System.nanoTime();
            // TODO: Ideally each file's upload start time should be when it is actually picked for upload
            // https://github.com/opensearch-project/OpenSearch/issues/9729
            fileTransferTracker.recordFileTransferStartTime(uploadStartTime);
            transferService.uploadBlobs(toUpload, blobPathMap, latchedActionListener, WritePriority.HIGH, cryptoMetadata);

            try {
                if (latch.await(remoteStoreSettings.getClusterRemoteTranslogTransferTimeout().millis(), TimeUnit.MILLISECONDS) == false) {
                    Exception ex = new TranslogUploadFailedException(
                        "Timed out waiting for transfer of snapshot " + transferSnapshot + " to complete"
                    );
                    exceptionList.forEach(ex::addSuppressed);
                    throw ex;
                }
            } catch (InterruptedException ex) {
                Exception exception = new TranslogUploadFailedException("Failed to upload " + transferSnapshot, ex);
                exceptionList.forEach(exception::addSuppressed);
                Thread.currentThread().interrupt();
                throw exception;
            }
            if (exceptionList.isEmpty()) {
                // Invariant (see RemoteStoreFence): the chain gates the ack, and the CAS is issued only AFTER the
                // metadata upload below has completed. The ordering is load-bearing, not a simplification - it is
                // what makes "seal before restore" airtight. A successful CAS proves this writer's fence object
                // still existed, so a takeover's sweep - and the restore-point read behind it - can only happen
                // after the CAS, by which point the metadata is already visible (read-after-write). Issued
                // concurrently instead, the CAS can win before the sweep while the metadata PUT is still in
                // flight; the takeover then reads a restore point without this generation, the PUT lands, both
                // halves report success, and an acknowledged operation ends up in a metadata file no recovery
                // will ever resolve - it sorts below every file the new owner publishes. Acked-write loss:
                // RemoteStoreFence.tla in formal-models/ refutes the interleaving (SEQUENCED = FALSE), and the cost of
                // sequencing is one small conditional PUT per sync on the ack path.
                //
                // A fenced writer may still publish one orphan metadata file (CAS refused after the PUT landed).
                // Readers are safe against it:
                // (1) the metadata file is only uploaded after every data file it references succeeded (the
                // exceptionList check above), so an orphan is an internally consistent restore point;
                // (2) the only extra state it can surface is the never-acknowledged operation of the fenced write,
                // and surfacing an unacknowledged operation is always permitted;
                // (3) the new owner's first upload publishes metadata at its own (same-or-higher) term/generation,
                // after which the orphan is never the latest and highest-term lineage readers skip it.
                // The fenced writer deliberately does NOT delete the orphan: a writer that has just learned it lost
                // ownership must stop mutating the shard's remote state, not act on a stale view of it. Reconciling
                // orphans (verifyNoMultipleWriters collisions, pinned-timestamp bookkeeping, storage) is the
                // seal-marker follow-up.
                TransferFileSnapshot tlogMetadata = prepareMetadata(transferSnapshot);
                metadataBytesToUpload = tlogMetadata.getContentLength();
                remoteTranslogTransferTracker.addUploadBytesStarted(metadataBytesToUpload);
                metadataUploadStartTime = System.nanoTime();
                try {
                    transferService.uploadBlob(tlogMetadata, remoteMetadataTransferPath, WritePriority.HIGH, cryptoMetadata);
                } catch (Exception exception) {
                    remoteTranslogTransferTracker.addUploadTimeInMillis((System.nanoTime() - metadataUploadStartTime) / 1_000_000L);
                    remoteTranslogTransferTracker.addUploadBytesFailed(metadataBytesToUpload);
                    // outer catch handles capturing stats on upload failure
                    throw new TranslogUploadFailedException("Failed to upload " + tlogMetadata.getName(), exception);
                }

                remoteTranslogTransferTracker.addUploadTimeInMillis((System.nanoTime() - metadataUploadStartTime) / 1_000_000L);
                remoteTranslogTransferTracker.addUploadBytesSucceeded(metadataBytesToUpload);
                if (fence != null) {
                    fence.validateAndAdvance(transferSnapshot.getTranslogTransferMetadata().getPrimaryTerm());
                }
                captureStatsOnUploadSuccess(prevUploadBytesSucceeded, prevUploadTimeInMillis);
                translogTransferListener.onUploadComplete(transferSnapshot);
                return true;
            } else {
                Exception ex = new TranslogUploadFailedException("Failed to upload " + exceptionList.size() + " files during transfer");
                exceptionList.forEach(ex::addSuppressed);
                throw ex;
            }
        } catch (Exception ex) {
            logger.error(() -> new ParameterizedMessage("Transfer failed for snapshot {}", transferSnapshot), ex);
            captureStatsOnUploadFailure();
            // Preserve the fenced exception type: callers treat fencing as fatal for the shard, not a retryable
            // upload failure.
            Exception exWithoutSuppressed = ex instanceof TranslogFencedException
                ? new TranslogFencedException(ex.getMessage())
                : new TranslogUploadFailedException(ex.getMessage());
            translogTransferListener.onUploadFailed(transferSnapshot, exWithoutSuppressed);
            return false;
        }
    }

    /**
     * Adds relevant stats to the tracker when an upload is started
     */
    private void captureStatsBeforeUpload() {
        remoteTranslogTransferTracker.incrementTotalUploadsStarted();
        // TODO: Ideally each file's byte uploads started should be when it is actually picked for upload
        // https://github.com/opensearch-project/OpenSearch/issues/9729
        remoteTranslogTransferTracker.addUploadBytesStarted(fileTransferTracker.getTotalBytesToUpload());
    }

    /**
     * Adds relevant stats to the tracker when an upload is successfully completed
     */
    private void captureStatsOnUploadSuccess(long prevUploadBytesSucceeded, long prevUploadTimeInMillis) {
        remoteTranslogTransferTracker.setLastSuccessfulUploadTimestamp(System.currentTimeMillis());
        remoteTranslogTransferTracker.incrementTotalUploadsSucceeded();
        long totalUploadedBytes = remoteTranslogTransferTracker.getUploadBytesSucceeded() - prevUploadBytesSucceeded;
        remoteTranslogTransferTracker.updateUploadBytesMovingAverage(totalUploadedBytes);
        long uploadDurationInMillis = remoteTranslogTransferTracker.getTotalUploadTimeInMillis() - prevUploadTimeInMillis;
        remoteTranslogTransferTracker.updateUploadTimeMovingAverage(uploadDurationInMillis);
        if (uploadDurationInMillis > 0) {
            remoteTranslogTransferTracker.updateUploadBytesPerSecMovingAverage((totalUploadedBytes * 1_000L) / uploadDurationInMillis);
        }
    }

    /**
     * Adds relevant stats to the tracker when an upload has failed
     */
    private void captureStatsOnUploadFailure() {
        remoteTranslogTransferTracker.incrementTotalUploadsFailed();
    }

    /**
     * Makes generation {@code generation} available at {@code location}, downloading it only when the local copy
     * cannot be proven identical to the remote one (see {@link #isLocalGenerationCurrent}). A reused local copy is
     * registered with the file transfer tracker exactly as a downloaded one would be, so it is neither re-uploaded
     * on the next sync nor fetched again. This is the only path that marks a file as present without downloading
     * it: the verification and the tracker update are deliberately kept in one place so that the tracker can never
     * be told about a generation whose content has not been checked.
     *
     * @param expectedChecksum the content checksum the remote metadata advertises for the generation, or
     *                         {@code null} if it advertises none (in which case the generation is always downloaded)
     * @return {@code true} if the generation was downloaded, {@code false} if the local copy was reused
     */
    public boolean downloadTranslogIfChanged(String primaryTerm, String generation, Path location, @Nullable String expectedChecksum)
        throws IOException {
        long gen = Long.parseLong(generation);
        if (isLocalGenerationCurrent(location, gen, expectedChecksum)) {
            // Mirror what downloadToFS / recoverCkpFileUsingMetadata register for a real download: the checkpoint
            // file is only tracked as a remote object when it is uploaded as one.
            fileTransferTracker.add(Translog.getFilename(gen), true);
            if (isTranslogMetadataEnabled == false) {
                fileTransferTracker.add(Translog.getCommitCheckpointFileName(gen), true);
            }
            return false;
        }
        downloadTranslog(primaryTerm, generation, location);
        return true;
    }

    /**
     * Decides whether generation {@code generation} can be served from the local translog directory instead of
     * being downloaded again. The local copy is reused only when all of the following hold:
     * <ul>
     *   <li>the remote metadata advertises a content checksum for the generation (older uploads do not)</li>
     *   <li>both the {@code .tlog} and the {@code .ckp} file are present locally</li>
     *   <li>the local checkpoint passes its own CRC and belongs to this generation</li>
     *   <li>the local translog carries a {@link TranslogFooter} whose checksum equals the advertised one</li>
     * </ul>
     * Any failure to establish this - including a truncated file, a missing footer or an I/O error - falls back to
     * downloading, which is exactly what happens today.
     */
    // Visible for testing
    boolean isLocalGenerationCurrent(Path location, long generation, @Nullable String expectedChecksum) {
        if (expectedChecksum == null) {
            return false;
        }
        try {
            Long localChecksum = TranslogFooter.readGenerationChecksum(location, generation);
            boolean current = localChecksum != null && localChecksum.longValue() == Long.parseLong(expectedChecksum);
            if (current) {
                logger.debug("local translog generation {} matches remote checksum {}; skipping download", generation, expectedChecksum);
            } else {
                logger.debug(
                    "local translog generation {} has checksum {} but remote advertises {}; downloading",
                    generation,
                    localChecksum,
                    expectedChecksum
                );
            }
            return current;
        } catch (IOException | TranslogCorruptedException | NumberFormatException e) {
            // TranslogCorruptedException is unchecked and is what Checkpoint.read throws for a checkpoint that fails
            // its own CRC; a corrupt local checkpoint must fall back to a download like any other doubt. The
            // download path deletes the local files before writing, so nothing stale survives it.
            logger.debug(() -> new ParameterizedMessage("unable to reconcile local translog generation {}; downloading", generation), e);
            return false;
        }
    }

    public boolean downloadTranslog(String primaryTerm, String generation, Path location) throws IOException {
        logger.trace(
            "Downloading translog files with: Primary Term = {}, Generation = {}, Location = {}",
            primaryTerm,
            generation,
            location
        );
        String ckpFileName = Translog.getCommitCheckpointFileName(Long.parseLong(generation));
        String translogFilename = Translog.getFilename(Long.parseLong(generation));
        // Remove any local copy of this generation before the first byte is fetched. Each download below deletes the
        // file it is about to write, but the two files are written one after the other, so a crash in between could
        // otherwise leave a fresh translog beside a stale checkpoint of the same generation. That pair is what
        // isLocalGenerationCurrent reconciles on the next attempt, and a stale checkpoint whose offset happens to
        // equal the new one would locate the new footer and pass. Deleting the checkpoint first turns every partial
        // outcome into "checkpoint missing", which is never trusted.
        deleteFileIfExists(location.resolve(ckpFileName));
        deleteFileIfExists(location.resolve(translogFilename));
        if (isTranslogMetadataEnabled == false) {
            // Download Checkpoint file, translog file from remote to local FS
            downloadToFS(ckpFileName, location, primaryTerm, false);
            downloadToFS(translogFilename, location, primaryTerm, false);
        } else {
            // Download translog.tlog file with object metadata from remote to local FS
            Map<String, String> metadata = downloadToFS(translogFilename, location, primaryTerm, true);
            try {
                assert metadata != null && !metadata.isEmpty() && metadata.containsKey(CHECKPOINT_FILE_DATA_KEY);
                recoverCkpFileUsingMetadata(metadata, location, generation, translogFilename);
            } catch (Exception e) {
                throw new IOException("Failed to recover checkpoint file from remote", e);
            }
        }
        return true;
    }

    /**
     * Process the provided metadata and tries to recover translog.ckp file to the FS.
     */
    private void recoverCkpFileUsingMetadata(Map<String, String> metadata, Path location, String generation, String fileName)
        throws IOException {

        String ckpFileName = Translog.getCommitCheckpointFileName(Long.parseLong(generation));
        Path filePath = location.resolve(ckpFileName);
        // Here, we always override the existing file if present.
        deleteFileIfExists(filePath);

        String ckpDataBase64 = metadata.get(CHECKPOINT_FILE_DATA_KEY);
        if (ckpDataBase64 == null) {
            logger.error("Error processing metadata for translog file: {}", fileName);
            throw new IllegalStateException(
                "Checkpoint file data key " + CHECKPOINT_FILE_DATA_KEY + " is expected but not found in metadata for file: " + fileName
            );
        }
        byte[] ckpFileBytes = Base64.getDecoder().decode(ckpDataBase64);
        Files.write(filePath, ckpFileBytes);
    }

    private Map<String, String> downloadToFS(String fileName, Path location, String primaryTerm, boolean withMetadata) throws IOException {
        Path filePath = location.resolve(fileName);
        // downloadToFS method will be called only when we want to download the file.
        // Therefore, we delete the file if it exists.
        deleteFileIfExists(filePath);

        Map<String, String> metadata = null;
        boolean downloadStatus = false;
        long bytesToRead = 0, downloadStartTime = System.nanoTime();
        try {
            if (withMetadata) {
                try (
                    InputStreamWithMetadata inputStreamWithMetadata = transferService.downloadBlobWithMetadata(
                        remoteDataTransferPath.add(primaryTerm),
                        fileName
                    )
                ) {
                    InputStream inputStream = inputStreamWithMetadata.getInputStream();
                    metadata = inputStreamWithMetadata.getMetadata();

                    bytesToRead = inputStream.available();
                    Files.copy(inputStream, filePath);
                    downloadStatus = true;
                }
            } else {
                try (InputStream inputStream = transferService.downloadBlob(remoteDataTransferPath.add(primaryTerm), fileName)) {
                    bytesToRead = inputStream.available();
                    Files.copy(inputStream, filePath);
                    downloadStatus = true;
                }
            }
        } finally {
            remoteTranslogTransferTracker.addDownloadTimeInMillis((System.nanoTime() - downloadStartTime) / 1_000_000L);
            if (downloadStatus) {
                remoteTranslogTransferTracker.addDownloadBytesSucceeded(bytesToRead);
            }
        }

        // Mark in FileTransferTracker so that the same files are not uploaded at the time of translog sync
        fileTransferTracker.add(fileName, true);
        return metadata;
    }

    private void deleteFileIfExists(Path filePath) throws IOException {
        if (Files.exists(filePath)) {
            Files.delete(filePath);
        }
    }

    public TranslogTransferMetadata readMetadata(long pinnedTimestamp) throws IOException {
        if (pinnedTimestamp <= 0) {
            return readMetadata();
        }
        return readMetadata((blobMetadataList) -> {
            List<String> metadataFiles = blobMetadataList.stream().map(BlobMetadata::name).collect(Collectors.toList());
            Set<String> metadataFilesMatchingTimestamp = RemoteStoreUtils.getPinnedTimestampLockedFiles(
                metadataFiles,
                Set.of(pinnedTimestamp),
                file -> RemoteStoreUtils.invertLong(file.split(METADATA_SEPARATOR)[3]),
                TranslogTransferMetadata::getNodeIdByPrimaryTermAndGen,
                true
            );
            if (metadataFilesMatchingTimestamp.isEmpty()) {
                return null;
            }
            assert metadataFilesMatchingTimestamp.size() == 1 : "There should be only 1 metadata file matching given timestamp";
            return metadataFilesMatchingTimestamp.stream().findFirst().get();
        }, Integer.MAX_VALUE);
    }

    public TranslogTransferMetadata readMetadata() throws IOException {
        return readMetadata((blobMetadataList) -> {
            RemoteStoreUtils.verifyNoMultipleWriters(
                blobMetadataList.stream().map(BlobMetadata::name).collect(Collectors.toList()),
                TranslogTransferMetadata::getNodeIdByPrimaryTermAndGen
            );
            return blobMetadataList.get(0).name();
        }, METADATA_FILES_TO_FETCH);
    }

    private TranslogTransferMetadata readMetadata(Function<List<BlobMetadata>, String> getMetadataFileToRead, int numberOfFilesToFetch)
        throws IOException {
        SetOnce<TranslogTransferMetadata> metadataSetOnce = new SetOnce<>();
        SetOnce<IOException> exceptionSetOnce = new SetOnce<>();
        final CountDownLatch latch = new CountDownLatch(1);
        LatchedActionListener<List<BlobMetadata>> latchedActionListener = new LatchedActionListener<>(
            ActionListener.wrap(blobMetadataList -> {
                if (blobMetadataList.isEmpty()) return;
                String filename = getMetadataFileToRead.apply(blobMetadataList);
                if (filename == null) {
                    return;
                }
                try {
                    metadataSetOnce.set(readMetadata(filename));
                } catch (IOException e) {
                    logger.error(() -> new ParameterizedMessage("Exception while reading metadata file: {}", filename), e);
                    exceptionSetOnce.set(e);
                }
            }, e -> {
                if (e instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                logger.error(() -> new ParameterizedMessage("Exception while listing metadata files"), e);
                exceptionSetOnce.set((IOException) e);
            }),
            latch
        );

        try {
            transferService.listAllInSortedOrder(
                remoteMetadataTransferPath,
                TranslogTransferMetadata.METADATA_PREFIX,
                numberOfFilesToFetch,
                latchedActionListener
            );
            if (latch.await(remoteStoreSettings.getClusterRemoteTranslogTransferTimeout().millis(), TimeUnit.MILLISECONDS) == false) {
                throw new RuntimeException("Timed out reading metadata file");
            }
        } catch (InterruptedException e) {
            throw new IOException("Exception while reading/downloading metadata file", e);
        }

        if (exceptionSetOnce.get() != null) {
            throw exceptionSetOnce.get();
        }

        return metadataSetOnce.get();
    }

    public TranslogTransferMetadata readMetadata(String metadataFilename) throws IOException {
        boolean downloadStatus = false;
        TranslogTransferMetadata translogTransferMetadata = null;
        long downloadStartTime = System.nanoTime(), bytesToRead = 0;
        try (InputStream inputStream = transferService.downloadBlob(remoteMetadataTransferPath, metadataFilename)) {
            // Capture number of bytes for stats before reading
            bytesToRead = inputStream.available();
            IndexInput indexInput = new ByteArrayIndexInput("metadata file", inputStream.readAllBytes());
            translogTransferMetadata = metadataStreamWrapper.readStream(indexInput);
            downloadStatus = true;
        } finally {
            remoteTranslogTransferTracker.addDownloadTimeInMillis((System.nanoTime() - downloadStartTime) / 1_000_000L);
            logger.debug("translogMetadataDownloadStatus={}", downloadStatus);
            if (downloadStatus) {
                remoteTranslogTransferTracker.addDownloadBytesSucceeded(bytesToRead);
            }
        }
        return translogTransferMetadata;
    }

    private TransferFileSnapshot prepareMetadata(TransferSnapshot transferSnapshot) throws IOException {
        Map<String, String> generationPrimaryTermMap = transferSnapshot.getTranslogFileSnapshots()
            .stream()
            .collect(
                Collectors.toMap(
                    snapshot -> String.valueOf(snapshot.getGeneration()),
                    snapshot -> String.valueOf(snapshot.getPrimaryTerm())
                )
            );

        // Advertise the content checksum of every generation that carries a footer, so a downloader holding the
        // same bytes locally can skip fetching them. Footer-less generations are simply absent from the map.
        Map<String, String> generationChecksumMap = transferSnapshot.getTranslogFileSnapshots()
            .stream()
            .filter(snapshot -> snapshot instanceof TranslogFileSnapshot)
            .map(snapshot -> (TranslogFileSnapshot) snapshot)
            .filter(snapshot -> snapshot.getTranslogContentChecksum() != null)
            .collect(
                Collectors.toMap(
                    snapshot -> String.valueOf(snapshot.getGeneration()),
                    snapshot -> String.valueOf(snapshot.getTranslogContentChecksum())
                )
            );

        TranslogTransferMetadata translogTransferMetadata = transferSnapshot.getTranslogTransferMetadata();
        translogTransferMetadata.setGenerationToPrimaryTermMapper(new HashMap<>(generationPrimaryTermMap));
        translogTransferMetadata.setGenerationToChecksumMapper(new HashMap<>(generationChecksumMap));

        return new TransferFileSnapshot(
            translogTransferMetadata.getFileName(),
            getMetadataBytes(translogTransferMetadata),
            translogTransferMetadata.getPrimaryTerm()
        );
    }

    /**
     * Get the metadata bytes for a {@link TranslogTransferMetadata} object
     *
     * @param metadata The object to be parsed
     * @return Byte representation for the given metadata
     */
    public byte[] getMetadataBytes(TranslogTransferMetadata metadata) throws IOException {
        byte[] metadataBytes;

        try (BytesStreamOutput output = new BytesStreamOutput()) {
            try (
                OutputStreamIndexOutput indexOutput = new OutputStreamIndexOutput(
                    "translog transfer metadata " + metadata.getPrimaryTerm(),
                    metadata.getFileName(),
                    output,
                    TranslogTransferMetadata.BUFFER_SIZE
                )
            ) {
                metadataStreamWrapper.writeStream(indexOutput, metadata);
            }
            metadataBytes = BytesReference.toBytes(output.bytes());
        }

        return metadataBytes;
    }

    /**
     * This method handles deletion of multiple generations for a single primary term. The deletion happens for translog
     * and metadata files.
     *
     * @param primaryTerm primary term where the generations will be deleted.
     * @param generations set of generation to delete.
     * @param onCompletion runnable to run on completion of deletion regardless of success/failure.
     */
    public void deleteGenerationAsync(long primaryTerm, Set<Long> generations, Runnable onCompletion) {
        try {
            List<String> translogFiles = new ArrayList<>();
            generations.forEach(generation -> {
                // Add .ckp and .tlog file to translog file list which is located in basePath/<primaryTerm>
                String ckpFileName = Translog.getCommitCheckpointFileName(generation);
                String translogFileName = Translog.getFilename(generation);
                if (isTranslogMetadataEnabled == false) {
                    translogFiles.addAll(List.of(ckpFileName, translogFileName));
                } else {
                    translogFiles.add(translogFileName);
                }
            });
            // Delete the translog and checkpoint files asynchronously
            deleteTranslogFilesAsync(primaryTerm, translogFiles, onCompletion);
        } catch (Exception e) {
            onCompletion.run();
            throw e;
        }
    }

    /**
     * Deletes all primary terms from remote store that are more than the given {@code minPrimaryTermToKeep}. The caller
     * of the method must ensure that the value is lesser than equal to the minimum primary term referenced by the remote
     * translog metadata.
     *
     * @param minPrimaryTermToKeep all primary terms below this primary term are deleted.
     */
    public void deletePrimaryTermsAsync(long minPrimaryTermToKeep) {
        deletePrimaryTermsAsync(minPrimaryTermToKeep, () -> {});
    }

    /**
     * Same as {@link #deletePrimaryTermsAsync(long)}, additionally running {@code onCompletion} once the listing and
     * every resulting primary term deletion have finished, regardless of success or failure. {@code onCompletion} is
     * not run if this method itself throws.
     *
     * @param minPrimaryTermToKeep all primary terms below this primary term are deleted.
     * @param onCompletion runnable to run once all deletions have completed.
     */
    public void deletePrimaryTermsAsync(long minPrimaryTermToKeep, Runnable onCompletion) {
        logger.info("Deleting primary terms from remote store lesser than {}", minPrimaryTermToKeep);
        // Guard against a double completion if a per-term deletion fails to schedule after others already have.
        final Runnable completion = new RunOnce(onCompletion);
        transferService.listFoldersAsync(ThreadPool.Names.REMOTE_PURGE, remoteDataTransferPath, new ActionListener<>() {
            @Override
            public void onResponse(Set<String> folders) {
                Set<Long> primaryTermsInRemote = folders.stream().filter(folderName -> {
                    try {
                        Long.parseLong(folderName);
                        return true;
                    } catch (Exception ignored) {
                        // NO-OP
                    }
                    return false;
                }).map(Long::parseLong).collect(Collectors.toSet());
                Set<Long> primaryTermsToDelete = primaryTermsInRemote.stream()
                    .filter(term -> term < minPrimaryTermToKeep)
                    .collect(Collectors.toSet());
                if (primaryTermsToDelete.isEmpty()) {
                    completion.run();
                    return;
                }
                CountDown remaining = new CountDown(primaryTermsToDelete.size());
                Runnable onTermDone = () -> {
                    if (remaining.countDown()) {
                        completion.run();
                    }
                };
                for (long term : primaryTermsToDelete) {
                    try {
                        deletePrimaryTermAsync(term, onTermDone);
                    } catch (Exception e) {
                        // The submission was rejected, so its listener will never fire. Count it as finished, otherwise
                        // completion would never be reported even after the accepted deletions have finished.
                        logger.error(new ParameterizedMessage("Failed to schedule deletion of primary term {}", term), e);
                        onTermDone.run();
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                logger.error("Exception occurred while getting primary terms from remote store", e);
                completion.run();
            }
        });
    }

    public Set<Long> listPrimaryTermsInRemote() throws IOException {
        Set<String> primaryTermsStr = transferService.listFolders(remoteDataTransferPath);
        if (primaryTermsStr != null) {
            return primaryTermsStr.stream().map(Long::parseLong).collect(Collectors.toSet());
        }
        return new HashSet<>();
    }

    /**
     * Handles deletion of all translog files associated with a primary term.
     *
     * @param primaryTerm primary term.
     */
    private void deletePrimaryTermAsync(long primaryTerm, Runnable onCompletion) {
        transferService.deleteAsync(
            ThreadPool.Names.REMOTE_PURGE,
            remoteDataTransferPath.add(String.valueOf(primaryTerm)),
            new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    logger.info("Deleted primary term {}", primaryTerm);
                    onCompletion.run();
                }

                @Override
                public void onFailure(Exception e) {
                    logger.error(new ParameterizedMessage("Exception occurred while deleting primary term {}", primaryTerm), e);
                    onCompletion.run();
                }
            }
        );
    }

    /**
     * Deletes all the translog content related to the underlying shard.
     */
    public void delete() {
        delete(() -> {});
    }

    /**
     * Deletes all the translog content related to the underlying shard, running {@code onCompletion} once both the
     * data and the metadata deletion have finished, regardless of success or failure.
     *
     * @param onCompletion runnable to run once both deletions have completed.
     */
    public void delete(Runnable onCompletion) {
        CountDown remaining = new CountDown(2);
        Runnable onPathDeleted = () -> {
            if (remaining.countDown()) {
                onCompletion.run();
            }
        };
        // Delete the translog data content from the remote store.
        delete(remoteDataTransferPath, onPathDeleted);
        // Delete the translog metadata content from the remote store.
        delete(remoteMetadataTransferPath, onPathDeleted);
    }

    private void delete(BlobPath path, Runnable onCompletion) {
        try {
            deleteAsync(path, onCompletion);
        } catch (Exception e) {
            // Rejected before it could be scheduled, so the listener will never fire; count it as finished.
            logger.error(new ParameterizedMessage("Failed to schedule cleanup of translog at path={}", path), e);
            onCompletion.run();
        }
    }

    private void deleteAsync(BlobPath path, Runnable onCompletion) {
        // cleans up all the translog contents in async fashion for the given path
        transferService.deleteAsync(ThreadPool.Names.REMOTE_PURGE, path, new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                logger.info("Deleted all remote translog data at path={}", path);
                onCompletion.run();
            }

            @Override
            public void onFailure(Exception e) {
                logger.error(new ParameterizedMessage("Exception occurred while cleaning translog at path={}", path), e);
                onCompletion.run();
            }
        });
    }

    public void listTranslogMetadataFilesAsync(ActionListener<List<BlobMetadata>> listener) {
        transferService.listAllInSortedOrderAsync(
            ThreadPool.Names.REMOTE_PURGE,
            remoteMetadataTransferPath,
            TranslogTransferMetadata.METADATA_PREFIX,
            Integer.MAX_VALUE,
            listener
        );
    }

    public void deleteStaleTranslogMetadataFilesAsync(Runnable onCompletion) {
        try {
            transferService.listAllInSortedOrderAsync(
                ThreadPool.Names.REMOTE_PURGE,
                remoteMetadataTransferPath,
                TranslogTransferMetadata.METADATA_PREFIX,
                Integer.MAX_VALUE,
                new ActionListener<>() {
                    @Override
                    public void onResponse(List<BlobMetadata> blobMetadata) {
                        List<String> sortedMetadataFiles = blobMetadata.stream().map(BlobMetadata::name).collect(Collectors.toList());
                        if (sortedMetadataFiles.size() <= 1) {
                            logger.trace("Remote Metadata file count is {}, so skipping deletion", sortedMetadataFiles.size());
                            onCompletion.run();
                            return;
                        }
                        List<String> metadataFilesToDelete = sortedMetadataFiles.subList(1, sortedMetadataFiles.size());
                        logger.trace("Deleting remote translog metadata files {}", metadataFilesToDelete);
                        deleteMetadataFilesAsync(metadataFilesToDelete, onCompletion);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        logger.error("Exception occurred while listing translog metadata files from remote store", e);
                        onCompletion.run();
                    }
                }
            );
        } catch (Exception e) {
            logger.error("Exception occurred while listing translog metadata files from remote store", e);
            onCompletion.run();
        }
    }

    public void deleteTranslogFiles() throws IOException {
        // The fence objects live in the metadata container alongside the metadata__* files, and the caller has just
        // sealed the fence (IndexShard#hydrateFromRemoteStore seals before this delete). Deleting the whole container
        // would remove that seal and leave the shard with no fence object until its first upload. Delete only what
        // this method is for: the translog lineage.
        final List<String> toDelete = new ArrayList<>();
        for (String blob : transferService.listAll(remoteMetadataTransferPath)) {
            if (blob.startsWith(RemoteStoreFence.FENCE_BLOB_PREFIX) == false) {
                toDelete.add(blob);
            }
        }
        if (toDelete.isEmpty() == false) {
            transferService.deleteBlobs(remoteMetadataTransferPath, toDelete);
        }
        transferService.delete(remoteDataTransferPath);
    }

    /**
     * Deletes list of translog files asynchronously using the {@code REMOTE_PURGE} threadpool.
     *
     * @param primaryTerm primary term of translog files.
     * @param files       list of translog files to be deleted.
     * @param onCompletion runnable to run on completion of deletion regardless of success/failure.
     */
    private void deleteTranslogFilesAsync(long primaryTerm, List<String> files, Runnable onCompletion) {
        transferService.deleteBlobsAsync(
            ThreadPool.Names.REMOTE_PURGE,
            remoteDataTransferPath.add(String.valueOf(primaryTerm)),
            files,
            new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    fileTransferTracker.delete(files);
                    logger.trace("Deleted translogs for primaryTerm={} files={}", primaryTerm, files);
                    onCompletion.run();
                }

                @Override
                public void onFailure(Exception e) {
                    onCompletion.run();
                    logger.error(
                        () -> new ParameterizedMessage(
                            "Exception occurred while deleting translog for primaryTerm={} files={}",
                            primaryTerm,
                            files
                        ),
                        e
                    );
                }
            }
        );
    }

    /**
     * Deletes metadata files asynchronously using the {@code REMOTE_PURGE} threadpool. On success or failure, runs {@code onCompletion}.
     *
     * @param files list of metadata files to be deleted.
     * @param onCompletion runnable to run on completion of deletion regardless of success/failure.
     */
    public void deleteMetadataFilesAsync(List<String> files, Runnable onCompletion) {
        try {
            transferService.deleteBlobsAsync(ThreadPool.Names.REMOTE_PURGE, remoteMetadataTransferPath, files, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    onCompletion.run();
                    logger.trace("Deleted remote translog metadata files {}", files);
                }

                @Override
                public void onFailure(Exception e) {
                    onCompletion.run();
                    logger.error(new ParameterizedMessage("Exception occurred while deleting remote translog metadata files {}", files), e);
                }
            });
        } catch (Exception e) {
            onCompletion.run();
            throw e;
        }
    }

    public int getMaxRemoteTranslogReadersSettings() {
        return this.remoteStoreSettings.getMaxRemoteTranslogReaders();
    }

    public void populateFileTrackerWithLocalState(List<TranslogReader> readers) {
        if (readers == null) {
            return;
        }
        for (TranslogReader reader : readers) {
            long generation = reader.getGeneration();
            fileTransferTracker.add(Translog.getFilename(generation), true);
            if (isTranslogMetadataEnabled == false) {
                fileTransferTracker.add(Translog.getCommitCheckpointFileName(generation), true);
            }
        }
    }

    protected FileTransferTracker getFileTransferTracker() {
        return fileTransferTracker;
    }
}
