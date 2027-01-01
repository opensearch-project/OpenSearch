/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.translog;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Nullable;
import org.opensearch.common.SetOnce;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.lease.Releasable;
import org.opensearch.common.lease.Releasables;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.util.concurrent.ReleasableLock;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.util.FileSystemUtils;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.remote.RemoteTranslogTransferTracker;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.translog.transfer.BlobStoreTransferService;
import org.opensearch.index.translog.transfer.FileTransferTracker;
import org.opensearch.index.translog.transfer.RemoteStoreFence;
import org.opensearch.index.translog.transfer.TransferSnapshot;
import org.opensearch.index.translog.transfer.TranslogCheckpointTransferSnapshot;
import org.opensearch.index.translog.transfer.TranslogFencedException;
import org.opensearch.index.translog.transfer.TranslogTransferManager;
import org.opensearch.index.translog.transfer.TranslogTransferMetadata;
import org.opensearch.index.translog.transfer.TranslogUploadFailedException;
import org.opensearch.index.translog.transfer.listener.TranslogTransferListener;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.repositories.Repository;
import org.opensearch.repositories.blobstore.BlobStoreRepository;
import org.opensearch.threadpool.ThreadPool;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

import static org.opensearch.index.remote.RemoteStoreEnums.DataCategory.TRANSLOG;
import static org.opensearch.index.remote.RemoteStoreEnums.DataType.DATA;
import static org.opensearch.index.remote.RemoteStoreEnums.DataType.METADATA;

/**
 * A Translog implementation which syncs local FS with a remote store
 * The current impl uploads translog , ckp and metadata to remote store
 * for every sync, post syncing to disk. Post that, a new generation is
 * created.
 *
 * @opensearch.internal
 */
public class RemoteFsTranslog extends Translog implements RemoteStoreFenceOwnership {

    private final Logger logger;
    protected final TranslogTransferManager translogTransferManager;
    protected final FileTransferTracker fileTransferTracker;
    protected final BooleanSupplier startedPrimarySupplier;
    private final RemoteTranslogTransferTracker remoteTranslogTransferTracker;
    private volatile long maxRemoteTranslogGenerationUploaded;

    private volatile long minSeqNoToKeep;

    // min generation referred by last uploaded translog
    protected volatile long minRemoteGenReferenced;

    // the max global checkpoint that has been synced
    protected volatile long globalCheckpointSynced;

    // clean up translog folder uploaded by previous primaries once
    protected final SetOnce<Boolean> olderPrimaryCleaned = new SetOnce<>();

    protected static final int REMOTE_DELETION_PERMITS = 2;
    private static final int DOWNLOAD_RETRIES = 2;

    // Semaphore used to allow only single remote generation to happen at a time
    protected final Semaphore remoteGenerationDeletionPermits = new Semaphore(REMOTE_DELETION_PERMITS);

    // These permits exist to allow any inflight background triggered upload.
    private static final int SYNC_PERMIT = 1;
    private final Semaphore syncPermit = new Semaphore(SYNC_PERMIT);
    protected final AtomicBoolean pauseSync = new AtomicBoolean(false);
    private final boolean isTranslogMetadataEnabled;
    private final boolean isServerSideEncryptionEnabled;
    private final RemoteStoreSettings remoteStoreSettings;

    public RemoteFsTranslog(
        TranslogConfig config,
        String translogUUID,
        TranslogDeletionPolicy deletionPolicy,
        LongSupplier globalCheckpointSupplier,
        LongSupplier primaryTermSupplier,
        LongConsumer persistedSequenceNumberConsumer,
        BlobStoreRepository blobStoreRepository,
        ThreadPool threadPool,
        BooleanSupplier startedPrimarySupplier,
        RemoteTranslogTransferTracker remoteTranslogTransferTracker,
        RemoteStoreSettings remoteStoreSettings,
        TranslogOperationHelper translogOperationHelper,
        ChannelFactory channelFactory,
        boolean isServerSideEncryptionEnabled
    ) throws IOException {
        super(
            config,
            translogUUID,
            deletionPolicy,
            globalCheckpointSupplier,
            primaryTermSupplier,
            persistedSequenceNumberConsumer,
            translogOperationHelper,
            channelFactory
        );
        logger = Loggers.getLogger(getClass(), shardId);
        this.startedPrimarySupplier = startedPrimarySupplier;
        this.remoteTranslogTransferTracker = remoteTranslogTransferTracker;
        fileTransferTracker = new FileTransferTracker(shardId, remoteTranslogTransferTracker);
        isTranslogMetadataEnabled = indexSettings().isTranslogMetadataEnabled();
        this.isServerSideEncryptionEnabled = isServerSideEncryptionEnabled;
        this.remoteStoreSettings = remoteStoreSettings;
        this.translogTransferManager = buildTranslogTransferManager(
            blobStoreRepository,
            threadPool,
            shardId,
            fileTransferTracker,
            remoteTranslogTransferTracker,
            indexSettings().getRemoteStorePathStrategy(),
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            isServerSideEncryptionEnabled,
            indexSettings().isRemoteStoreFencingEnabled(),
            config.getAllocationId(),
            config.getNodeId()
        );
        try {
            if (config.downloadRemoteTranslogOnInit()) {
                download(translogTransferManager, location, logger, config.shouldSeedRemote(), 0);
            }
            Checkpoint checkpoint = readCheckpoint(location);
            logger.info("Downloaded data from remote translog till maxSeqNo = {}", checkpoint.maxSeqNo);
            this.readers.addAll(recoverFromFiles(checkpoint));
            if (readers.isEmpty()) {
                String errorMsg = String.format(Locale.ROOT, "%s at least one reader must be recovered", shardId);
                logger.error(errorMsg);
                throw new IllegalStateException(errorMsg);
            }
            if (config.downloadRemoteTranslogOnInit() == false) {
                translogTransferManager.populateFileTrackerWithLocalState(this.readers);
            }
            boolean success = false;
            current = null;
            try {
                current = createWriter(
                    checkpoint.generation + 1,
                    getMinFileGeneration(),
                    checkpoint.globalCheckpoint,
                    persistedSequenceNumberConsumer
                );
                success = true;
            } finally {
                // we have to close all the recovered ones otherwise we leak file handles here
                // for instance if we have a lot of tlog and we can't create the writer we keep
                // on holding
                // on to all the uncommitted tlog files if we don't close
                if (success == false) {
                    IOUtils.closeWhileHandlingException(readers);
                }
            }
        } catch (Exception e) {
            // close the opened translog files if we fail to create a new translog...
            IOUtils.closeWhileHandlingException(current);
            IOUtils.closeWhileHandlingException(readers);
            throw e;
        }
    }

    // visible for testing
    RemoteTranslogTransferTracker getRemoteTranslogTracker() {
        return remoteTranslogTransferTracker;
    }

    public static void download(
        Repository repository,
        ShardId shardId,
        ThreadPool threadPool,
        Path location,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        Logger logger,
        boolean seedRemote,
        boolean isTranslogMetadataEnabled,
        long timestamp,
        boolean isServerSideEncryptionEnabled
    ) throws IOException {
        assert repository instanceof BlobStoreRepository : String.format(
            Locale.ROOT,
            "%s repository should be instance of BlobStoreRepository",
            shardId
        );
        BlobStoreRepository blobStoreRepository = (BlobStoreRepository) repository;
        // We use a dummy stats tracker to ensure the flow doesn't break.
        // TODO: To be revisited as part of https://github.com/opensearch-project/OpenSearch/issues/7567
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = new RemoteTranslogTransferTracker(shardId, 1000);
        FileTransferTracker fileTransferTracker = new FileTransferTracker(shardId, remoteTranslogTransferTracker);
        TranslogTransferManager translogTransferManager = buildTranslogTransferManager(
            blobStoreRepository,
            threadPool,
            shardId,
            fileTransferTracker,
            remoteTranslogTransferTracker,
            pathStrategy,
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            isServerSideEncryptionEnabled
        );
        RemoteFsTranslog.download(translogTransferManager, location, logger, seedRemote, timestamp);
        logger.trace(remoteTranslogTransferTracker.toString());
    }

    // Visible for testing
    static void download(TranslogTransferManager translogTransferManager, Path location, Logger logger, boolean seedRemote, long timestamp)
        throws IOException {
        /*
        In Primary to Primary relocation , there can be concurrent upload and download of translog.
        While translog files are getting downloaded by new primary, it might hence be deleted by the primary
        Hence we retry if tlog/ckp files are not found .

        This doesn't happen in last download , where it is ensured that older primary has stopped modifying tlog data.
         */
        IOException ex = null;
        for (int i = 0; i <= DOWNLOAD_RETRIES; i++) {
            boolean success = false;
            long startTimeMs = System.currentTimeMillis();
            try {
                downloadOnce(translogTransferManager, location, logger, seedRemote, timestamp);
                success = true;
                return;
            } catch (FileNotFoundException | NoSuchFileException e) {
                // continue till download retries
                ex = e;
            } finally {
                logger.trace("downloadOnce success={} timeElapsed={}", success, (System.currentTimeMillis() - startTimeMs));
            }
        }
        logger.info("Exhausted all download retries during translog/checkpoint file download");
        throw ex;
    }

    private static void downloadOnce(
        TranslogTransferManager translogTransferManager,
        Path location,
        Logger logger,
        boolean seedRemote,
        long timestamp
    ) throws IOException {
        logger.debug("Downloading translog files from remote");
        RemoteTranslogTransferTracker statsTracker = translogTransferManager.getRemoteTranslogTransferTracker();
        long prevDownloadBytesSucceeded = statsTracker.getDownloadBytesSucceeded();
        long prevDownloadTimeInMillis = statsTracker.getTotalDownloadTimeInMillis();
        TranslogTransferMetadata translogMetadata = translogTransferManager.readMetadata(timestamp);
        if (translogMetadata != null) {
            if (Files.notExists(location)) {
                Files.createDirectories(location);
            }

            Map<String, String> generationToPrimaryTermMapper = translogMetadata.getGenerationToPrimaryTermMapper();
            Map<String, String> generationToChecksumMapper = translogMetadata.getGenerationToChecksumMapper() != null
                ? translogMetadata.getGenerationToChecksumMapper()
                : Map.of();
            long maxGeneration = translogMetadata.getGeneration();
            long minGeneration = translogMetadata.getMinTranslogGeneration();
            if (minGeneration > maxGeneration) {
                // The reconciliation loop below would silently do nothing and the translog.ckp copy at the end would
                // fail with an opaque NoSuchFileException after the download retries; name the actual problem.
                throw new IllegalStateException(
                    "remote translog metadata has min generation ["
                        + minGeneration
                        + "] greater than max generation ["
                        + maxGeneration
                        + "]"
                );
            }

            // Only generations inside the remote range can be reused; everything else is removed, as the unconditional
            // wipe this replaces did for every file. That includes the top-level translog.ckp, which is recreated from
            // the latest generation's checkpoint once every generation is in place; a download that fails before then
            // leaves the directory without one, and with it the engine open fails, exactly as before.
            for (Path file : FileSystemUtils.files(location)) {
                String fileName = file.getFileName().toString();
                try {
                    long generation = parseIdFromFileName(fileName, STRICT_TLOG_OR_CKP_PATTERN);
                    if (generation < minGeneration || generation > maxGeneration) {
                        Files.delete(file);
                    }
                } catch (IllegalStateException | IllegalArgumentException e) {
                    logger.debug("deleting non-generation file [{}] from translog directory before download", fileName);
                    Files.delete(file);
                }
            }

            int skipped = 0;
            for (long i = maxGeneration; i >= minGeneration; i--) {
                String generation = Long.toString(i);
                // The manager decides whether the local copy can be reused (footer checksum equals the advertised one)
                // and registers a reused copy with its transfer tracker itself; there is no way to mark a generation
                // as present without that check.
                boolean downloaded = translogTransferManager.downloadTranslogIfChanged(
                    generationToPrimaryTermMapper.get(generation),
                    generation,
                    location,
                    generationToChecksumMapper.get(generation)
                );
                if (downloaded == false) {
                    skipped++;
                }
            }
            logger.info(
                "Downloaded translog and checkpoint files from={} to={}, generations already present locally={}",
                translogMetadata.getMinTranslogGeneration(),
                translogMetadata.getGeneration(),
                skipped
            );

            statsTracker.recordDownloadStats(prevDownloadBytesSucceeded, prevDownloadTimeInMillis);

            // We copy the latest generation .ckp file to translog.ckp so that flows that depend on
            // existence of translog.ckp file work in the same way
            Files.copy(
                location.resolve(Translog.getCommitCheckpointFileName(translogMetadata.getGeneration())),
                location.resolve(Translog.CHECKPOINT_FILE_NAME)
            );
        } else {
            // When code flow reaches this block, it means we don't have any translog files uploaded to remote store.
            // If local filesystem contains empty translog or no translog, we don't do anything.
            // If local filesystem contains non-empty translog, we clean up these files and create empty translog.
            logger.debug("No translog files found on remote, checking local filesystem for cleanup");
            if (FileSystemUtils.exists(location.resolve(CHECKPOINT_FILE_NAME))) {
                final Checkpoint checkpoint = readCheckpoint(location);
                if (seedRemote) {
                    logger.debug("Remote migration ongoing. Retaining the translog on local, skipping clean-up");
                } else if (isEmptyTranslog(checkpoint) == false) {
                    logger.debug("Translog files exist on local without any metadata in remote, cleaning up these files");
                    // Creating empty translog will cleanup the older un-referenced tranlog files, we don't have to explicitly delete
                    Translog.createEmptyTranslog(location, translogTransferManager.getShardId(), checkpoint);
                } else {
                    logger.debug("Empty translog on local, skipping clean-up");
                }
            }
        }
        logger.debug("downloadOnce execution completed");
    }

    private static boolean isEmptyTranslog(Checkpoint checkpoint) {
        return checkpoint.generation == checkpoint.minTranslogGeneration
            && checkpoint.minSeqNo == SequenceNumbers.NO_OPS_PERFORMED
            && checkpoint.maxSeqNo == SequenceNumbers.NO_OPS_PERFORMED
            && checkpoint.numOps == 0;
    }

    public static TranslogTransferManager buildTranslogTransferManager(
        BlobStoreRepository blobStoreRepository,
        ThreadPool threadPool,
        ShardId shardId,
        FileTransferTracker fileTransferTracker,
        RemoteTranslogTransferTracker tracker,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        boolean isTranslogMetadataEnabled,
        boolean isServerSideEncryptionEnabled
    ) {
        return buildTranslogTransferManager(
            blobStoreRepository,
            threadPool,
            shardId,
            fileTransferTracker,
            tracker,
            pathStrategy,
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            isServerSideEncryptionEnabled,
            false,
            null,
            null
        );
    }

    public static TranslogTransferManager buildTranslogTransferManager(
        BlobStoreRepository blobStoreRepository,
        ThreadPool threadPool,
        ShardId shardId,
        FileTransferTracker fileTransferTracker,
        RemoteTranslogTransferTracker tracker,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        boolean isTranslogMetadataEnabled,
        boolean isServerSideEncryptionEnabled,
        boolean fencingEnabled,
        String fenceOwnerAllocationId,
        String fenceOwnerNodeId
    ) {
        assert Objects.nonNull(pathStrategy);
        String indexUUID = shardId.getIndex().getUUID();
        String shardIdStr = String.valueOf(shardId.id());
        RemoteStorePathStrategy.ShardDataPathInput dataPathInput = RemoteStorePathStrategy.ShardDataPathInput.builder()
            .basePath(blobStoreRepository.basePath())
            .indexUUID(indexUUID)
            .shardId(shardIdStr)
            .dataCategory(TRANSLOG)
            .dataType(DATA)
            .fixedPrefix(remoteStoreSettings.getTranslogPathFixedPrefix())
            .build();
        BlobPath dataPath = pathStrategy.generatePath(dataPathInput);
        BlobPath mdPath = translogMetadataPath(blobStoreRepository, shardId, pathStrategy, remoteStoreSettings);
        BlobStoreTransferService transferService = new BlobStoreTransferService(
            blobStoreRepository.blobStore(isServerSideEncryptionEnabled),
            threadPool
        );
        RemoteStoreFence fence = null;
        if (fencingEnabled) {
            fence = buildFence(
                blobStoreRepository,
                shardId,
                pathStrategy,
                remoteStoreSettings,
                isServerSideEncryptionEnabled,
                fenceOwnerAllocationId,
                fenceOwnerNodeId,
                // Every translog instance requires RECORDED OWNERSHIP to arbitrate an existing equal-term path, not
                // only a relocation target's. This is the second of the two claims a takeover makes: the
                // recovery seal (sealFence below) claimed via a throwaway instance and recorded this copy's
                // allocation id, the restore point was read with no live token held, and this instance re-adopts on
                // its first upload. Unguarded, the re-adoption would take the chain back from an equal-term twin that
                // legitimately claimed it during that window and then serve from a restore point read before the
                // twin's acknowledgements - losing them. FenceTakeover.tla exhibits that trace unguarded and
                // proves the guard restores NoAckedWriteLoss. For a relocation target the same check is what defers
                // adoption until the source's explicit ownership transfer. Only the seal path itself (sealFence)
                // arbitrates unguarded, so a new incarnation can still take over a dead incumbent's path.
                true
            );
        }
        return new TranslogTransferManager(
            shardId,
            transferService,
            dataPath,
            mdPath,
            fileTransferTracker,
            tracker,
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            fence
        );
    }

    private static BlobPath translogMetadataPath(
        BlobStoreRepository blobStoreRepository,
        ShardId shardId,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings
    ) {
        return pathStrategy.generatePath(
            RemoteStorePathStrategy.ShardDataPathInput.builder()
                .basePath(blobStoreRepository.basePath())
                .indexUUID(shardId.getIndex().getUUID())
                .shardId(String.valueOf(shardId.id()))
                .dataCategory(TRANSLOG)
                .dataType(METADATA)
                .fixedPrefix(remoteStoreSettings.getTranslogPathFixedPrefix())
                .build()
        );
    }

    private static RemoteStoreFence buildFence(
        BlobStoreRepository blobStoreRepository,
        ShardId shardId,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        boolean isServerSideEncryptionEnabled,
        String fenceOwnerAllocationId,
        String fenceOwnerNodeId,
        boolean requireRecordedOwnership
    ) {
        // Fail fast at the single fence-construction funnel: the fence records the owning copy's identity, and a
        // caller without one (e.g. an offline tool constructing a TranslogConfig without an allocation id) must be
        // rejected here, at the source, rather than by a bare requireNonNull deep inside RemoteStoreFence.
        if (fenceOwnerAllocationId == null || fenceOwnerNodeId == null) {
            throw new IllegalArgumentException(
                "Remote store fencing is enabled for "
                    + shardId
                    + " but the owning shard copy's identity is unknown (allocation id ["
                    + fenceOwnerAllocationId
                    + "], node id ["
                    + fenceOwnerNodeId
                    + "]); fencing requires the copy identity that only a live shard supplies"
            );
        }
        // The fence lives alongside the translog metadata files (its name does not match the metadata prefix, so
        // metadata listings and GC never see it) and is updated only via conditional writes.
        BlobPath mdPath = translogMetadataPath(blobStoreRepository, shardId, pathStrategy, remoteStoreSettings);
        BlobContainer fenceContainer = blobStoreRepository.blobStore(isServerSideEncryptionEnabled).blobContainer(mdPath);
        // Store-enforced conditional writes only. The fence exists to exclude a writer on ANOTHER node, so a container
        // that merely emulates the precondition in process would let two nodes both believe they hold the fence - worse
        // than running unfenced, because the shard would report itself protected. Fail closed instead.
        if (fenceContainer.isConditionalWriteSupported() == false) {
            throw new IllegalArgumentException(
                "Remote store fencing is enabled for "
                    + shardId
                    + " but the translog repository does not support store-enforced conditional writes, so it cannot fence a writer"
                    + " on another node. Use a repository whose store evaluates the precondition itself, such as s3."
            );
        }
        return new RemoteStoreFence(fenceContainer, fenceOwnerAllocationId, fenceOwnerNodeId, shardId, requireRecordedOwnership);
    }

    /**
     * Claims the fence for this shard copy at {@code primaryTerm}, before the caller reads its translog restore point.
     * <p>
     * Sealing first is what makes the restore point trustworthy. A copy that read the restore point before claiming the
     * fence would leave a window in which a previous primary — alive but no longer in the cluster's view, e.g. behind a
     * network partition — still holds a valid CAS token and can therefore keep acknowledging writes that land after the
     * restore point was read. Those writes would be acknowledged and then lost. Claiming the chain first invalidates
     * the old primary's token, so its very next upload fails and it can acknowledge nothing this copy will not see.
     * <p>
     * This must not be called for a copy receiving a handoff from a live peer (primary relocation): the source is still
     * legitimately serving at the same term, and sealing would fence it mid-handoff.
     *
     * @throws TranslogFencedException if another copy already owns the fence at a higher term
     */
    public static void sealFence(
        Repository repository,
        ShardId shardId,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        boolean isServerSideEncryptionEnabled,
        String fenceOwnerAllocationId,
        String fenceOwnerNodeId,
        long primaryTerm
    ) throws IOException {
        assert repository instanceof BlobStoreRepository : String.format(
            Locale.ROOT,
            "%s repository should be instance of BlobStoreRepository",
            shardId
        );
        buildFence(
            (BlobStoreRepository) repository,
            shardId,
            pathStrategy,
            remoteStoreSettings,
            isServerSideEncryptionEnabled,
            fenceOwnerAllocationId,
            fenceOwnerNodeId,
            // The seal arbitrates UNGUARDED: a brand-new legitimate incarnation (failover promotion, store recovery,
            // in-place snapshot restore) must be able to take over a dead incumbent's path, whose recorded owner it
            // can never match. This is the first of the two claims; the translog instance's guarded re-adoption is the second.
            false
        ).validateAndAdvance(primaryTerm);
    }

    @Override
    public boolean ensureSynced(Location location) throws IOException {
        assert location.generation <= current.getGeneration();
        if (translogTransferManager.hasFence()) {
            return ensureSyncedThroughTheFence(location);
        }
        if (location.generation == current.getGeneration()) {
            ensureOpen();
            return prepareAndUpload(primaryTermSupplier.getAsLong(), location.generation);
        }
        return false;
    }

    /**
     * The write path acknowledges on this method, and under remote store fencing an acknowledgement means one thing: an
     * upload covering the operation's generation has passed the fence. The unfenced implementation above reports
     * "nothing to do" in three situations where that has not happened, and each lets a superseded primary acknowledge a
     * write the new primary will never see:
     * <ul>
     * <li>the generation is older than the current one - true once it is uploaded, but equally true while its upload
     * is still in flight on another thread, or after that upload was refused;</li>
     * <li>another upload holds the sync permit, so {@link #prepareAndUpload} skips and returns false;</li>
     * <li>the translog is already closed, which the caller reads as "synced on close" - a translog closed by a
     * refused upload synced nothing.</li>
     * </ul>
     * So this variant returns only once {@link #maxRemoteTranslogGenerationUploaded}, which is advanced after the fence
     * CAS, covers the location, and otherwise fails. It still returns false without uploading on a copy that does not
     * upload at all (not a started primary, or drained for a relocation handoff), as before.
     */
    private boolean ensureSyncedThroughTheFence(Location location) throws IOException {
        // A write waits for an upload covering its generation for as long as one translog transfer may take; an upload
        // that has not confirmed it by then has itself timed out.
        final long deadlineNanos = System.nanoTime() + remoteStoreSettings.getClusterRemoteTranslogTransferTimeout().nanos();
        boolean uploadedHere = false;
        try {
            while (true) {
                failIfFenced(null);
                if (location.generation <= maxRemoteTranslogGenerationUploaded) {
                    return uploadedHere;
                }
                if (startedPrimarySupplier.getAsBoolean() == false || pauseSync.get()) {
                    return false;
                }
                ensureOpen();
                if (System.nanoTime() - deadlineNanos > 0) {
                    throw new TranslogUploadFailedException(
                        "timed out waiting for an upload covering translog generation ["
                            + location.generation
                            + "] to pass the remote store fence"
                    );
                }
                // The location's own generation while it is still current; everything pending once it has rolled.
                final Long generation = location.generation == current.getGeneration() ? Long.valueOf(location.generation) : null;
                if (prepareAndUpload(primaryTermSupplier.getAsLong(), generation)) {
                    uploadedHere = true;
                } else {
                    // Skipped: another upload holds the permit, or the generation rolled underneath us. Wait for that
                    // upload to finish and look again - it may have covered this location, or been refused.
                    try {
                        if (syncPermit.tryAcquire(SYNC_PERMIT, 50, TimeUnit.MILLISECONDS)) {
                            syncPermit.release(SYNC_PERMIT);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new TranslogUploadFailedException(
                            "interrupted waiting for a translog upload to pass the remote store fence",
                            e
                        );
                    }
                }
            }
        } catch (TranslogFencedException e) {
            throw e;
        } catch (AlreadyClosedException | IOException e) {
            // A refused upload on another thread closes the translog underneath this call. Report the fencing rather
            // than its side effect, which the caller could mistake for a clean close.
            failIfFenced(e);
            throw e;
        }
    }

    /** Throws if this translog was closed because an upload lost the remote store fence. */
    private void failIfFenced(@Nullable Exception sideEffect) throws TranslogFencedException {
        final Exception tragic = tragedy.get();
        if (tragic instanceof TranslogFencedException) {
            final TranslogFencedException fenced = new TranslogFencedException(
                "primary fenced by remote store: the translog was closed by a refused upload, so this operation was never accepted by the store",
                tragic
            );
            if (sideEffect != null) {
                fenced.addSuppressed(sideEffect);
            }
            throw fenced;
        }
    }

    @Override
    public void rollGeneration() throws IOException {
        syncBeforeRollGeneration();
        if (current.totalOperations() == 0 && primaryTermSupplier.getAsLong() == current.getPrimaryTerm()) {
            return;
        }
        prepareAndUpload(primaryTermSupplier.getAsLong(), null);
    }

    protected boolean prepareAndUpload(Long primaryTerm, Long generation) throws IOException {
        // During primary relocation, both the old and new primary have engine created with RemoteFsTranslog and having
        // ReplicationTracker.primaryMode() as true. However, before we perform the `internal:index/shard/replication/segments_sync`
        // action which re-downloads the segments and translog on the new primary. We are ensuring 2 things here -
        // 1. Using startedPrimarySupplier, we prevent the new primary to do pre-emptive syncs
        // 2. Using syncPermits, we prevent syncs at the desired time during primary relocation.
        if (startedPrimarySupplier.getAsBoolean() == false || syncPermit.tryAcquire(SYNC_PERMIT) == false) {
            logger.debug("skipped uploading translog for {} {} syncPermits={}", primaryTerm, generation, syncPermit.availablePermits());
            // NO-OP
            return false;
        }
        try {
            return prepareAndUploadWithPermit(primaryTerm, generation);
        } finally {
            syncPermit.release(SYNC_PERMIT);
        }
    }

    private boolean prepareAndUploadWithPermit(Long primaryTerm, Long generation) throws IOException {
        long maxSeqNo = -1;
        try (Releasable ignored = writeLock.acquire()) {
            if (generation == null || generation == current.getGeneration()) {
                try {
                    if (closed.get() == false) {
                        maxSeqNo = getMaxSeqNo();
                    }
                    final TranslogReader reader = current.closeIntoReader();
                    readers.add(reader);
                    // Remote-backed: skip the commit-checkpoint fsync. It otherwise runs under the exclusive
                    // writeLock and its directory fsync forces a filesystem journal commit that blocks every
                    // Translog#add (readLock), producing a rotating node-wide write stall under load. It is also
                    // redundant - the referenced generation data is not fsynced locally for remote translog.
                    copyCheckpointTo(
                        location.resolve(getCommitCheckpointFileName(current.getGeneration())),
                        indexSettings().isTranslogDurableInRemoteStore() == false
                    );
                    if (closed.get() == false) {
                        logger.trace("Creating new writer for gen: [{}]", current.getGeneration() + 1);
                        current = createWriter(current.getGeneration() + 1);
                    }
                    assert writeLock.isHeldByCurrentThread() : "Write lock must be held before we acquire the read lock";
                    // Here we are downgrading the write lock by acquiring the read lock and releasing the write lock
                    // This ensures that other threads can still acquire the read locks while also protecting the
                    // readers and writer to not be mutated any further.
                    readLock.acquire();
                } catch (final Exception e) {
                    tragedy.setTragicException(e);
                    closeOnTragicEvent(e);
                    throw e;
                }
            } else if (generation < current.getGeneration()) {
                return false;
            }
        }

        assert readLock.isHeldByCurrentThread() == true;
        try (Releasable ignored = readLock; Releasable ignoredGenLock = deletionPolicy.acquireTranslogGen(getMinFileGeneration())) {
            // Do we need remote writes in sync fashion ?
            // If we don't , we should swallow FileAlreadyExistsException while writing to remote store
            // and also verify for same during primary-primary relocation
            // Writing remote in sync fashion doesn't hurt as global ckp update
            // is not updated in remote translog except in primary to primary recovery.
            if (generation == null) {
                if (closed.get() == false) {
                    return upload(primaryTerm, current.getGeneration() - 1, maxSeqNo);
                } else {
                    return upload(primaryTerm, current.getGeneration(), maxSeqNo);
                }
            } else {
                return upload(primaryTerm, generation, maxSeqNo);
            }
        } catch (TranslogFencedException ex) {
            // The tragic exception is set by upload(); close here, where the resources of the try-with-resources above
            // (notably the read lock) have already been released - closeOnTragicEvent acquires the write lock.
            closeOnTragicEvent(ex);
            throw ex;
        }
    }

    protected boolean upload(long primaryTerm, long generation, long maxSeqNo) throws IOException {
        logger.trace("uploading translog for primary term {} generation {}", primaryTerm, generation);
        try (
            TranslogCheckpointTransferSnapshot transferSnapshotProvider = new TranslogCheckpointTransferSnapshot.Builder(
                primaryTerm,
                generation,
                location,
                readers,
                Translog::getCommitCheckpointFileName,
                config.getNodeId()
            ).build()
        ) {
            Checkpoint checkpoint = current.getLastSyncedCheckpoint();

            // resolve Index-level cryptoMetadata
            CryptoMetadata cryptoMetadata = resolveCryptoMetadata();
            return translogTransferManager.transferSnapshot(
                transferSnapshotProvider,
                new RemoteFsTranslogTransferListener(generation, primaryTerm, maxSeqNo, checkpoint.globalCheckpoint),
                cryptoMetadata
            );
        } catch (TranslogFencedException ex) {
            // Another shard copy owns the fence: this copy must never acknowledge another write. Treat as tragic so
            // the engine fails the shard instead of retrying the upload. The translog is closed by the caller, once
            // the read lock held around this call has been released.
            tragedy.setTragicException(ex);
            throw ex;
        }
    }

    // Visible for testing
    public Set<String> allUploaded() {
        return fileTransferTracker.allUploaded();
    }

    private boolean syncToDisk() throws IOException {
        try (ReleasableLock lock = readLock.acquire()) {
            return current.sync();
        } catch (final Exception ex) {
            closeOnTragicEvent(ex);
            throw ex;
        }
    }

    @Override
    public void sync() throws IOException {
        if (syncToDisk() || syncNeeded()) {
            prepareAndUpload(primaryTermSupplier.getAsLong(), null);
        }
    }

    /**
     * Returns <code>true</code> if an fsync and/or remote transfer is required to ensure durability of the translogs operations or it's metadata.
     */
    public boolean syncNeeded() {
        try (ReleasableLock lock = readLock.acquire()) {
            return current.syncNeeded()
                || (maxRemoteTranslogGenerationUploaded + 1 < this.currentFileGeneration() && current.totalOperations() == 0)
                // The below condition on GCP exists to handle global checkpoint updates during close index.
                // Refer issue - https://github.com/opensearch-project/OpenSearch/issues/15989
                || (current.getLastSyncedCheckpoint().globalCheckpoint > globalCheckpointSynced);
        }
    }

    @Override
    public void close() throws IOException {
        assert Translog.calledFromOutsideOrViaTragedyClose() : shardId
            + "Translog.close method is called from inside Translog, but not via closeOnTragicEvent method";
        try (ReleasableLock lock = writeLock.acquire()) {
            if (closed.compareAndSet(false, true)) {
                try {
                    sync();
                } finally {
                    logger.debug("translog closed");
                    closeFilesIfNoPendingRetentionLocks();
                }
            }
        }
    }

    protected long getMinReferencedGen() throws IOException {
        assert readLock.isHeldByCurrentThread() || writeLock.isHeldByCurrentThread();
        long minReferencedGen = Math.min(
            deletionPolicy.minTranslogGenRequired(readers, current),
            minGenerationForSeqNo(minSeqNoToKeep, current, readers)
        );

        assert minReferencedGen >= getMinFileGeneration() : shardId
            + " deletion policy requires a minReferenceGen of ["
            + minReferencedGen
            + "] but the lowest gen available is ["
            + getMinFileGeneration()
            + "]";
        assert minReferencedGen <= currentFileGeneration() : shardId
            + " deletion policy requires a minReferenceGen of ["
            + minReferencedGen
            + "] which is higher than the current generation ["
            + currentFileGeneration()
            + "]";
        return minReferencedGen;
    }

    protected void setMinSeqNoToKeep(long seqNo) {
        if (seqNo < this.minSeqNoToKeep) {
            throw new IllegalArgumentException(
                shardId + " min seq number required can't go backwards: " + "current [" + this.minSeqNoToKeep + "] new [" + seqNo + "]"
            );
        }
        this.minSeqNoToKeep = seqNo;
    }

    @Override
    public boolean isRemoteStoreFenceSuperseded() throws IOException {
        return translogTransferManager.isFenceSuperseded(primaryTermSupplier.getAsLong());
    }

    @Override
    public void transferFenceOwnership(String targetAllocationId) throws IOException {
        translogTransferManager.transferFenceOwnership(primaryTermSupplier.getAsLong(), targetAllocationId);
    }

    @Override
    public boolean revertFenceOwnership() throws IOException {
        return translogTransferManager.revertFenceOwnership(primaryTermSupplier.getAsLong());
    }

    @Override
    Releasable syncAndDrainForRelocation() throws IOException {
        try {
            if (syncPermit.tryAcquire(SYNC_PERMIT, 1, TimeUnit.MINUTES) == false) {
                throw new TranslogUploadFailedException("Timed out waiting for an in-flight translog upload before relocation");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TranslogUploadFailedException("Interrupted while waiting for an in-flight translog upload before relocation", e);
        }

        boolean drained = false;
        try {
            if (startedPrimarySupplier.getAsBoolean() == false) {
                throw new TranslogUploadFailedException("Cannot upload translog from a shard that is not the started primary");
            }

            final boolean syncedToDisk = syncToDisk();
            if (syncedToDisk || isRelocationUploadNeeded()) {
                if (prepareAndUploadWithPermit(primaryTermSupplier.getAsLong(), null) == false) {
                    throw new TranslogUploadFailedException("Failed to upload pending translog operations before relocation");
                }
            }

            if (pauseSync.compareAndSet(false, true) == false) {
                throw new IllegalStateException("RemoteFsTranslog sync is already paused");
            }
            logger.info("Pending remote translog operations uploaded and further syncs paused for relocation");
            drained = true;
            return Releasables.releaseOnce(() -> {
                boolean wasSyncPaused = pauseSync.getAndSet(false);
                assert wasSyncPaused : "RemoteFsTranslog sync was not paused before re-enabling it";
                assert syncPermit.availablePermits() == 0 : "Available permits is " + syncPermit.availablePermits();
                syncPermit.release(SYNC_PERMIT);
                logger.info("Resumed remote translog sync back on relocation failure");
            });
        } finally {
            if (drained == false) {
                syncPermit.release(SYNC_PERMIT);
            }
        }
    }

    private boolean isRelocationUploadNeeded() {
        try (ReleasableLock ignored = readLock.acquire()) {
            return current.totalOperations() > 0
                || (maxRemoteTranslogGenerationUploaded + 1 < currentFileGeneration())
                || (current.getLastSyncedCheckpoint().globalCheckpoint > globalCheckpointSynced);
        }
    }

    @Override
    protected Releasable drainSync() {
        try {
            if (syncPermit.tryAcquire(SYNC_PERMIT, 1, TimeUnit.MINUTES)) {
                boolean result = pauseSync.compareAndSet(false, true);
                assert result && syncPermit.availablePermits() == 0;
                logger.info("All inflight remote translog syncs finished and further syncs paused");
                return Releasables.releaseOnce(() -> {
                    boolean wasSyncPaused = pauseSync.getAndSet(false);
                    assert wasSyncPaused : "RemoteFsTranslog sync was not paused before re-enabling it";
                    assert syncPermit.availablePermits() == 0 : "Available permits is " + syncPermit.availablePermits();
                    syncPermit.release(SYNC_PERMIT);
                    logger.info("Resumed remote translog sync back on relocation failure");
                });
            } else {
                throw new TimeoutException("Timeout while acquiring all permits");
            }
        } catch (TimeoutException | InterruptedException e) {
            throw new RuntimeException("Failed to acquire all permits", e);
        }
    }

    @Override
    public void trimUnreferencedReaders() throws IOException {
        trimUnreferencedReaders(false);
    }

    protected void trimUnreferencedReaders(boolean onlyTrimLocal) throws IOException {
        // clean up local translog files and updates readers
        super.trimUnreferencedReaders();

        if (onlyTrimLocal) {
            return;
        }

        // This is to ensure that after the permits are acquired during primary relocation, there are no further modification on remote
        // store.
        if (startedPrimarySupplier.getAsBoolean() == false || pauseSync.get()) {
            return;
        }

        // Deleting remote generations mutates state shared with any other live copy of this shard, and is not on the
        // acknowledgement path the fence CAS gates, so it is gated on this copy still owning the fence. A superseded
        // copy collecting garbage can remove files a legitimate owner is still recovering from. See FenceSegmentFlow.tla.
        // Fails CLOSED, unlike the segment publish gate: a wrongly permitted delete is not recoverable, so an
        // unreadable fence skips the cleanup rather than proceeding with it.
        try {
            if (isRemoteStoreFenceSuperseded()) {
                logger.info("Skipping remote translog cleanup: a higher primary term has taken the remote store fence");
                return;
            }
        } catch (IOException e) {
            logger.warn("Could not determine remote store fence ownership; skipping remote translog cleanup", e);
            return;
        }

        // Since remote generation deletion is async, this ensures that only one generation deletion happens at a time.
        // Remote generations involves 2 async operations - 1) Delete translog generation files 2) Delete metadata files
        // We try to acquire 2 permits and if we can not, we return from here itself.
        if (remoteGenerationDeletionPermits.tryAcquire(REMOTE_DELETION_PERMITS) == false) {
            return;
        }

        // cleans up remote translog files not referenced in latest uploaded metadata.
        // This enables us to restore translog from the metadata in case of failover or relocation.
        Set<Long> generationsToDelete = new HashSet<>();
        for (long generation = minRemoteGenReferenced - 1 - indexSettings().getRemoteTranslogExtraKeep(); generation >= 0; generation--) {
            if (fileTransferTracker.uploaded(Translog.getFilename(generation)) == false) {
                break;
            }
            generationsToDelete.add(generation);
        }
        if (generationsToDelete.isEmpty() == false) {
            try {
                deleteRemoteGeneration(generationsToDelete);
            } catch (Exception e) {
                logger.error("Exception in delete generations flow", e);
                // Release permit that is meant for metadata files and return
                remoteGenerationDeletionPermits.release();
                return;
            }
            translogTransferManager.deleteStaleTranslogMetadataFilesAsync(remoteGenerationDeletionPermits::release);
            deleteStaleRemotePrimaryTerms();
        } else {
            remoteGenerationDeletionPermits.release(REMOTE_DELETION_PERMITS);
        }
    }

    /**
     * Deletes remote translog and metadata files asynchronously corresponding to the generations.
     * @param generations generations to be deleted.
     */
    private void deleteRemoteGeneration(Set<Long> generations) {
        translogTransferManager.deleteGenerationAsync(
            primaryTermSupplier.getAsLong(),
            generations,
            remoteGenerationDeletionPermits::release
        );
    }

    /**
     * This method must be called only after there are valid generations to delete in trimUnreferencedReaders as it ensures
     * implicitly that minimum primary term in latest translog metadata in remote store is the current primary term.
     * <br>
     * This will also delete all stale translog metadata files from remote except the latest basis the metadata file comparator.
     */
    private void deleteStaleRemotePrimaryTerms() {
        // The deletion of older translog files in remote store is on best-effort basis, there is a possibility that there
        // are older files that are no longer needed and should be cleaned up. In here, we delete all files that are part
        // of older primary term.
        if (olderPrimaryCleaned.trySet(Boolean.TRUE)) {
            if (readers.isEmpty()) {
                logger.trace("Translog reader list is empty, returning from deleteStaleRemotePrimaryTerms");
                return;
            }
            // First we delete all stale primary terms folders from remote store
            long minimumReferencedPrimaryTerm = readers.stream().map(BaseTranslogReader::getPrimaryTerm).min(Long::compare).get();
            translogTransferManager.deletePrimaryTermsAsync(minimumReferencedPrimaryTerm);
        }
    }

    public static void cleanup(
        Repository repository,
        ShardId shardId,
        ThreadPool threadPool,
        RemoteStorePathStrategy pathStrategy,
        RemoteStoreSettings remoteStoreSettings,
        boolean isTranslogMetadataEnabled,
        boolean isServerSideEncryptionEnabled
    ) throws IOException {
        assert repository instanceof BlobStoreRepository : "repository should be instance of BlobStoreRepository";
        BlobStoreRepository blobStoreRepository = (BlobStoreRepository) repository;
        // We use a dummy stats tracker to ensure the flow doesn't break.
        // TODO: To be revisited as part of https://github.com/opensearch-project/OpenSearch/issues/7567
        RemoteTranslogTransferTracker remoteTranslogTransferTracker = new RemoteTranslogTransferTracker(shardId, 1000);
        FileTransferTracker fileTransferTracker = new FileTransferTracker(shardId, remoteTranslogTransferTracker);
        TranslogTransferManager translogTransferManager = buildTranslogTransferManager(
            blobStoreRepository,
            threadPool,
            shardId,
            fileTransferTracker,
            remoteTranslogTransferTracker,
            pathStrategy,
            remoteStoreSettings,
            isTranslogMetadataEnabled,
            isServerSideEncryptionEnabled
        );
        // clean up all remote translog files
        translogTransferManager.deleteTranslogFiles();
    }

    protected void onDelete() {
        ClusterService.assertClusterOrClusterManagerStateThread();
        // clean up all remote translog files
        translogTransferManager.delete();
    }

    // Visible for testing
    boolean isRemoteGenerationDeletionPermitsAvailable() {
        return remoteGenerationDeletionPermits.availablePermits() == REMOTE_DELETION_PERMITS;
    }

    /**
     * TranslogTransferListener implementation for RemoteFsTranslog
     *
     * @opensearch.internal
     */
    private class RemoteFsTranslogTransferListener implements TranslogTransferListener {

        /**
         * Generation for the translog
         */
        private final long generation;

        /**
         * Primary Term for the translog
         */
        private final long primaryTerm;

        private final long maxSeqNo;

        private final long globalCheckpoint;

        RemoteFsTranslogTransferListener(long generation, long primaryTerm, long maxSeqNo, long globalCheckpoint) {
            this.generation = generation;
            this.primaryTerm = primaryTerm;
            this.maxSeqNo = maxSeqNo;
            this.globalCheckpoint = globalCheckpoint;
        }

        @Override
        public void onUploadComplete(TransferSnapshot transferSnapshot) throws IOException {
            maxRemoteTranslogGenerationUploaded = generation;
            long previousMinRemoteGenReferenced = minRemoteGenReferenced;
            minRemoteGenReferenced = getMinFileGeneration();
            // Update the global checkpoint only if the supplied global checkpoint is greater than it
            // When a new writer is created the
            if (globalCheckpoint > globalCheckpointSynced) {
                globalCheckpointSynced = globalCheckpoint;
            }
            if (previousMinRemoteGenReferenced != minRemoteGenReferenced) {
                onMinRemoteGenReferencedChange();
            }
            logger.debug(
                "Successfully uploaded translog for primary term = {}, generation = {}, maxSeqNo = {}, minRemoteGenReferenced = {}",
                primaryTerm,
                generation,
                maxSeqNo,
                minRemoteGenReferenced
            );
        }

        @Override
        public void onUploadFailed(TransferSnapshot transferSnapshot, Exception ex) throws IOException {
            if (ex instanceof IOException ioException) {
                throw ioException;
            } else {
                throw (RuntimeException) ex;
            }
        }
    }

    protected void onMinRemoteGenReferencedChange() {

    }

    @Override
    public long getMinUnreferencedSeqNoInSegments(long minUnrefCheckpointInLastCommit) {
        return minSeqNoToKeep;
    }

    // Visible for testing
    int availablePermits() {
        return syncPermit.availablePermits();
    }

    /**
     * Checks whether or not the shard should be flushed based on translog files.
     * This checks if number of translog files breaches the threshold count determined by
     * {@code cluster.remote_store.translog.max_readers} setting
     * @return {@code true} if the shard should be flushed
     */
    @Override
    protected boolean shouldFlush() {
        int maxRemoteTlogReaders = translogTransferManager.getMaxRemoteTranslogReadersSettings();
        if (maxRemoteTlogReaders == -1) {
            return false;
        }
        return readers.size() >= maxRemoteTlogReaders;
    }

    private CryptoMetadata resolveCryptoMetadata() {
        IndexMetadata indexMetadata = indexSettings.getIndexMetadata();
        if (indexMetadata == null) {
            return null;
        }
        CryptoMetadata cryptoMetadata = CryptoMetadata.fromIndexSettings(indexMetadata.getSettings());
        return cryptoMetadata;
    }
}
