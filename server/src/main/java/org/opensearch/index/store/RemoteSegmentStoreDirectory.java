/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Version;
import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.CheckedFunction;
import org.opensearch.common.Nullable;
import org.opensearch.common.UUIDs;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.annotation.InternalApi;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.ServerSideCopyBlobContainer;
import org.opensearch.common.blobstore.ServerSideCopySource;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.io.VersionedCodecStreamWrapper;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.exec.coord.CatalogSnapshot;
import org.opensearch.index.engine.exec.coord.LuceneVersionConverter;
import org.opensearch.index.remote.RemoteStorePathStrategy;
import org.opensearch.index.remote.RemoteStoreUtils;
import org.opensearch.index.store.lockmanager.FileLockInfo;
import org.opensearch.index.store.lockmanager.RemoteStoreCommitLevelLockManager;
import org.opensearch.index.store.lockmanager.RemoteStoreLockManager;
import org.opensearch.index.store.lockmanager.RemoteStoreMetadataLockManager;
import org.opensearch.index.store.remote.FormatBlobRouter;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadata;
import org.opensearch.index.store.remote.metadata.RemoteSegmentMetadataHandlerFactory;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.indices.replication.checkpoint.ReplicationCheckpoint;
import org.opensearch.node.remotestore.RemoteStorePinnedTimestampService;
import org.opensearch.threadpool.ThreadPool;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * A RemoteDirectory extension for remote segment store. We need to make sure we don't overwrite a segment file once uploaded.
 * In order to prevent segment overwrite which can occur due to two primary nodes for the same shard at the same time,
 * a unique suffix is added to the uploaded segment file. This class keeps track of filename of segments stored
 * in remote segment store vs filename in local filesystem and provides the consistent Directory interface so that
 * caller will be accessing segment files in the same way as {@code FSDirectory}. Apart from storing actual segment files,
 * remote segment store also keeps track of refresh checkpoints as metadata in a separate path which is handled by
 * another instance of {@code RemoteDirectory}.
 *
 * @opensearch.api
 */
@PublicApi(since = "2.3.0")
public final class RemoteSegmentStoreDirectory extends FilterDirectory implements RemoteStoreCommitLevelLockManager {

    /**
     * Each segment file is uploaded with unique suffix.
     * For example, _0.cfe in local filesystem will be uploaded to remote segment store as _0.cfe__gX7bNIIBrs0AUNsR2yEG
     */
    public static final String SEGMENT_NAME_UUID_SEPARATOR = "__";

    /**
     * remoteDataDirectory is used to store segment files at path: cluster_UUID/index_UUID/shardId/segments/data
     */
    private final RemoteDirectory remoteDataDirectory;
    /**
     * remoteMetadataDirectory is used to store metadata files at path: cluster_UUID/index_UUID/shardId/segments/metadata
     */
    private final RemoteDirectory remoteMetadataDirectory;

    private final RemoteStoreLockManager mdLockManager;

    private final Map<Long, String> metadataFilePinnedTimestampMap;

    private final ThreadPool threadPool;

    /**
     Only relevant for remote-store-enabled domains on replica shards
     to store localSegmentFilename -> remoteSegmentFilename mappings
     */
    private final Map<String, String> pendingDownloadMergedSegments;

    /**
     * Keeps track of local segment filename to uploaded filename along with other attributes like checksum.
     * This map acts as a cache layer for uploaded segment filenames which helps avoid calling listAll() each time.
     * It is important to initialize this map on creation of RemoteSegmentStoreDirectory and update it on each upload and delete.
     *
     * <p>IMPORTANT: All mutations to this map must go through the encapsulated APIs
     * ({@link #replaceUploadedSegments}, {@link #addUploadedSegment}, {@link #removeUploadedSegment})
     * to keep the format cache in FormatBlobRouter in sync.
     */
    private Map<String, UploadedSegmentMetadata> segmentsUploadedToRemoteStore;

    /**
     * Format blob router for managing blob key → format reverse lookup cache.
     * Non-null only when remoteDataDirectory is a DataFormatAwareRemoteDirectory.
     * When null, format registration calls are no-ops (single-format index).
     */
    @Nullable
    private final FormatBlobRouter formatBlobRouter;

    private static final VersionedCodecStreamWrapper<RemoteSegmentMetadata> metadataStreamWrapper = new VersionedCodecStreamWrapper<>(
        new RemoteSegmentMetadataHandlerFactory(),
        RemoteSegmentMetadata.VERSION_ONE,
        RemoteSegmentMetadata.CURRENT_VERSION,
        RemoteSegmentMetadata.METADATA_CODEC
    );

    private static final Logger staticLogger = LogManager.getLogger(RemoteSegmentStoreDirectory.class);

    private final Logger logger;

    /**
     * AtomicBoolean that ensures only one staleCommitDeletion activity is scheduled at a time.
     * Visible for testing
     */
    protected final AtomicBoolean canDeleteStaleCommits = new AtomicBoolean(true);

    private final AtomicLong metadataUploadCounter = new AtomicLong(0);

    public static final int METADATA_FILES_TO_FETCH = 10;

    /** Compressed size of the names one pass of {@link #deleteStaleSegmentsOfDeletedIndex} deletes: about three million files. */
    static final long DELETED_INDEX_CLEANUP_PLAN_BYTES = 32L * 1024 * 1024;

    public RemoteSegmentStoreDirectory(
        RemoteDirectory remoteDataDirectory,
        RemoteDirectory remoteMetadataDirectory,
        RemoteStoreLockManager mdLockManager,
        ThreadPool threadPool,
        ShardId shardId
    ) throws IOException {
        this(remoteDataDirectory, remoteMetadataDirectory, mdLockManager, threadPool, shardId, null);
    }

    @InternalApi
    public RemoteSegmentStoreDirectory(
        RemoteDirectory remoteDataDirectory,
        RemoteDirectory remoteMetadataDirectory,
        RemoteStoreLockManager mdLockManager,
        ThreadPool threadPool,
        ShardId shardId,
        @Nullable Map<String, String> pendingDownloadMergedSegments
    ) throws IOException {
        super(remoteDataDirectory);
        this.remoteDataDirectory = remoteDataDirectory;
        this.remoteMetadataDirectory = remoteMetadataDirectory;
        this.mdLockManager = mdLockManager;
        this.threadPool = threadPool;
        this.metadataFilePinnedTimestampMap = new HashMap<>();
        this.logger = Loggers.getLogger(getClass(), shardId);
        this.pendingDownloadMergedSegments = pendingDownloadMergedSegments;
        this.formatBlobRouter = remoteDataDirectory.getFormatBlobRouter().orElse(null);
        init();
    }

    /**
     * Initializes the cache which keeps track of all the segment files uploaded to the remote segment store.
     * As this cache is specific to an instance of RemoteSegmentStoreDirectory, it is possible that cache becomes stale
     * if another instance of RemoteSegmentStoreDirectory is used to upload/delete segment files.
     * It is caller's responsibility to call init() again to ensure that cache is properly updated.
     *
     * @throws IOException if there were any failures in reading the metadata file
     */
    public RemoteSegmentMetadata init() throws IOException {
        logger.debug("Start initialisation of remote segment metadata");
        RemoteSegmentMetadata remoteSegmentMetadata = readLatestMetadataFile();
        if (remoteSegmentMetadata != null) {
            replaceUploadedSegments(remoteSegmentMetadata.getMetadata());
        } else {
            replaceUploadedSegments(Collections.emptyMap());
        }
        logger.debug("Initialisation of remote segment metadata completed");
        return remoteSegmentMetadata;
    }

    /**
     * Initializes the cache to a specific commit which keeps track of all the segment files uploaded to the
     * remote segment store.
     * this is currently used to restore snapshots, where we want to copy segment files from a given commit.
     * TODO: check if we can return read only RemoteSegmentStoreDirectory object from here.
     *
     * @throws IOException if there were any failures in reading the metadata file
     */
    public RemoteSegmentMetadata initializeToSpecificCommit(long primaryTerm, long commitGeneration, String acquirerId) throws IOException {
        String metadataFilePrefix = MetadataFilenameUtils.getMetadataFilePrefixForCommit(primaryTerm, commitGeneration);
        String metadataFile = ((RemoteStoreMetadataLockManager) mdLockManager).fetchLockedMetadataFile(metadataFilePrefix, acquirerId);
        RemoteSegmentMetadata remoteSegmentMetadata = readMetadataFile(metadataFile);
        if (remoteSegmentMetadata != null) {
            replaceUploadedSegments(remoteSegmentMetadata.getMetadata());
        } else {
            replaceUploadedSegments(Collections.emptyMap());
        }
        return remoteSegmentMetadata;
    }

    /**
     * Reads the segment mapping recorded at one specific commit, without changing what this instance considers
     * current.
     *
     * <p>For a caller that needs to address the blobs of a known commit while the shard carries on writing - copying
     * them elsewhere, auditing them - rather than to restore from it. Differs from
     * {@link #initializeToSpecificCommit} in the two respects that make it safe to call on a live shard:
     *
     * <ul>
     *   <li>It does not require the commit's metadata file to be locked, so the caller takes on no lock to acquire
     *       and no obligation to release one.</li>
     *   <li>It does not replace this instance's uploaded-segment map, so reads, uploads and stale-segment deletion
     *       continue against the latest commit as before.</li>
     * </ul>
     *
     * <p>Needed because {@link #getSegmentsUploadedToRemoteStore()} reflects whichever metadata file this instance
     * last initialised to, normally the newest refresh rather than the commit of interest. Using it to resolve an
     * older commit goes wrong twice over: it reports files that commit never contained, and because
     * {@code getNewRemoteSegmentFilename} mints a fresh UUID on every upload, the same Lucene file name can map to a
     * blob uploaded by a different primary. Callers should still compare the returned checksum and length against
     * what they expect of the commit, since this method reports what the metadata file claims and does not verify it
     * against the blobs themselves.
     *
     * @param primaryTerm primary term of the commit
     * @param generation  generation of the commit
     * @return Lucene file name to uploaded blob metadata, as recorded at that commit; unmodifiable
     * @throws NoSuchFileException if no metadata file exists for the commit, which is the normal outcome once the
     *                             commit has aged out of the retention window
     * @throws IllegalStateException if more than one metadata file matches the commit
     * @throws IOException         if the metadata file cannot be read
     */
    public Map<String, UploadedSegmentMetadata> readSegmentsForCommit(long primaryTerm, long generation) throws IOException {
        final String metadataFile = getMetadataFileForCommit(primaryTerm, generation);
        final RemoteSegmentMetadata remoteSegmentMetadata = readMetadataFile(metadataFile);
        if (remoteSegmentMetadata == null) {
            // The file was listed, so it exists; being unreadable as metadata means it is corrupt rather than absent.
            throw new IOException(
                "Metadata file ["
                    + metadataFile
                    + "] for primary term "
                    + primaryTerm
                    + " and generation "
                    + generation
                    + " could not be read as segment metadata"
            );
        }
        return Collections.unmodifiableMap(remoteSegmentMetadata.getMetadata());
    }

    /**
     * Describes this shard's segment data as the source of a provider-side copy, so a caller can have the storage
     * provider copy segments out without their bytes being read through this process.
     *
     * <p>Blob names within the returned source are the {@code uploadedFilename} values reported by
     * {@link #readSegmentsForCommit}, never Lucene file names.
     *
     * @return the copy source, or empty when this shard's segment data cannot act as one. Empty is a normal outcome
     *         meaning "fall back to reading the bytes", and arises when the shard routes blobs per data format, so
     *         there is no single data container, or when the underlying provider has no server-side copy primitive.
     * @throws IllegalStateException if the remote store repository is itself registered as a copy <em>destination</em>,
     *         which is a misconfiguration rather than an absent capability
     */
    public Optional<ServerSideCopySource> asServerSideCopySource() {
        if (remoteDataDirectory.getFormatBlobRouter().isPresent()) {
            return Optional.empty();
        }
        final BlobContainer dataContainer = remoteDataDirectory.getBlobContainer();
        if (dataContainer instanceof ServerSideCopyBlobContainer == false) {
            return Optional.empty();
        }
        return Optional.of(((ServerSideCopyBlobContainer) dataContainer).asCopySource());
    }

    /**
     * Initializes the remote segment metadata to a specific timestamp.
     *
     * @param timestamp The timestamp to initialize the remote segment metadata to.
     * @return The RemoteSegmentMetadata object corresponding to the specified timestamp, or null if no metadata file is found for that timestamp.
     * @throws IOException If an I/O error occurs while reading the metadata file.
     */
    public RemoteSegmentMetadata initializeToSpecificTimestamp(long timestamp) throws IOException {
        List<String> metadataFiles = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.METADATA_PREFIX,
            Integer.MAX_VALUE
        );
        Set<String> lockedMetadataFiles = RemoteStoreUtils.getPinnedTimestampLockedFiles(
            metadataFiles,
            Set.of(timestamp),
            MetadataFilenameUtils::getTimestamp,
            MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen,
            true
        );
        if (lockedMetadataFiles.isEmpty()) {
            return null;
        }
        if (lockedMetadataFiles.size() > 1) {
            throw new IOException(
                "Expected exactly one metadata file matching timestamp: " + timestamp + " but got " + lockedMetadataFiles
            );
        }
        String metadataFile = lockedMetadataFiles.iterator().next();
        RemoteSegmentMetadata remoteSegmentMetadata = readMetadataFile(metadataFile);
        if (remoteSegmentMetadata != null) {
            replaceUploadedSegments(remoteSegmentMetadata.getMetadata());
        } else {
            replaceUploadedSegments(Collections.emptyMap());
        }
        return remoteSegmentMetadata;
    }

    /**
     * Read the latest metadata file to get the list of segments uploaded to the remote segment store.
     * We upload a metadata file per refresh, but it is not unique per refresh. Refresh metadata file is unique for a given commit.
     * The format of refresh metadata filename is: refresh_metadata__PrimaryTerm__Generation__UUID
     * Refresh metadata files keep track of active segments for the shard at the time of refresh.
     * In order to get the list of segment files uploaded to the remote segment store, we need to read the latest metadata file.
     * Each metadata file contains a map where
     * Key is - Segment local filename and
     * Value is - local filename::uploaded filename::checksum
     *
     * @return Map of segment filename to uploaded filename with checksum
     * @throws IOException if there were any failures in reading the metadata file
     */
    public RemoteSegmentMetadata readLatestMetadataFile() throws IOException {
        RemoteSegmentMetadata remoteSegmentMetadata = null;

        List<String> metadataFiles = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.METADATA_PREFIX,
            METADATA_FILES_TO_FETCH
        );

        RemoteStoreUtils.verifyNoMultipleWriters(metadataFiles, MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen);

        if (metadataFiles.isEmpty() == false) {
            String latestMetadataFile = metadataFiles.get(0);
            logger.trace("Reading latest Metadata file {}", latestMetadataFile);
            remoteSegmentMetadata = readMetadataFile(latestMetadataFile);
        } else {
            logger.trace("No metadata file found, this can happen for new index with no data uploaded to remote segment store");
        }

        return remoteSegmentMetadata;
    }

    private RemoteSegmentMetadata readMetadataFile(String metadataFilename) throws IOException {
        try (InputStream inputStream = remoteMetadataDirectory.getBlobStream(metadataFilename)) {
            byte[] metadataBytes = inputStream.readAllBytes();
            return metadataStreamWrapper.readStream(new ByteArrayIndexInput(metadataFilename, metadataBytes));
        }
    }

    /**
     * Reads the latest N segment metadata files from remote store along with filenames.
     *
     * @param count Number of recent metadata files to read (sorted by lexicographic order).
     * @return Map from filename to parsed RemoteSegmentMetadata
     * @throws IOException if reading any metadata file fails
     */
    public Map<String, RemoteSegmentMetadata> readLatestNMetadataFiles(int count) throws IOException {
        Map<String, RemoteSegmentMetadata> metadataMap = new LinkedHashMap<>();

        List<String> metadataFiles = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.METADATA_PREFIX,
            count
        );

        for (String file : metadataFiles) {
            try (InputStream inputStream = remoteMetadataDirectory.getBlobStream(file)) {
                byte[] bytes = inputStream.readAllBytes();
                RemoteSegmentMetadata metadata = metadataStreamWrapper.readStream(new ByteArrayIndexInput(file, bytes));
                metadataMap.put(file, metadata);
            } catch (Exception e) {
                logger.error("Failed to parse segment metadata file", e);
            }
        }

        return metadataMap;
    }

    /**
     * Metadata of a segment that is uploaded to remote segment store.
     *
     * @opensearch.api
     */
    @PublicApi(since = "2.3.0")
    public static class UploadedSegmentMetadata {
        // Visible for testing
        static final String SEPARATOR = "::";

        private final String originalFilename;
        private final String uploadedFilename;
        private final String checksum;
        private final long length;

        /**
         * The Lucene major version that wrote the original segment files.
         * As part of the Lucene version compatibility check, this version information stored in the metadata
         * will be used to skip downloading the segment files unnecessarily
         * if they were written by an incompatible Lucene version.
         */
        private int writtenByMajor;

        UploadedSegmentMetadata(String originalFilename, String uploadedFilename, String checksum, long length) {
            this.originalFilename = originalFilename;
            this.uploadedFilename = uploadedFilename;
            this.checksum = checksum;
            this.length = length;
        }

        @Override
        public String toString() {
            return String.join(
                SEPARATOR,
                originalFilename,
                uploadedFilename,
                checksum,
                String.valueOf(length),
                String.valueOf(writtenByMajor)
            );
        }

        public String getChecksum() {
            return this.checksum;
        }

        public long getLength() {
            return this.length;
        }

        public static UploadedSegmentMetadata fromString(String uploadedFilename) {
            String[] values = uploadedFilename.split(SEPARATOR);
            UploadedSegmentMetadata metadata = new UploadedSegmentMetadata(values[0], values[1], values[2], Long.parseLong(values[3]));
            if (values.length < 5) {
                staticLogger.error("Lucene version is missing for UploadedSegmentMetadata: " + uploadedFilename);
            }

            metadata.setWrittenByMajor(Integer.parseInt(values[4]));

            return metadata;
        }

        public String getOriginalFilename() {
            return originalFilename;
        }

        public String getUploadedFilename() {
            return uploadedFilename;
        }

        public void setWrittenByMajor(int writtenByMajor) {
            if (writtenByMajor <= Version.LATEST.major && writtenByMajor >= Version.MIN_SUPPORTED_MAJOR) {
                this.writtenByMajor = writtenByMajor;
            } else {
                throw new IllegalArgumentException(
                    "Lucene major version supplied ("
                        + writtenByMajor
                        + ") is incorrect. Should be between Version.LATEST ("
                        + Version.LATEST.major
                        + ") and Version.MIN_SUPPORTED_MAJOR ("
                        + Version.MIN_SUPPORTED_MAJOR
                        + ")."
                );
            }
        }
    }

    /**
     * Contains utility methods that provide various parts of metadata filename along with comparator
     * Each metadata filename is of format: PREFIX__PrimaryTerm__Generation__UUID
     */
    public static class MetadataFilenameUtils {
        public static final String SEPARATOR = "__";
        public static final String METADATA_PREFIX = "metadata";

        static String getMetadataFilePrefixForCommit(long primaryTerm, long generation) {
            return String.join(
                SEPARATOR,
                METADATA_PREFIX,
                RemoteStoreUtils.invertLong(primaryTerm),
                RemoteStoreUtils.invertLong(generation)
            );
        }

        // Visible for testing
        public static String getMetadataFilename(
            long primaryTerm,
            long generation,
            long translogGeneration,
            long uploadCounter,
            int metadataVersion,
            String nodeId,
            long creationTimestamp
        ) {
            return String.join(
                SEPARATOR,
                METADATA_PREFIX,
                RemoteStoreUtils.invertLong(primaryTerm),
                RemoteStoreUtils.invertLong(generation),
                RemoteStoreUtils.invertLong(translogGeneration),
                RemoteStoreUtils.invertLong(uploadCounter),
                String.valueOf(Objects.hash(nodeId)),
                RemoteStoreUtils.invertLong(creationTimestamp),
                String.valueOf(metadataVersion)
            );
        }

        public static String getMetadataFilename(
            long primaryTerm,
            long generation,
            long translogGeneration,
            long uploadCounter,
            int metadataVersion,
            String nodeId
        ) {
            return getMetadataFilename(
                primaryTerm,
                generation,
                translogGeneration,
                uploadCounter,
                metadataVersion,
                nodeId,
                System.currentTimeMillis()
            );
        }

        // Visible for testing
        static long getPrimaryTerm(String[] filenameTokens) {
            return RemoteStoreUtils.invertLong(filenameTokens[1]);
        }

        // Visible for testing
        static long getGeneration(String[] filenameTokens) {
            return RemoteStoreUtils.invertLong(filenameTokens[2]);
        }

        public static long getTimestamp(String filename) {
            String[] filenameTokens = filename.split(SEPARATOR);
            return RemoteStoreUtils.invertLong(filenameTokens[filenameTokens.length - 2]);
        }

        public static Tuple<String, String> getNodeIdByPrimaryTermAndGen(String filename) {
            String[] tokens = filename.split(SEPARATOR);
            if (tokens.length < 8) {
                // For versions < 2.11, we don't have node id.
                return null;
            }
            String primaryTermAndGen = String.join(SEPARATOR, tokens[1], tokens[2], tokens[3]);

            String nodeId = tokens[5];
            return new Tuple<>(primaryTermAndGen, nodeId);
        }

    }

    /**
     * Returns list of all the segment files uploaded to remote segment store till the last refresh checkpoint.
     * Any segment file that is uploaded without corresponding metadata file will not be visible as part of listAll().
     * We chose not to return cache entries for listAll as cache can have entries for stale segments as well.
     * Even if we plan to delete stale segments from remote segment store, it will be a periodic operation.
     *
     * @return segment filenames stored in remote segment store
     * @throws IOException if there were any failures in reading the metadata file
     */
    @Override
    public String[] listAll() throws IOException {
        return readLatestMetadataFile().getMetadata().keySet().toArray(new String[0]);
    }

    /**
     * Delete segment file from remote segment store.
     *
     * @param name the name of an existing segment file in local filesystem.
     * @throws IOException if the file exists but could not be deleted.
     */
    @Override
    public void deleteFile(String name) throws IOException {
        String remoteFilename = getExistingRemoteFilename(name);
        if (remoteFilename != null) {
            // Step 1: delete from remote (format cache entry still available for routing)
            remoteDataDirectory.deleteFile(remoteFilename);
            // Step 2: cleanup map + format cache AFTER the remote delete
            removeUploadedSegment(name);
        }
    }

    /**
     * Returns the byte length of a segment file in the remote segment store.
     *
     * @param name the name of an existing segment file in local filesystem.
     * @throws IOException         in case of I/O error
     * @throws NoSuchFileException if the file does not exist in the cache or remote segment store
     */
    @Override
    public long fileLength(String name) throws IOException {
        if (segmentsUploadedToRemoteStore.containsKey(name)) {
            return segmentsUploadedToRemoteStore.get(name).getLength();
        }
        String remoteFilename = getExistingRemoteFilename(name);
        if (remoteFilename != null) {
            return remoteDataDirectory.fileLength(remoteFilename);
        }
        throw new NoSuchFileException(name);
    }

    /**
     * Creates and returns a new instance of {@link RemoteIndexOutput} which will be used to copy files to the remote
     * segment store.
     *
     * @param name the name of the file to create.
     * @throws IOException in case of I/O error
     */
    @Override
    public IndexOutput createOutput(String name, IOContext context) throws IOException {
        return remoteDataDirectory.createOutput(getNewRemoteSegmentFilename(name), context);
    }

    /**
     * Opens a stream for reading an existing file and returns {@link RemoteIndexInput} enclosing the stream.
     *
     * @param name the name of an existing file.
     * @param context desired {@link IOContext} context
     * @throws IOException         in case of I/O error
     * @throws NoSuchFileException if the file does not exist either in cache or remote segment store
     */
    @Override
    public IndexInput openInput(String name, IOContext context) throws IOException {
        String remoteFilename = getExistingRemoteFilename(name);
        long fileLength = fileLength(name);
        if (remoteFilename != null) {
            return remoteDataDirectory.openInput(remoteFilename, fileLength, context);
        } else {
            throw new NoSuchFileException(name);
        }
    }

    /**
     * Opens a stream that downloads an existing file as multiple byte-range parts in parallel while presenting the
     * bytes sequentially, and returns a {@link RemoteIndexInput} enclosing the stream. Intended for bulk transfers
     * of large files by {@link RemoteStoreFileDownloader}; see {@link ParallelPartInputStream}.
     *
     * @param name       the name of an existing file
     * @param fileLength length of the file, as known from the remote segment metadata
     * @param context    desired {@link IOContext} context
     * @param partSize   size of each byte-range part
     * @param executor   executor on which prefetch tasks run
     * @param permits    node-wide budget bounding the number of prefetched parts in flight
     * @throws NoSuchFileException if the file does not exist in the remote segment store
     */
    public IndexInput openParallelInput(
        String name,
        long fileLength,
        IOContext context,
        long partSize,
        Executor executor,
        ParallelDownloadPermits permits
    ) throws IOException {
        String remoteFilename = getExistingRemoteFilename(name);
        if (remoteFilename == null) {
            throw new NoSuchFileException(name);
        }
        return remoteDataDirectory.openParallelInput(remoteFilename, fileLength, context, partSize, executor, permits);
    }

    /**
     * Opens a stream for reading one block from the existing file and returns {@link RemoteIndexInput} enclosing
     * the block stream.
     * @param name the name of an existing file.
     * @param position block start position
     * @param length block length
     * @param context desired {@link IOContext} context
     * @return the {@link RemoteIndexInput} enclosing the block stream
     * @throws IOException in case of I/O error
     * @throws NoSuchFileException if the file does not exist
     */

    public IndexInput openBlockInput(String name, long position, long length, IOContext context) throws IOException {
        String remoteFilename = getExistingRemoteFilename(name);
        long fileLength = fileLength(name);
        if (remoteFilename != null) {
            return remoteDataDirectory.openBlockInput(remoteFilename, position, length, fileLength, context);
        } else {
            throw new NoSuchFileException(name);
        }
    }

    /**
     * Copies a file from the source directory to a remote based on multi-stream upload support.
     * If vendor plugin supports uploading multiple parts in parallel, <code>BlobContainer#writeBlobByStreams</code>
     * will be used, else, the legacy {@link RemoteSegmentStoreDirectory#copyFrom(Directory, String, String, IOContext)}
     * will be called.
     *
     * @param from              The directory for the file to be uploaded
     * @param src               File to be uploaded
     * @param context           IOContext to be used to open IndexInput of file during remote upload
     * @param listener          Listener to handle upload callback events
     * @param lowPriorityUpload Whether this is a low priority upload
     */
    public void copyFrom(Directory from, String src, IOContext context, ActionListener<Void> listener, boolean lowPriorityUpload) {
        copyFrom(from, src, context, listener, lowPriorityUpload, null);
    }

    /**
     * Copies a file from the source directory to a remote based on multi-stream upload support.
     * If vendor plugin supports uploading multiple parts in parallel, <code>BlobContainer#writeBlobByStreams</code>
     * will be used, else, the legacy {@link RemoteSegmentStoreDirectory#copyFrom(Directory, String, String, IOContext)}
     * will be called.
     *
     * @param from              The directory for the file to be uploaded
     * @param src               File to be uploaded
     * @param context           IOContext to be used to open IndexInput of file during remote upload
     * @param listener          Listener to handle upload callback events
     * @param lowPriorityUpload Whether this is a low priority upload
     * @param cryptoMetadata    CryptoMetadata for index-level encryption
     */
    public void copyFrom(
        Directory from,
        String src,
        IOContext context,
        ActionListener<Void> listener,
        boolean lowPriorityUpload,
        CryptoMetadata cryptoMetadata
    ) {
        try {
            final String remoteFileName = getNewRemoteSegmentFilename(src);
            boolean uploaded = false;
            if (src.startsWith(IndexFileNames.SEGMENTS) == false) {
                uploaded = remoteDataDirectory.copyFrom(from, src, remoteFileName, context, () -> {
                    try {
                        postUpload(from, src, remoteFileName, getChecksumOfLocalFile(from, src));
                    } catch (IOException e) {
                        throw new RuntimeException("Exception in segment postUpload for file " + src, e);
                    }
                }, listener, lowPriorityUpload, cryptoMetadata);
            }
            if (uploaded == false) {
                copyFrom(from, src, src, context);
                listener.onResponse(null);
            }
        } catch (Exception e) {
            logger.warn(() -> new ParameterizedMessage("Exception while uploading file {} to the remote segment store", src), e);
            listener.onFailure(e);
        }
    }

    /**
     * This acquires a lock on a given commit by creating a lock file in lock directory using {@code FileLockInfo}
     *
     * @param primaryTerm Primary Term of index at the time of commit.
     * @param generation  Commit Generation
     * @param acquirerId  Lock Acquirer ID which wants to acquire lock on the commit.
     * @throws IOException         will be thrown in case i) listing file failed or ii) Writing the lock file failed.
     * @throws NoSuchFileException when metadata file is not present for given commit point.
     */
    @Override
    public void acquireLock(long primaryTerm, long generation, String acquirerId) throws IOException {
        String metadataFile = getMetadataFileForCommit(primaryTerm, generation);
        mdLockManager.acquire(FileLockInfo.getLockInfoBuilder().withFileToLock(metadataFile).withAcquirerId(acquirerId).build());
    }

    /**
     * Releases a lock which was acquired on given segment commit.
     *
     * @param primaryTerm Primary Term of index at the time of commit.
     * @param generation  Commit Generation
     * @param acquirerId  Acquirer ID for which lock needs to be released.
     * @throws IOException         will be thrown in case i) listing lock files failed or ii) deleting the lock file failed.
     * @throws NoSuchFileException when metadata file is not present for given commit point.
     */
    @Override
    public void releaseLock(long primaryTerm, long generation, String acquirerId) throws IOException {
        String metadataFile = getMetadataFileForCommit(primaryTerm, generation);
        mdLockManager.release(FileLockInfo.getLockInfoBuilder().withFileToLock(metadataFile).withAcquirerId(acquirerId).build());
    }

    /**
     * Checks if a specific commit have any corresponding lock file.
     *
     * @param primaryTerm Primary Term of index at the time of commit.
     * @param generation  Commit Generation
     * @return True if there is at least one lock for given primary term and generation.
     * @throws IOException         will be thrown in case listing lock files failed.
     * @throws NoSuchFileException when metadata file is not present for given commit point.
     */
    @Override
    public Boolean isLockAcquired(long primaryTerm, long generation) throws IOException {
        String metadataFile = getMetadataFileForCommit(primaryTerm, generation);
        return isLockAcquired(metadataFile);
    }

    // Visible for testing
    Boolean isLockAcquired(String metadataFile) throws IOException {
        return mdLockManager.isAcquired(FileLockInfo.getLockInfoBuilder().withFileToLock(metadataFile).build());
    }

    // Visible for testing
    String getMetadataFileForCommit(long primaryTerm, long generation) throws IOException {
        List<String> metadataFiles = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.getMetadataFilePrefixForCommit(primaryTerm, generation),
            1
        );

        if (metadataFiles.isEmpty()) {
            throw new NoSuchFileException(
                "Metadata file is not present for given primary term " + primaryTerm + " and generation " + generation
            );
        }
        if (metadataFiles.size() != 1) {
            throw new IllegalStateException(
                "there should be only one metadata file for given primary term "
                    + primaryTerm
                    + "and generation "
                    + generation
                    + " but found "
                    + metadataFiles.size()
            );
        }
        return metadataFiles.get(0);
    }

    private void postUpload(Directory from, String src, String remoteFilename, String checksum) throws IOException {
        UploadedSegmentMetadata segmentMetadata = new UploadedSegmentMetadata(src, remoteFilename, checksum, from.fileLength(src));
        addUploadedSegment(src, segmentMetadata);
    }

    /**
     * Copies an existing src file from directory from to a non-existent file dest in this directory.
     * Once the segment is uploaded to remote segment store, update the cache accordingly.
     */
    @Override
    public void copyFrom(Directory from, String src, String dest, IOContext context) throws IOException {
        String remoteFilename = getNewRemoteSegmentFilename(dest);
        remoteDataDirectory.copyFrom(from, src, remoteFilename, context);
        postUpload(from, src, remoteFilename, getChecksumOfLocalFile(from, src));
    }

    /**
     * Checks if the file exists in the uploadedSegments cache and the checksum matches.
     * It is important to match the checksum as the same segment filename can be used for different
     * segments due to a concurrency issue.
     *
     * @param localFilename filename of segment stored in local filesystem
     * @param checksum      checksum of the segment file
     * @return true if file exists in cache and checksum matches.
     */
    public boolean containsFile(String localFilename, String checksum) {
        return segmentsUploadedToRemoteStore.containsKey(localFilename)
            && segmentsUploadedToRemoteStore.get(localFilename).checksum.equals(checksum);
    }

    /**
     * Upload metadata file
     *
     * @param segmentFiles         segment files that are part of the shard at the time of the latest refresh
     * @param segmentInfosSnapshot SegmentInfos bytes to store as part of metadata file
     * @param storeDirectory instance of local directory to temporarily create metadata file before upload
     * @param translogGeneration translog generation
     * @param replicationCheckpoint ReplicationCheckpoint of primary shard
     * @param nodeId node id
     * @throws IOException in case of I/O error while uploading the metadata file
     */
    @Deprecated
    public void uploadMetadata(
        Collection<String> segmentFiles,
        SegmentInfos segmentInfosSnapshot,
        Directory storeDirectory,
        long translogGeneration,
        ReplicationCheckpoint replicationCheckpoint,
        String nodeId
    ) throws IOException {
        synchronized (this) {
            String metadataFilename = MetadataFilenameUtils.getMetadataFilename(
                replicationCheckpoint.getPrimaryTerm(),
                segmentInfosSnapshot.getGeneration(),
                translogGeneration,
                metadataUploadCounter.incrementAndGet(),
                RemoteSegmentMetadata.CURRENT_VERSION,
                nodeId
            );
            try {
                try (IndexOutput indexOutput = storeDirectory.createOutput(metadataFilename, IOContext.DEFAULT)) {
                    Map<String, Integer> segmentToLuceneVersion = getSegmentToLuceneVersion(segmentFiles, segmentInfosSnapshot);
                    Map<String, String> uploadedSegments = new HashMap<>();
                    for (String file : segmentFiles) {
                        if (segmentsUploadedToRemoteStore.containsKey(file)) {
                            UploadedSegmentMetadata metadata = segmentsUploadedToRemoteStore.get(file);
                            metadata.setWrittenByMajor(segmentToLuceneVersion.get(metadata.originalFilename));
                            uploadedSegments.put(file, metadata.toString());
                        } else {
                            throw new NoSuchFileException(file);
                        }
                    }

                    ByteBuffersDataOutput byteBuffersIndexOutput = new ByteBuffersDataOutput();
                    segmentInfosSnapshot.write(
                        new ByteBuffersIndexOutput(byteBuffersIndexOutput, "Snapshot of SegmentInfos", "SegmentInfos")
                    );
                    byte[] segmentInfoSnapshotByteArray = byteBuffersIndexOutput.toArrayCopy();

                    metadataStreamWrapper.writeStream(
                        indexOutput,
                        new RemoteSegmentMetadata(
                            RemoteSegmentMetadata.fromMapOfStrings(uploadedSegments),
                            segmentInfoSnapshotByteArray,
                            replicationCheckpoint
                        )
                    );
                }
                storeDirectory.sync(Collections.singleton(metadataFilename));
                remoteMetadataDirectory.copyFrom(storeDirectory, metadataFilename, metadataFilename, IOContext.DEFAULT);
            } finally {
                tryAndDeleteLocalFile(metadataFilename, storeDirectory);
            }
        }
    }

    /**
     * Upload metadata file for a {@link CatalogSnapshot}. The snapshot supplies per-file format
     * versions and the serialized Lucene {@link org.apache.lucene.index.SegmentInfos} bytes
     * polymorphically; DFA snapshots embed the catalog in SegmentInfos userData so replicas
     * can reconstruct it.
     *
     * @param segmentFiles         segment files that are part of the shard at the time of the latest refresh
     * @param catalogSnapshot      CatalogSnapshot containing segment metadata (either SegmentInfos-backed or Composite)
     * @param storeDirectory       instance of local directory to temporarily create metadata file before upload
     * @param translogGeneration   translog generation
     * @param replicationCheckpoint ReplicationCheckpoint of primary shard
     * @param nodeId               node id
     * @throws IOException in case of I/O error while uploading the metadata file
     */
    @ExperimentalApi
    public void uploadMetadata(
        Collection<String> segmentFiles,
        CatalogSnapshot catalogSnapshot,
        Directory storeDirectory,
        long translogGeneration,
        ReplicationCheckpoint replicationCheckpoint,
        String nodeId,
        CheckedFunction<CatalogSnapshot, byte[], IOException> catalogSnapshotToCommitSerializer
    ) throws IOException {
        synchronized (this) {
            String metadataFilename = MetadataFilenameUtils.getMetadataFilename(
                replicationCheckpoint.getPrimaryTerm(),
                catalogSnapshot.getGeneration(),
                translogGeneration,
                metadataUploadCounter.incrementAndGet(),
                RemoteSegmentMetadata.CURRENT_VERSION,
                nodeId
            );
            try {
                try (IndexOutput indexOutput = storeDirectory.createOutput(metadataFilename, IOContext.DEFAULT)) {
                    Map<String, String> uploadedSegments = new HashMap<>();

                    // Polymorphic dispatch — no instanceof checks needed.
                    // Each CatalogSnapshot subclass knows how to resolve Lucene versions for its files.
                    for (String file : segmentFiles) {
                        if (segmentsUploadedToRemoteStore.containsKey(file)) {
                            UploadedSegmentMetadata metadata = segmentsUploadedToRemoteStore.get(file);
                            // DFA: writtenByMajor is best-effort — non-Lucene files collapse
                            // to Lucene.LATEST. Accurate only for pure-Lucene shards.
                            metadata.setWrittenByMajor(
                                LuceneVersionConverter.toLuceneOrLatest(
                                    catalogSnapshot.getFormatVersionForFile(metadata.originalFilename)
                                ).major
                            );
                            uploadedSegments.put(file, metadata.toString());
                        } else {
                            throw new NoSuchFileException(file);
                        }
                    }

                    Objects.requireNonNull(
                        catalogSnapshotToCommitSerializer,
                        "catalogSnapshotToCommitSerializer must be supplied for upload"
                    );
                    final byte[] segmentInfoSnapshotByteArray = catalogSnapshotToCommitSerializer.apply(catalogSnapshot);

                    metadataStreamWrapper.writeStream(
                        indexOutput,
                        new RemoteSegmentMetadata(
                            RemoteSegmentMetadata.fromMapOfStrings(uploadedSegments),
                            segmentInfoSnapshotByteArray,
                            replicationCheckpoint
                        )
                    );
                }
                storeDirectory.sync(Collections.singleton(metadataFilename));
                remoteMetadataDirectory.copyFrom(storeDirectory, metadataFilename, metadataFilename, IOContext.DEFAULT);
            } finally {
                tryAndDeleteLocalFile(metadataFilename, storeDirectory);
            }
        }
    }

    /**
     * Parses the provided SegmentInfos to retrieve a mapping of the provided segment files to
     * the respective Lucene major version that wrote the segments
     *
     * @param segmentFiles         List of segment files for which the Lucene major version is needed
     * @param segmentInfosSnapshot SegmentInfos instance to parse
     * @return Map of the segment file to its Lucene major version
     */
    @Deprecated
    private Map<String, Integer> getSegmentToLuceneVersion(Collection<String> segmentFiles, SegmentInfos segmentInfosSnapshot) {
        Map<String, Integer> segmentToLuceneVersion = new HashMap<>();
        for (SegmentCommitInfo segmentCommitInfo : segmentInfosSnapshot) {
            SegmentInfo info = segmentCommitInfo.info;
            Set<String> segFiles = info.files();
            for (String file : segFiles) {
                segmentToLuceneVersion.put(file, info.getVersion().major);
            }
        }

        for (String file : segmentFiles) {
            if (segmentToLuceneVersion.containsKey(file) == false) {
                if (file.equals(segmentInfosSnapshot.getSegmentsFileName())) {
                    segmentToLuceneVersion.put(file, segmentInfosSnapshot.getCommitLuceneVersion().major);
                } else {
                    // Fallback to the Lucene major version of the respective segment's .si file
                    String segmentInfoFileName = RemoteStoreUtils.getSegmentName(file) + ".si";
                    segmentToLuceneVersion.put(file, segmentToLuceneVersion.get(segmentInfoFileName));
                }
            }
        }

        return segmentToLuceneVersion;
    }

    /**
     * Try to delete file from local store. Fails silently on failures
     *
     * @param filename: name of the file to be deleted
     */
    private void tryAndDeleteLocalFile(String filename, Directory directory) {
        try {
            logger.debug("Deleting file: " + filename);
            directory.deleteFile(filename);
        } catch (NoSuchFileException | FileNotFoundException e) {
            logger.trace("Exception while deleting. Missing file : " + filename, e);
        } catch (IOException e) {
            logger.warn("Exception while deleting: " + filename, e);
        }
    }

    /**
     * Gets the checksum of a local file by delegating to the local directory's
     * format-aware checksum calculation.
     *
     * <ul>
     *   <li>If the local directory is a {@link DataFormatAwareStoreDirectory}, it uses
     *       {@code calculateUploadChecksum()} which routes via the registry.</li>
     *   <li>Otherwise, falls back to Lucene's {@code CodecUtil.retrieveChecksum()} for
     *       backward compatibility with non-composite directories.</li>
     * </ul>
     *
     */
    private String getChecksumOfLocalFile(Directory directory, String file) throws IOException {
        DataFormatAwareStoreDirectory dfasd = DataFormatAwareStoreDirectory.unwrap(directory);
        if (dfasd != null) {
            return dfasd.calculateUploadChecksum(file);
        }
        // Fallback for non-optimized indices (backward compatibility)
        try (IndexInput indexInput = directory.openInput(file, IOContext.READONCE)) {
            return Long.toString(CodecUtil.retrieveChecksum(indexInput));
        }
    }

    public String getExistingRemoteFilename(String localFilename) {
        if (segmentsUploadedToRemoteStore.containsKey(localFilename)) {
            return segmentsUploadedToRemoteStore.get(localFilename).uploadedFilename;
        } else if (isMergedSegmentPendingDownload(localFilename)) {
            return pendingDownloadMergedSegments.get(localFilename);
        }
        return null;
    }

    // ═══════════════════════════════════════════════════════════════
    // Encapsulated map mutation APIs — keep format cache in sync
    // IMPORTANT: All mutations to segmentsUploadedToRemoteStore and
    // pendingDownloadMergedSegments must go through these methods.
    // ═══════════════════════════════════════════════════════════════

    /** Extract format from originalFilename. Returns "lucene" if no format prefix present. */
    private static String extractFormat(String originalFilename) {
        return FileMetadata.parseDataFormat(originalFilename);
    }

    /** Shared helper for single format registration. */
    private void registerFormatForBlob(String blobKey, String originalFilename) {
        if (formatBlobRouter != null) {
            formatBlobRouter.registerBlobFormat(blobKey, extractFormat(originalFilename));
        }
    }

    /** Shared helper for single format unregistration. */
    private void unregisterFormatForBlob(String blobKey) {
        if (formatBlobRouter != null) {
            formatBlobRouter.unregisterBlobFormat(blobKey);
        }
    }

    /**
     * Replace entire uploaded segments map + rebuild format cache.
     * Called by init(), initializeToSpecificCommit(), initializeToSpecificTimestamp().
     */
    private void replaceUploadedSegments(Map<String, UploadedSegmentMetadata> newSegments) {
        this.segmentsUploadedToRemoteStore = new ConcurrentHashMap<>(newSegments);
        syncBlobFormatCache();
    }

    /**
     * Add a segment to uploaded map + register its format in cache.
     * Called by postUpload().
     */
    private void addUploadedSegment(String localFilename, UploadedSegmentMetadata metadata) {
        segmentsUploadedToRemoteStore.put(localFilename, metadata);
        registerFormatForBlob(metadata.getUploadedFilename(), metadata.getOriginalFilename());
    }

    /**
     * Remove a segment from uploaded map + unregister its format from cache.
     * Called by deleteFile(), deleteStaleSegments().
     * IMPORTANT: Call this AFTER the remote delete operation, not before,
     * so that the format cache entry is still available during routing.
     */
    private void removeUploadedSegment(String localFilename) {
        UploadedSegmentMetadata removed = segmentsUploadedToRemoteStore.remove(localFilename);
        if (removed != null) {
            unregisterFormatForBlob(removed.getUploadedFilename());
        }
    }

    /**
     * Rebuild format cache from both segmentsUploadedToRemoteStore and pendingDownloadMergedSegments.
     * Called after bulk replacement of segmentsUploadedToRemoteStore (init paths).
     */
    private void syncBlobFormatCache() {
        if (formatBlobRouter == null) {
            return;
        }
        Map<String, String> blobKeyToFormat = new HashMap<>();
        for (UploadedSegmentMetadata metadata : segmentsUploadedToRemoteStore.values()) {
            blobKeyToFormat.put(metadata.getUploadedFilename(), extractFormat(metadata.getOriginalFilename()));
        }
        if (pendingDownloadMergedSegments != null) {
            for (Map.Entry<String, String> entry : pendingDownloadMergedSegments.entrySet()) {
                blobKeyToFormat.put(entry.getValue(), extractFormat(entry.getKey()));
            }
        }
        formatBlobRouter.replaceBlobFormatCache(blobKeyToFormat);
    }

    private String getNewRemoteSegmentFilename(String localFilename) {
        // Strip format prefix if present before appending UUID.
        // For optimized indices, localFilename may be "format/filename" (e.g., "parquet/_0.pqt").
        // The blob key should be "filename__UUID" (e.g., "_0.pqt__UUID"), not "parquet/_0.pqt__UUID".
        String plainFilename = FileMetadata.parseFile(localFilename);
        return plainFilename + SEGMENT_NAME_UUID_SEPARATOR + UUIDs.base64UUID();
    }

    private String getLocalSegmentFilename(String remoteFilename) {
        return remoteFilename.split(SEGMENT_NAME_UUID_SEPARATOR)[0];
    }

    // Visible for testing
    public Map<String, UploadedSegmentMetadata> getSegmentsUploadedToRemoteStore() {
        return Collections.unmodifiableMap(this.segmentsUploadedToRemoteStore);
    }

    public int getSegmentsUploadedToRemoteStoreSize() {
        return segmentsUploadedToRemoteStore.size();
    }

    /**
     * Returns the blob path for the given data format.
     * If a {@link FormatBlobRouter} is configured, uses format-specific routing
     * (e.g., "basePath/parquet/" for parquet files). Otherwise falls back to the base path.
     *
     * @param format the data format name (e.g., "parquet", "lucene")
     * @return the blob path as a string for the given format
     */
    public String getRemoteBasePath(String format) {
        if (formatBlobRouter != null && format != null && format.isEmpty() == false) {
            return formatBlobRouter.containerFor(format).path().buildAsString();
        }
        return remoteDataDirectory.getBlobContainer().path().buildAsString();
    }

    // Visible for testing
    Set<String> getMetadataFilesToFilterActiveSegments(
        final int lastNMetadataFilesToKeep,
        final List<String> sortedMetadataFiles,
        final Set<String> lockedMetadataFiles
    ) {
        // the idea here is for each deletable md file, we can consider the segments present in non-deletable md file
        // before this and non-deletable md file after this to compute the active segment files.
        // For ex:
        // lastNMetadataFilesToKeep = 3
        // sortedMetadataFiles = [m1, m2, m3, m4, m5, m6(locked), m7(locked), m8(locked), m9(locked), m10]
        // lockedMetadataFiles = m6, m7, m8, m9
        // then the returned set will be (m3, m6, m9)
        final Set<String> metadataFilesToFilterActiveSegments = new HashSet<>();
        for (int idx = lastNMetadataFilesToKeep; idx < sortedMetadataFiles.size(); idx++) {
            if (lockedMetadataFiles.contains(sortedMetadataFiles.get(idx)) == false) {
                String prevMetadata = (idx - 1) >= 0 ? sortedMetadataFiles.get(idx - 1) : null;
                String nextMetadata = (idx + 1) < sortedMetadataFiles.size() ? sortedMetadataFiles.get(idx + 1) : null;

                if (prevMetadata != null && (lockedMetadataFiles.contains(prevMetadata) || idx == lastNMetadataFilesToKeep)) {
                    // if previous metadata of deletable md is locked, add it to md files for active segments.
                    metadataFilesToFilterActiveSegments.add(prevMetadata);
                }
                if (nextMetadata != null && lockedMetadataFiles.contains(nextMetadata)) {
                    // if next metadata of deletable md is locked, add it to md files for active segments.
                    metadataFilesToFilterActiveSegments.add(nextMetadata);
                }
            }
        }
        return metadataFilesToFilterActiveSegments;
    }

    /**
     * Delete stale segment and metadata files
     * One metadata file is kept per commit (refresh updates the same file). To read segments uploaded to remote store,
     * we just need to read the latest metadata file.
     * Assumptions:
     * (1) if a segment file is not present in a md file, it will never be present in any md file created after that, and
     * (2) if (md1, md2, md3) are in sorted order, it is not possible that a segment file will be in md1 and md3 but not in md2.
     * <p>
     * for each deletable md file, segments present in non-deletable md file before this and non-deletable md file
     * after this are sufficient to compute the list of active or non-deletable segment files referenced by a deletable
     * md file
     *
     * @param lastNMetadataFilesToKeep number of metadata files to keep
     * @throws IOException in case of I/O error while reading from / writing to remote segment store
     */
    public void deleteStaleSegments(int lastNMetadataFilesToKeep) throws IOException {
        if (lastNMetadataFilesToKeep == -1) {
            logger.info(
                "Stale segment deletion is disabled if cluster.remote_store.index.segment_metadata.retention.max_count is set to -1"
            );
            return;
        }

        List<String> sortedMetadataFileList = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.METADATA_PREFIX,
            Integer.MAX_VALUE
        );
        if (sortedMetadataFileList.size() <= lastNMetadataFilesToKeep) {
            logger.debug(
                "Number of commits in remote segment store={}, lastNMetadataFilesToKeep={}",
                sortedMetadataFileList.size(),
                lastNMetadataFilesToKeep
            );
            return;
        }

        // Check last fetch status of pinned timestamps. If stale, return.
        if (lastNMetadataFilesToKeep != 0 && RemoteStoreUtils.isPinnedTimestampStateStale()) {
            logger.warn("Skipping remote segment store garbage collection as last fetch of pinned timestamp is stale");
            return;
        }

        Tuple<Long, Set<Long>> pinnedTimestampsState = RemoteStorePinnedTimestampService.getPinnedTimestamps();

        Set<Long> pinnedTimestamps = new HashSet<>(pinnedTimestampsState.v2());
        pinnedTimestamps.add(pinnedTimestampsState.v1());
        Set<String> implicitLockedFiles = RemoteStoreUtils.getPinnedTimestampLockedFiles(
            sortedMetadataFileList,
            pinnedTimestamps,
            metadataFilePinnedTimestampMap,
            MetadataFilenameUtils::getTimestamp,
            MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen
        );
        final Set<String> allLockFiles = new HashSet<>(implicitLockedFiles);

        try {
            allLockFiles.addAll(
                ((RemoteStoreMetadataLockManager) mdLockManager).fetchLockedMetadataFiles(MetadataFilenameUtils.METADATA_PREFIX)
            );
        } catch (Exception e) {
            logger.error("Exception while fetching segment metadata lock files, skipping deleteStaleSegments", e);
            return;
        }

        List<String> metadataFilesEligibleToDelete = new ArrayList<>(
            sortedMetadataFileList.subList(lastNMetadataFilesToKeep, sortedMetadataFileList.size())
        );

        // Along with last N files, we need to keep files since last successful run of scheduler
        long lastSuccessfulFetchOfPinnedTimestamps = pinnedTimestampsState.v1();
        metadataFilesEligibleToDelete = RemoteStoreUtils.filterOutMetadataFilesBasedOnAge(
            metadataFilesEligibleToDelete,
            MetadataFilenameUtils::getTimestamp,
            lastSuccessfulFetchOfPinnedTimestamps
        );

        if (metadataFilesEligibleToDelete.isEmpty()) {
            logger.debug("No metadata files are eligible to be deleted based on lastNMetadataFilesToKeep and age");
            return;
        }

        List<String> metadataFilesToBeDeleted = metadataFilesEligibleToDelete.stream()
            .filter(metadataFile -> allLockFiles.contains(metadataFile) == false)
            .collect(Collectors.toList());

        logger.debug(
            "metadataFilesEligibleToDelete={} metadataFilesToBeDeleted={}",
            metadataFilesEligibleToDelete,
            metadataFilesToBeDeleted
        );

        Map<String, UploadedSegmentMetadata> activeSegmentFilesMetadataMap = new HashMap<>();
        Set<String> activeSegmentRemoteFilenames = new HashSet<>();

        final Set<String> metadataFilesToFilterActiveSegments = getMetadataFilesToFilterActiveSegments(
            sortedMetadataFileList.indexOf(metadataFilesEligibleToDelete.get(0)),
            sortedMetadataFileList,
            allLockFiles
        );

        for (String metadataFile : metadataFilesToFilterActiveSegments) {
            Map<String, UploadedSegmentMetadata> segmentMetadataMap = readMetadataFile(metadataFile).getMetadata();
            activeSegmentFilesMetadataMap.putAll(segmentMetadataMap);
            activeSegmentRemoteFilenames.addAll(
                segmentMetadataMap.values().stream().map(metadata -> metadata.uploadedFilename).collect(Collectors.toSet())
            );
        }
        Set<String> deletedSegmentFiles = new HashSet<>();
        for (String metadataFile : metadataFilesToBeDeleted) {
            Map<String, UploadedSegmentMetadata> staleSegmentFilesMetadataMap = readMetadataFile(metadataFile).getMetadata();
            Set<String> staleSegmentRemoteFilenames = staleSegmentFilesMetadataMap.values()
                .stream()
                .map(metadata -> metadata.uploadedFilename)
                .collect(Collectors.toSet());

            // Collect all files to delete for this metadata file
            List<String> filesToDelete = staleSegmentRemoteFilenames.stream()
                .filter(file -> activeSegmentRemoteFilenames.contains(file) == false)
                .filter(file -> deletedSegmentFiles.contains(file) == false)
                .collect(Collectors.toList());

            AtomicBoolean deletionSuccessful = new AtomicBoolean(true);
            try {
                // Batch delete all stale segment files
                remoteDataDirectory.deleteFiles(filesToDelete);
                deletedSegmentFiles.addAll(filesToDelete);

                // Update cache after successful batch deletion
                for (String file : filesToDelete) {
                    if (!activeSegmentFilesMetadataMap.containsKey(getLocalSegmentFilename(file))) {
                        removeUploadedSegment(getLocalSegmentFilename(file));
                    }
                }
            } catch (IOException e) {
                deletionSuccessful.set(false);
                logger.warn(
                    () -> new ParameterizedMessage(
                        "Exception while deleting segment files corresponding to metadata file {}. Deletion will be re-tried",
                        metadataFile
                    ),
                    e
                );
            }
            if (deletionSuccessful.get()) {
                logger.debug("Deleting stale metadata file {} from remote segment store", metadataFile);
                remoteMetadataDirectory.deleteFile(metadataFile);
            }
        }
        logger.debug("deletedSegmentFiles={}", deletedSegmentFiles);
    }

    /**
     * Deletes what {@code deleteStaleSegments(0)} deletes, but reads the listing page by page, decides each file with
     * {@link SegmentMetadataCleanupScan} and keeps only the compressed names to delete. Nothing is deleted before the whole
     * listing is checked. Past {@code planBytesLimit}, later passes list after the last planned name. Each pass reads the locks
     * again before deleting; a new lock, or a pass that deletes nothing, stops the cleanup.
     *
     * @return false, without listing anything, if the metadata files cannot be listed page by page
     */
    boolean deleteStaleSegmentsOfDeletedIndex(long planBytesLimit) throws IOException {
        Map<String, UploadedSegmentMetadata> activeSegmentFilesMetadataMap = null;
        Set<String> activeSegmentRemoteFilenames = null;
        Continuation continuation = null;
        long filesToDelete = 0;
        long planned = 0;
        int passes = 0;
        int deletedMetadataFiles = 0;
        while (true) {
            final CleanupPass pass = new CleanupPass(continuation, planBytesLimit);
            try (CompressedNameList plan = pass.plan) {
                final boolean listed = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrderByPage(
                    MetadataFilenameUtils.METADATA_PREFIX,
                    pass.startAfter,
                    pass::consume
                );
                if (listed == false) {
                    if (continuation == null) {
                        return false;
                    }
                    break;
                }
                passes++;
                if (continuation == null) {
                    filesToDelete = pass.deletable;
                }
                if (pass.scan == null || plan.size() == 0) {
                    break;
                }
                if (lockFilesUnchanged(pass.lockedMetadataFiles) == false) {
                    break;
                }
                if (activeSegmentRemoteFilenames == null) {
                    activeSegmentFilesMetadataMap = new HashMap<>();
                    activeSegmentRemoteFilenames = new HashSet<>();
                    for (String metadataFile : pass.scan.filesToKeepSegmentsOf()) {
                        Map<String, UploadedSegmentMetadata> segmentMetadataMap = readMetadataFile(metadataFile).getMetadata();
                        activeSegmentFilesMetadataMap.putAll(segmentMetadataMap);
                        activeSegmentRemoteFilenames.addAll(
                            segmentMetadataMap.values().stream().map(metadata -> metadata.uploadedFilename).collect(Collectors.toSet())
                        );
                    }
                }
                final int deleted = deletePlannedMetadataFiles(plan, activeSegmentFilesMetadataMap, activeSegmentRemoteFilenames);
                deletedMetadataFiles += deleted;
                planned += plan.size();
                if (pass.continuation == null || planned >= filesToDelete) {
                    break;
                }
                if (deleted == 0) {
                    logger.warn("Remote segment cleanup deleted none of {} planned metadata files, stopping", plan.size());
                    break;
                }
                continuation = pass.continuation;
            }
        }
        if (passes > 1) {
            logger.info("Remote segment cleanup of a deleted index deleted {} metadata files in {} passes", deletedMetadataFiles, passes);
        } else {
            logger.debug("Remote segment cleanup of a deleted index deleted {} metadata files", deletedMetadataFiles);
        }
        return true;
    }

    /** The scan state right after the last planned file of a pass, for the next pass. */
    private record Continuation(SegmentMetadataCleanupScan scan, Set<String> lockedMetadataFiles, String lastPlannedFile) {
    }

    /** One listing. The first pass reads the locks at the first file and lists to the end; a later pass stops once its plan is full. */
    private final class CleanupPass {
        private final long planBytesLimit;
        private final String startAfter;
        private final CompressedNameList plan = new CompressedNameList();
        private SegmentMetadataCleanupScan scan;
        private Set<String> lockedMetadataFiles;
        private Continuation continuation;
        private long deletable;

        private CleanupPass(@Nullable Continuation previous, long planBytesLimit) {
            this.planBytesLimit = planBytesLimit;
            if (previous == null) {
                this.startAfter = null;
            } else {
                this.startAfter = previous.lastPlannedFile();
                this.scan = previous.scan();
                this.lockedMetadataFiles = previous.lockedMetadataFiles();
            }
        }

        private boolean consume(List<String> page) throws IOException {
            if (page.isEmpty()) {
                return true;
            }
            if (scan == null) {
                try {
                    lockedMetadataFiles = fetchLockedMetadataFiles();
                } catch (Exception e) {
                    logger.error("Exception while fetching segment metadata lock files, skipping deleteStaleSegments", e);
                    return false;
                }
                scan = newCleanupScan(lockedMetadataFiles);
            }
            for (String metadataFile : page) {
                if (startAfter != null && metadataFile.compareTo(startAfter) <= 0) {
                    continue;
                }
                if (scan.next(metadataFile) == false) {
                    continue;
                }
                deletable++;
                if (continuation != null) {
                    continue;
                }
                plan.add(metadataFile);
                if (plan.compressedSizeInBytes() >= planBytesLimit) {
                    continuation = new Continuation(scan.continuation(), lockedMetadataFiles, metadataFile);
                    if (startAfter != null) {
                        return false;
                    }
                }
            }
            return true;
        }
    }

    /** The plan was made with the locks read when the listing started; a lock added since must stop the deletion. */
    private boolean lockFilesUnchanged(Set<String> lockedMetadataFiles) {
        final Set<String> lockedNow;
        try {
            lockedNow = fetchLockedMetadataFiles();
        } catch (Exception e) {
            logger.error("Exception while fetching segment metadata lock files, skipping deleteStaleSegments", e);
            return false;
        }
        if (lockedMetadataFiles.containsAll(lockedNow) == false) {
            final Set<String> added = new HashSet<>(lockedNow);
            added.removeAll(lockedMetadataFiles);
            logger.warn(
                "Segment metadata lock files {} were added during remote segment cleanup, skipping deletion until the next cleanup",
                added
            );
            return false;
        }
        return true;
    }

    private SegmentMetadataCleanupScan newCleanupScan(Set<String> lockedMetadataFiles) {
        Tuple<Long, Set<Long>> pinnedTimestampsState = RemoteStorePinnedTimestampService.getPinnedTimestamps();
        Set<Long> pinnedTimestamps = new HashSet<>(pinnedTimestampsState.v2());
        pinnedTimestamps.add(pinnedTimestampsState.v1());
        long maximumAllowedTimestamp = pinnedTimestampsState.v1() - (2 * RemoteStoreSettings.getPinnedTimestampsLookbackInterval()
            .getMillis());
        return new SegmentMetadataCleanupScan(
            RemoteStoreSettings.isPinnedTimestampsEnabled(),
            pinnedTimestamps,
            maximumAllowedTimestamp,
            lockedMetadataFiles
        );
    }

    private Set<String> fetchLockedMetadataFiles() throws IOException {
        return ((RemoteStoreMetadataLockManager) mdLockManager).fetchLockedMetadataFiles(MetadataFilenameUtils.METADATA_PREFIX);
    }

    /**
     * The delete loop of {@link #deleteStaleSegments(int)}, skipping only the segments of the last deleted file instead of all deleted
     * so far: a segment is in consecutive metadata files, so the same deletes are sent, and a repeated delete is harmless.
     * Returns the number of metadata files deleted.
     */
    private int deletePlannedMetadataFiles(
        CompressedNameList plan,
        Map<String, UploadedSegmentMetadata> activeSegmentFilesMetadataMap,
        Set<String> activeSegmentRemoteFilenames
    ) throws IOException {
        int deleted = 0;
        Set<String> previousFileSegments = Collections.emptySet();
        try (CompressedNameList.Reader reader = plan.reader()) {
            String next;
            while ((next = reader.next()) != null) {
                final String metadataFile = next;
                Map<String, UploadedSegmentMetadata> staleSegmentFilesMetadataMap = readMetadataFile(metadataFile).getMetadata();
                Set<String> staleSegmentRemoteFilenames = staleSegmentFilesMetadataMap.values()
                    .stream()
                    .map(metadata -> metadata.uploadedFilename)
                    .collect(Collectors.toSet());
                final Set<String> skip = previousFileSegments;
                List<String> filesToDelete = staleSegmentRemoteFilenames.stream()
                    .filter(file -> activeSegmentRemoteFilenames.contains(file) == false)
                    .filter(file -> skip.contains(file) == false)
                    .collect(Collectors.toList());
                try {
                    remoteDataDirectory.deleteFiles(filesToDelete);
                } catch (IOException e) {
                    logger.warn(
                        () -> new ParameterizedMessage(
                            "Exception while deleting segment files corresponding to metadata file {}. Deletion will be re-tried",
                            metadataFile
                        ),
                        e
                    );
                    continue;
                }
                for (String file : filesToDelete) {
                    if (!activeSegmentFilesMetadataMap.containsKey(getLocalSegmentFilename(file))) {
                        removeUploadedSegment(getLocalSegmentFilename(file));
                    }
                }
                logger.debug("Deleting stale metadata file {} from remote segment store", metadataFile);
                remoteMetadataDirectory.deleteFile(metadataFile);
                previousFileSegments = staleSegmentRemoteFilenames;
                deleted++;
            }
        }
        return deleted;
    }

    public void deleteStaleSegmentsAsync(int lastNMetadataFilesToKeep) {
        deleteStaleSegmentsAsync(lastNMetadataFilesToKeep, ActionListener.wrap(r -> {}, e -> {}));
    }

    /**
     * Delete stale segment and metadata files asynchronously.
     * This method calls {@link RemoteSegmentStoreDirectory#deleteStaleSegments(int)} in an async manner.
     *
     * @param lastNMetadataFilesToKeep number of metadata files to keep
     */
    public void deleteStaleSegmentsAsync(int lastNMetadataFilesToKeep, ActionListener<Void> listener) {
        if (canDeleteStaleCommits.compareAndSet(true, false)) {
            try {
                threadPool.executor(ThreadPool.Names.REMOTE_PURGE).execute(() -> {
                    try {
                        deleteStaleSegments(lastNMetadataFilesToKeep);
                        listener.onResponse(null);
                    } catch (Exception e) {
                        logger.error(
                            "Exception while deleting stale commits from remote segment store, will retry delete post next commit",
                            e
                        );
                        listener.onFailure(e);
                    } finally {
                        canDeleteStaleCommits.set(true);
                    }
                });
            } catch (Exception e) {
                logger.error("Exception occurred while scheduling deleteStaleCommits", e);
                canDeleteStaleCommits.set(true);
                listener.onFailure(e);
            }
        }
    }

    /**
     * Backward-compatible 6-arg overload preserved for the 2.3.0 {@code @PublicApi} contract.
     * Delegates to the 7-arg variant with a {@code null} {@link IndexMetadata} — equivalent to
     * the prior behaviour for callers that don't need data-format-aware routing.
     *
     * @deprecated Use the 7-arg variant that accepts {@link IndexMetadata} so that DFA-enabled
     *             indices route to {@link org.opensearch.index.store.remote.DataFormatAwareRemoteDirectory}
     *             during cleanup. This overload remains for backward compatibility but does not
     *             enumerate per-format files (e.g., {@code parquet/}) and may leak them on cleanup
     *             of DFA indices.
     */
    @Deprecated
    public static void remoteDirectoryCleanup(
        RemoteSegmentStoreDirectoryFactory remoteDirectoryFactory,
        String remoteStoreRepoForIndex,
        String indexUUID,
        ShardId shardId,
        RemoteStorePathStrategy pathStrategy,
        boolean forceClean
    ) {
        remoteDirectoryCleanup(remoteDirectoryFactory, remoteStoreRepoForIndex, indexUUID, shardId, pathStrategy, forceClean, null);
    }

    public static void remoteDirectoryCleanup(
        RemoteSegmentStoreDirectoryFactory remoteDirectoryFactory,
        String remoteStoreRepoForIndex,
        String indexUUID,
        ShardId shardId,
        RemoteStorePathStrategy pathStrategy,
        boolean forceClean,
        IndexMetadata indexMetadata
    ) {
        try {
            IndexSettings indexSettings = indexMetadata != null ? new IndexSettings(indexMetadata, Settings.EMPTY) : null;
            RemoteSegmentStoreDirectory remoteSegmentStoreDirectory = (RemoteSegmentStoreDirectory) remoteDirectoryFactory.newDirectory(
                remoteStoreRepoForIndex,
                indexUUID,
                shardId,
                pathStrategy,
                null,    // indexFixedPrefix
                false,   // isServerSideEncryptionEnabled
                false,   // isWarmIndex
                indexSettings
            );
            if (forceClean) {
                remoteSegmentStoreDirectory.delete();
            } else {
                if (RemoteStoreSettings.isSnapshotCleanupPagedListingEnabled() == false
                    || remoteSegmentStoreDirectory.deleteStaleSegmentsOfDeletedIndex(DELETED_INDEX_CLEANUP_PLAN_BYTES) == false) {
                    remoteSegmentStoreDirectory.deleteStaleSegments(0);
                }
                remoteSegmentStoreDirectory.deleteIfEmpty();
            }
        } catch (Exception e) {
            staticLogger.error("Exception occurred while deleting directory", e);
        }
    }

    /*
    Tries to delete shard level directory if it is empty
    Return true if it deleted it successfully
     */
    private boolean deleteIfEmpty() throws IOException {
        Collection<String> metadataFiles = remoteMetadataDirectory.listFilesByPrefixInLexicographicOrder(
            MetadataFilenameUtils.METADATA_PREFIX,
            1
        );
        if (metadataFiles.size() != 0) {
            logger.info("Remote directory still has files, not deleting the path");
            return false;
        }
        return delete();
    }

    public boolean delete() {
        try {
            remoteDataDirectory.delete();
            remoteMetadataDirectory.delete();
            mdLockManager.delete();
        } catch (Exception e) {
            logger.error("Exception occurred while deleting directory", e);
            return false;
        }
        return true;
    }

    @Override
    public void close() throws IOException {
        deleteStaleSegmentsAsync(0, ActionListener.wrap(r -> deleteIfEmpty(), e -> logger.error("Failed to cleanup remote directory")));
    }

    /**
     * [REPLICA SHARD] Marks merged segments that are pending download from the remote store.
     * We mark segments as pending-download after receiving a MergedSegmentCheckpoint from the primary shard.
     *
     * @param localToRemoteFilenames Map of local filenames to their corresponding remote filenames
     */
    public void markMergedSegmentsPendingDownload(Map<String, String> localToRemoteFilenames) {
        pendingDownloadMergedSegments.putAll(localToRemoteFilenames);
        // Register format for each pending segment in the format cache
        for (Map.Entry<String, String> entry : localToRemoteFilenames.entrySet()) {
            registerFormatForBlob(entry.getValue(), entry.getKey());
        }
    }

    /**
     * [REPLICA SHARD] Removes segments from the pending download list after they have been downloaded.
     *
     * @param localFilenames Set of local filenames to remove from pending downloads
     */
    public void unmarkMergedSegmentsPendingDownload(Set<String> localFilenames) {
        for (String localFilename : localFilenames) {
            String remoteFilename = pendingDownloadMergedSegments.remove(localFilename);
            if (remoteFilename != null) {
                unregisterFormatForBlob(remoteFilename);
            }
        }
    }

    /**
     * [REPLICA SHARD] Checks if a segment is a merged segment in pending-download state.
     *
     * @param localFilename Local filename to check
     * @return true if segment is pending download, false otherwise
     */
    public boolean isMergedSegmentPendingDownload(String localFilename) {
        return pendingDownloadMergedSegments != null && pendingDownloadMergedSegments.containsKey(localFilename);
    }
}
