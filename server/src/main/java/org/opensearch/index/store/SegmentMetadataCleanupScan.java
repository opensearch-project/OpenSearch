/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.opensearch.common.collect.Tuple;
import org.opensearch.index.remote.RemoteStoreUtils;
import org.opensearch.index.store.RemoteSegmentStoreDirectory.MetadataFilenameUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The decisions of {@link RemoteSegmentStoreDirectory#deleteStaleSegments(int)} with no files to keep, made one metadata
 * file at a time in listing order. Keep in sync with:
 * <ul>
 *     <li>{@link RemoteStoreUtils#verifyNoMultipleWriters}: files of one primary term and generation are adjacent once
 *     sorted, so comparing with the previous file is enough. The check always runs, as with the empty pinned-timestamp
 *     cache of a new directory;</li>
 *     <li>{@link RemoteStoreUtils#getPinnedTimestampLockedFiles};</li>
 *     <li>{@link RemoteStoreUtils#filterOutMetadataFilesBasedOnAge};</li>
 *     <li>{@link RemoteSegmentStoreDirectory#getMetadataFilesToFilterActiveSegments}.</li>
 * </ul>
 *
 * @opensearch.internal
 */
final class SegmentMetadataCleanupScan {

    private final boolean pinnedTimestampsEnabled;
    private final long[] pinnedTimestampsDescending;
    private final long maximumAllowedTimestamp;
    private final Set<String> lockedMetadataFiles;
    private final Set<String> filesToKeepSegmentsOf;

    private String lastFile;
    private String lastWriterFile;
    private Tuple<String, String> lastWriter;
    private int nextPinnedTimestamp;
    private long prevMdTimestamp = Long.MAX_VALUE;
    private boolean started;
    private boolean prevLocked;
    private boolean prevStarted;

    /**
     * @param pinnedTimestampsEnabled whether pinned timestamps are enabled
     * @param pinnedTimestamps        the pinned timestamps, including the time of the last successful fetch
     * @param maximumAllowedTimestamp with pinned timestamps on, only files older than this can be deleted
     * @param lockedMetadataFiles     the metadata files locked by lock files
     */
    SegmentMetadataCleanupScan(
        boolean pinnedTimestampsEnabled,
        Set<Long> pinnedTimestamps,
        long maximumAllowedTimestamp,
        Set<String> lockedMetadataFiles
    ) {
        this.pinnedTimestampsEnabled = pinnedTimestampsEnabled;
        this.pinnedTimestampsDescending = pinnedTimestamps.stream().mapToLong(Long::longValue).sorted().toArray();
        reverse(this.pinnedTimestampsDescending);
        this.maximumAllowedTimestamp = maximumAllowedTimestamp;
        this.lockedMetadataFiles = lockedMetadataFiles;
        this.filesToKeepSegmentsOf = new HashSet<>();
    }

    private SegmentMetadataCleanupScan(SegmentMetadataCleanupScan other) {
        this.pinnedTimestampsEnabled = other.pinnedTimestampsEnabled;
        this.pinnedTimestampsDescending = other.pinnedTimestampsDescending;
        this.maximumAllowedTimestamp = other.maximumAllowedTimestamp;
        this.lockedMetadataFiles = other.lockedMetadataFiles;
        this.filesToKeepSegmentsOf = null;
        this.lastFile = other.lastFile;
        this.lastWriterFile = other.lastWriterFile;
        this.lastWriter = other.lastWriter;
        this.nextPinnedTimestamp = other.nextPinnedTimestamp;
        this.prevMdTimestamp = other.prevMdTimestamp;
        this.started = other.started;
        this.prevLocked = other.prevLocked;
        this.prevStarted = other.prevStarted;
    }

    /** A copy that continues after the current file and does not collect files to keep. */
    SegmentMetadataCleanupScan continuation() {
        return new SegmentMetadataCleanupScan(this);
    }

    /**
     * @return true if the next metadata file in listing order is to be deleted
     * @throws IllegalStateException if the files are not sorted, or two nodes wrote the same primary term and generation
     */
    boolean next(String metadataFile) {
        if (lastFile != null && metadataFile.compareTo(lastFile) <= 0) {
            throw new IllegalStateException(
                "Metadata files are not listed in sorted order: [" + metadataFile + "] after [" + lastFile + "]"
            );
        }
        boolean locked = lockedMetadataFiles.contains(metadataFile);
        boolean eligible = true;
        if (pinnedTimestampsEnabled) {
            verifySingleWriter(metadataFile);
            final long mdTimestamp = MetadataFilenameUtils.getTimestamp(metadataFile);
            locked |= isPinned(mdTimestamp);
            eligible = mdTimestamp < maximumAllowedTimestamp;
        }
        final boolean isStart = started == false && eligible;
        started |= eligible;
        if (filesToKeepSegmentsOf != null) {
            if (started && locked == false && lastFile != null && (prevLocked || isStart)) {
                filesToKeepSegmentsOf.add(lastFile);
            }
            if (prevStarted && prevLocked == false && locked) {
                filesToKeepSegmentsOf.add(metadataFile);
            }
        }
        lastFile = metadataFile;
        prevLocked = locked;
        prevStarted = started;
        return eligible && locked == false;
    }

    /** Locked files next to deletable ones, whose segments must be kept. Complete after the last file. */
    Set<String> filesToKeepSegmentsOf() {
        assert filesToKeepSegmentsOf != null : "a continuation does not collect files to keep";
        return filesToKeepSegmentsOf;
    }

    private void verifySingleWriter(String metadataFile) {
        final Tuple<String, String> writer = MetadataFilenameUtils.getNodeIdByPrimaryTermAndGen(metadataFile);
        if (writer == null) {
            return;
        }
        if (lastWriter != null && lastWriter.v1().equals(writer.v1()) && lastWriter.v2().equals(writer.v2()) == false) {
            // same exception as the full-list check
            RemoteStoreUtils.verifyNoMultipleWriters(
                List.of(lastWriterFile, metadataFile),
                MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen
            );
            throw new IllegalStateException("Multiple metadata files from different nodes for " + writer.v1());
        }
        lastWriter = writer;
        lastWriterFile = metadataFile;
    }

    // one step of the loop in RemoteStoreUtils.getPinnedTimestampLockedFiles
    private boolean isPinned(long mdTimestamp) {
        if (nextPinnedTimestamp == pinnedTimestampsDescending.length) {
            return false;
        }
        // We always prefer md file with higher values of prefix like primary term, generation etc.
        if (mdTimestamp > prevMdTimestamp) {
            return false;
        }
        boolean pinned = false;
        while (mdTimestamp <= pinnedTimestampsDescending[nextPinnedTimestamp]
            && prevMdTimestamp > pinnedTimestampsDescending[nextPinnedTimestamp]) {
            pinned = true;
            if (++nextPinnedTimestamp == pinnedTimestampsDescending.length) {
                return true;
            }
        }
        prevMdTimestamp = mdTimestamp;
        return pinned;
    }

    private static void reverse(long[] values) {
        for (int i = 0, j = values.length - 1; i < j; i++, j--) {
            final long value = values[i];
            values[i] = values[j];
            values[j] = value;
        }
    }
}
