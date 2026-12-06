/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.remote.RemoteStoreUtils;
import org.opensearch.index.store.RemoteSegmentStoreDirectory.MetadataFilenameUtils;
import org.opensearch.index.store.lockmanager.RemoteStoreMetadataLockManager;
import org.opensearch.indices.RemoteStoreSettings;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.opensearch.indices.RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED;
import static org.opensearch.indices.RemoteStoreSettings.CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_LOOKBACK_INTERVAL;
import static org.mockito.Mockito.mock;

public class SegmentMetadataCleanupScanTests extends OpenSearchTestCase {

    private static final long NOW = 1_800_000_000_000L;

    @After
    public void resetRemoteStoreSettings() {
        setPinnedTimestamps(false, TimeValue.timeValueMinutes(1));
    }

    /** Same exception, same files to delete in the same order, and same files to keep as the full-list code. */
    public void testSameDecisionsAsFullList() throws IOException {
        final RemoteSegmentStoreDirectory directory = newRemoteSegmentStoreDirectory();
        for (int iteration = 0; iteration < 2000; iteration++) {
            final Case c = randomCase();
            assertSameDecisions(directory, c);
        }
    }

    /** A scan continued after any planned file decides the rest of the listing as the uninterrupted scan does. */
    public void testContinuationDecidesLikeUninterruptedScan() {
        for (int iteration = 0; iteration < 1000; iteration++) {
            final Case c = randomCase();
            setPinnedTimestamps(c.pinned, c.lookback);
            final List<Boolean> uninterrupted = new ArrayList<>();
            final SegmentMetadataCleanupScan scan = c.newScan();
            try {
                for (String file : c.files) {
                    uninterrupted.add(scan.next(file));
                }
            } catch (IllegalStateException e) {
                continue;
            }
            final List<Integer> planned = new ArrayList<>();
            for (int i = 0; i < uninterrupted.size(); i++) {
                if (uninterrupted.get(i)) {
                    planned.add(i);
                }
            }
            if (planned.isEmpty()) {
                continue;
            }
            final int stop = randomFrom(planned);
            final SegmentMetadataCleanupScan first = c.newScan();
            for (int i = 0; i <= stop; i++) {
                assertEquals(uninterrupted.get(i), first.next(c.files.get(i)));
            }
            final SegmentMetadataCleanupScan continuation = first.continuation();
            for (int i = stop + 1; i < c.files.size(); i++) {
                assertEquals("file " + i + " of " + c, uninterrupted.get(i), continuation.next(c.files.get(i)));
            }
        }
    }

    /** A file exactly as old as the cutoff is kept, as by {@link RemoteStoreUtils#filterOutMetadataFilesBasedOnAge}. */
    public void testAgeCutoffMatchesFullList() {
        final TimeValue lookback = TimeValue.timeValueMinutes(randomIntBetween(1, 5));
        setPinnedTimestamps(true, lookback);
        final long lastFetch = NOW;
        final long cutoff = lastFetch - 2 * lookback.getMillis();
        final List<String> files = new ArrayList<>();
        for (long timestamp : new long[] { cutoff + 1, cutoff, cutoff - 1 }) {
            files.add(MetadataFilenameUtils.getMetadataFilename(1, timestamp, 1, 1, 1, "node-1", timestamp));
        }
        Collections.sort(files);
        final List<String> expected = RemoteStoreUtils.filterOutMetadataFilesBasedOnAge(
            files,
            MetadataFilenameUtils::getTimestamp,
            lastFetch
        );
        // no pin can lock these files
        final SegmentMetadataCleanupScan scan = new SegmentMetadataCleanupScan(true, Set.of(0L), cutoff, Set.of());
        final List<String> toDelete = new ArrayList<>();
        for (String file : files) {
            if (scan.next(file)) {
                toDelete.add(file);
            }
        }
        assertEquals(1, expected.size());
        assertEquals(expected, toDelete);
    }

    public void testRejectsFilesOutOfOrder() {
        final String newer = MetadataFilenameUtils.getMetadataFilename(1, 2, 1, 2, 1, "node-1", NOW);
        final String older = MetadataFilenameUtils.getMetadataFilename(1, 1, 1, 1, 1, "node-1", NOW - 1000);
        final SegmentMetadataCleanupScan scan = new SegmentMetadataCleanupScan(false, Set.of(NOW), 0, Set.of());
        scan.next(older);
        expectThrows(IllegalStateException.class, () -> scan.next(newer));
        final SegmentMetadataCleanupScan duplicate = new SegmentMetadataCleanupScan(false, Set.of(NOW), 0, Set.of());
        duplicate.next(newer);
        expectThrows(IllegalStateException.class, () -> duplicate.next(newer));
    }

    /** A conflict between two pages: the first file of a page and the last file of the previous one. */
    public void testDetectsWriterConflictBetweenConsecutiveFiles() {
        final String a = MetadataFilenameUtils.getMetadataFilename(5, 999, 34, 9, 1, "node-A", NOW - 450_000);
        final String b = MetadataFilenameUtils.getMetadataFilename(5, 999, 34, 5, 1, "node-B", NOW - 500_000);
        assertTrue(a.compareTo(b) < 0);
        final SegmentMetadataCleanupScan scan = new SegmentMetadataCleanupScan(true, Set.of(NOW), NOW, Set.of());
        scan.next(a);
        final IllegalStateException e = expectThrows(IllegalStateException.class, () -> scan.next(b));
        final IllegalStateException expected = expectThrows(
            IllegalStateException.class,
            () -> RemoteStoreUtils.verifyNoMultipleWriters(List.of(a, b), MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen)
        );
        assertEquals(expected.getMessage(), e.getMessage());
    }

    private void assertSameDecisions(RemoteSegmentStoreDirectory directory, Case c) {
        setPinnedTimestamps(c.pinned, c.lookback);
        // today's code, as in deleteStaleSegments(0); keep in step with that method
        List<String> expectedToDelete = null;
        Set<String> expectedToKeep = null;
        IllegalStateException expectedFailure = null;
        try {
            final List<String> list = new ArrayList<>(c.files);
            final Set<String> allLocks = new HashSet<>(
                RemoteStoreUtils.getPinnedTimestampLockedFiles(
                    list,
                    c.pinnedTimestamps,
                    // an empty cache, as in the new directory that remoteDirectoryCleanup creates
                    new HashMap<>(),
                    MetadataFilenameUtils::getTimestamp,
                    MetadataFilenameUtils::getNodeIdByPrimaryTermAndGen
                )
            );
            allLocks.addAll(c.locks);
            final List<String> eligible = RemoteStoreUtils.filterOutMetadataFilesBasedOnAge(
                list,
                MetadataFilenameUtils::getTimestamp,
                c.lastFetch
            );
            expectedToDelete = new ArrayList<>();
            expectedToKeep = new HashSet<>();
            if (eligible.isEmpty() == false) {
                for (String file : eligible) {
                    if (allLocks.contains(file) == false) {
                        expectedToDelete.add(file);
                    }
                }
                expectedToKeep = directory.getMetadataFilesToFilterActiveSegments(list.indexOf(eligible.get(0)), list, allLocks);
            }
        } catch (IllegalStateException e) {
            expectedFailure = e;
        }

        final SegmentMetadataCleanupScan scan = c.newScan();
        final List<String> toDelete = new ArrayList<>();
        IllegalStateException failure = null;
        try {
            for (String file : c.files) {
                if (scan.next(file)) {
                    toDelete.add(file);
                }
            }
        } catch (IllegalStateException e) {
            failure = e;
        }
        if (expectedFailure != null) {
            assertNotNull("expected [" + expectedFailure.getMessage() + "] for " + c, failure);
            assertEquals(expectedFailure.getMessage(), failure.getMessage());
            return;
        }
        assertNull("unexpected failure for " + c, failure);
        assertEquals(c.toString(), expectedToDelete, toDelete);
        assertEquals(c.toString(), expectedToKeep, scan.filesToKeepSegmentsOf());
    }

    private static RemoteSegmentStoreDirectory newRemoteSegmentStoreDirectory() throws IOException {
        return new RemoteSegmentStoreDirectory(
            mock(RemoteDirectory.class),
            mock(RemoteDirectory.class),
            mock(RemoteStoreMetadataLockManager.class),
            mock(ThreadPool.class),
            new ShardId("index", "uuid", 0)
        );
    }

    private static void setPinnedTimestamps(boolean enabled, TimeValue lookback) {
        new RemoteStoreSettings(
            Settings.builder()
                .put(CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_ENABLED.getKey(), enabled)
                .put(CLUSTER_REMOTE_STORE_PINNED_TIMESTAMP_LOOKBACK_INTERVAL.getKey(), lookback)
                .build(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    /** A random listing: one writer per primary term, sometimes a second writer, old-format names, skewed timestamps. */
    private static Case randomCase() {
        final boolean pinned = randomBoolean();
        final TimeValue lookback = TimeValue.timeValueMinutes(randomIntBetween(1, 5));
        final int count = randomIntBetween(0, 60);
        final List<String> files = new ArrayList<>();
        long term = randomIntBetween(1, 3);
        long generation = randomIntBetween(1, 100);
        long translogGeneration = randomIntBetween(1, 100);
        long timestamp = NOW - randomLongBetween(0, 3_600_000);
        final boolean allowConflicts = rarely();
        for (int i = 0; i < count; i++) {
            // later files have higher generations and later timestamps
            timestamp += randomFrom(0L, 1_000L, 30_000L, 120_000L);
            if (rarely()) {
                term++;
            }
            if (randomBoolean()) {
                generation++;
            }
            if (randomBoolean()) {
                translogGeneration++;
            }
            final long fileTimestamp = rarely() ? timestamp + randomLongBetween(-600_000, 600_000) : timestamp;
            final String node = allowConflicts && rarely() ? "node-other" : "node-" + term;
            if (rarely()) {
                // name before node ids were added (fewer tokens)
                files.add(
                    String.join(
                        "__",
                        MetadataFilenameUtils.METADATA_PREFIX,
                        RemoteStoreUtils.invertLong(term),
                        RemoteStoreUtils.invertLong(generation),
                        RemoteStoreUtils.invertLong(translogGeneration),
                        RemoteStoreUtils.invertLong(i),
                        RemoteStoreUtils.invertLong(Math.max(0, fileTimestamp)),
                        "1"
                    )
                );
            } else {
                files.add(MetadataFilenameUtils.getMetadataFilename(term, generation, translogGeneration, i, 1, node, fileTimestamp));
            }
        }
        Collections.sort(files);
        final long lastFetch = randomFrom(NOW, NOW - 300_000L, -1L, NOW - randomLongBetween(0, 3_600_000));
        final Set<Long> pinnedTimestamps = new HashSet<>();
        pinnedTimestamps.add(lastFetch);
        final int pins = randomIntBetween(0, 4);
        for (int i = 0; i < pins; i++) {
            pinnedTimestamps.add(
                files.isEmpty() || randomBoolean()
                    ? NOW - randomLongBetween(0, 7_200_000)
                    : MetadataFilenameUtils.getTimestamp(randomFrom(files)) + randomFrom(0L, 1L, 10L)
            );
        }
        final Set<String> locks = new HashSet<>();
        for (String file : files) {
            if (rarely()) {
                locks.add(file);
            }
        }
        if (randomBoolean()) {
            // a lock naming a file that is not in the listing
            locks.add(MetadataFilenameUtils.getMetadataFilename(99, 99, 99, 99, 1, "node-gone", NOW));
        }
        return new Case(pinned, lookback, files, lastFetch, pinnedTimestamps, locks);
    }

    private record Case(boolean pinned, TimeValue lookback, List<String> files, long lastFetch, Set<Long> pinnedTimestamps, Set<
        String> locks) {
        SegmentMetadataCleanupScan newScan() {
            return new SegmentMetadataCleanupScan(pinned, pinnedTimestamps, lastFetch - 2 * lookback.getMillis(), locks);
        }
    }
}
