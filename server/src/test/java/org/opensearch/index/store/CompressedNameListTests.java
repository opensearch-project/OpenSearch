/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.opensearch.common.UUIDs;
import org.opensearch.index.store.RemoteSegmentStoreDirectory.MetadataFilenameUtils;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class CompressedNameListTests extends OpenSearchTestCase {

    public void testEmpty() throws IOException {
        try (CompressedNameList names = new CompressedNameList(); CompressedNameList.Reader reader = names.reader()) {
            assertEquals(0, names.size());
            assertNull(reader.next());
        }
    }

    public void testReadsBackNamesInOrder() throws IOException {
        final List<String> expected = new ArrayList<>();
        final int count = randomIntBetween(1, 20_000);
        for (int i = 0; i < count; i++) {
            expected.add(randomBoolean() ? randomUnicodeOfLengthBetween(0, 300) : randomAlphaOfLengthBetween(1, 200));
        }
        try (CompressedNameList names = new CompressedNameList()) {
            for (String name : expected) {
                names.add(name);
            }
            assertEquals(count, names.size());
            for (int pass = 0; pass < 2; pass++) {
                try (CompressedNameList.Reader reader = names.reader()) {
                    final List<String> actual = new ArrayList<>();
                    for (String name = reader.next(); name != null; name = reader.next()) {
                        actual.add(name);
                    }
                    assertEquals(expected, actual);
                }
            }
            expectThrows(AssertionError.class, () -> names.add("late"));
        }
    }

    public void testSortedMetadataFileNamesCompress() throws IOException {
        final int count = 100_000;
        long generation = 1_000_000;
        // node ids are 22-character base64 UUIDs
        final String nodeId = UUIDs.base64UUID();
        try (CompressedNameList names = new CompressedNameList()) {
            for (int i = count; i > 0; i--) {
                generation += randomIntBetween(0, 1);
                names.add(MetadataFilenameUtils.getMetadataFilename(3, generation, 7, i, 1, nodeId, 1_800_000_000_000L - i * 1000L));
            }
            final long compressed = names.compressedSizeInBytes();
            assertTrue("compressed " + compressed + " bytes", compressed > 0 && compressed < 16L * count);
        }
    }
}
