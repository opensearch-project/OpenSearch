/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.lucene.index;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.store.Directory;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;

public class ContentPreservingWrapperTests extends OpenSearchTestCase {

    public void testOnlyWrappersThatPreserveTheirDelegateShowTheSegment() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, newIndexWriterConfig())) {
                Document doc = new Document();
                doc.add(new StringField("f", "v", Field.Store.NO));
                writer.addDocument(doc);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReader segment = reader.leaves().get(0).reader();
                assertTrue(ContentPreservingWrapper.showsSegmentContent(segment));

                LeafReader shard = new OpenSearchLeafReader(segment, new ShardId("idx", "_na_", 0));
                assertTrue(ContentPreservingWrapper.showsSegmentContent(shard));

                assertFalse("a wrapper that says nothing", ContentPreservingWrapper.showsSegmentContent(new Plain(shard)));
                assertFalse(
                    "a preserving wrapper over one that says nothing",
                    ContentPreservingWrapper.showsSegmentContent(
                        new OpenSearchLeafReader(new Plain(segment), new ShardId("idx", "_na_", 0))
                    )
                );
                assertFalse("a wrapper that changes content", ContentPreservingWrapper.showsSegmentContent(new Changing(shard)));
            }
        }
    }

    private static class Plain extends FilterLeafReader {
        Plain(LeafReader in) {
            super(in);
        }

        @Override
        public CacheHelper getCoreCacheHelper() {
            return in.getCoreCacheHelper();
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    private static final class Changing extends Plain implements ContentPreservingWrapper {
        Changing(LeafReader in) {
            super(in);
        }

        @Override
        public boolean preservesDelegateContent() {
            return false;
        }
    }
}
