/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.lucene.index;

import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.opensearch.common.annotation.ExperimentalApi;

/**
 * A leaf reader wrapper that says whether it shows the indexed content of its delegate unchanged.
 * <p>
 * A wrapper can keep its delegate's {@link LeafReader#getCoreCacheHelper()} and still hide fields, documents or values.
 * A cache keyed on the segment core then holds values that depend on which wrapper computed them. Such a cache reads
 * {@link #showsSegmentContent(LeafReader)} first, which is true only when every wrapper of the reader implements this
 * interface and returns true.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public interface ContentPreservingWrapper {

    /**
     * Returns whether this wrapper shows the live documents, fields, terms, postings, norms, doc values and points of its
     * delegate unchanged. Stored fields do not count.
     *
     * @return true when the indexed content is the delegate's
     */
    boolean preservesDelegateContent();

    /**
     * Returns whether a leaf reader shows the indexed content of its segment unchanged: every {@link FilterLeafReader}
     * layer preserves its delegate's content and the innermost reader is a {@link CodecReader}.
     *
     * @param reader the leaf reader a search reads through
     * @return true when values computed through the reader hold for every reader of the same segment core
     */
    static boolean showsSegmentContent(LeafReader reader) {
        LeafReader current = reader;
        while (current instanceof FilterLeafReader filter) {
            if (!(current instanceof ContentPreservingWrapper wrapper) || wrapper.preservesDelegateContent() == false) {
                return false;
            }
            current = filter.getDelegate();
        }
        return current instanceof CodecReader;
    }
}
