/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.remote;

import org.opensearch.core.common.bytes.BytesReference;

import java.io.IOException;

/** An immutable metadata fragment whose serialized bytes and object name can be reused after repository throttling. */
public interface ReplayableRemoteMetadata {
    /** Serializes the fragment and assigns its object name once for the upload. */
    BytesReference serializeForUpload() throws IOException;
}
