/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories;

import org.opensearch.common.blobstore.BlobStore;

/** Provides cluster-state and routing metadata access to a repository using the node's shared request budgets. */
public final class RemoteStateBlobStores {
    private RemoteStateBlobStores() {}

    /** Gets the rate-limited view for remote metadata operations. */
    public static BlobStore forMetadata(RepositoriesService service, BlobStore store) {
        return service.rateLimitRemoteStateBlobStore(store);
    }
}
