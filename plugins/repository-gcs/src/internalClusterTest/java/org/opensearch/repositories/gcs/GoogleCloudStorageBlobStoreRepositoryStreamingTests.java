/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.gcs;

import org.opensearch.common.settings.Settings;
import org.opensearch.plugins.Plugin;

import java.util.Collection;
import java.util.Collections;

/**
 * Runs the repository tests with resumable uploads streamed through {@link com.google.api.client.googleapis.media.MediaHttpUploader}.
 */
public class GoogleCloudStorageBlobStoreRepositoryStreamingTests extends GoogleCloudStorageBlobStoreRepositoryTests {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Collections.singletonList(StreamingGoogleCloudStoragePlugin.class);
    }

    public static class StreamingGoogleCloudStoragePlugin extends TestGoogleCloudStoragePlugin {

        public StreamingGoogleCloudStoragePlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected boolean isStreamingResumableUploadEnabled() {
            return true;
        }
    }
}
