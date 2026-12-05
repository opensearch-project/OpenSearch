/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.repositories.gcs;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.util.SecurityUtils;
import com.google.api.services.storage.StorageScopes;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.opensearch.common.collect.MapBuilder;
import org.opensearch.common.crypto.FipsApprovedOnlyMode;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.settings.SecureString;
import org.opensearch.secure_sm.AccessController;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Authenticator;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Enumeration;
import java.util.Map;
import java.util.Set;

import static java.util.Collections.emptyMap;

public class GoogleCloudStorageService {

    private static final Logger logger = LogManager.getLogger(GoogleCloudStorageService.class);

    private volatile Map<String, GoogleCloudStorageClientSettings> clientSettings = emptyMap();

    /**
     * Dictionary of client instances. Client instances are built lazily from the
     * latest settings. Each repository has its own client instance identified by
     * the repository name.
     */
    private volatile Map<String, Storage> clientCache = emptyMap();

    final private GoogleApplicationDefaultCredentials googleApplicationDefaultCredentials;

    public GoogleCloudStorageService() {
        this.googleApplicationDefaultCredentials = new GoogleApplicationDefaultCredentials();
    }

    public GoogleCloudStorageService(GoogleApplicationDefaultCredentials googleApplicationDefaultCredentials) {
        this.googleApplicationDefaultCredentials = googleApplicationDefaultCredentials;
    }

    /**
     * Refreshes the client settings and clears the client cache. Subsequent calls to
     * {@code GoogleCloudStorageService#client} will return new clients constructed
     * using the parameter settings.
     *
     * @param clientsSettings the new settings used for building clients for subsequent requests
     */
    public synchronized void refreshAndClearCache(Map<String, GoogleCloudStorageClientSettings> clientsSettings) {
        this.clientCache = emptyMap();
        this.clientSettings = MapBuilder.newMapBuilder(clientsSettings).immutableMap();
    }

    /**
     * Attempts to retrieve a client from the cache. If the client does not exist it
     * will be created from the latest settings and will populate the cache. The
     * returned instance should not be cached by the calling code. Instead, for each
     * use, the (possibly updated) instance should be requested by calling this
     * method.
     *
     * @param clientName name of the client settings used to create the client
     * @param repositoryName name of the repository that would use the client
     * @param stats the stats collector used to gather information about the underlying SKD API calls.
     * @return a cached client storage instance that can be used to manage objects
     *         (blobs)
     */
    public Storage client(final String clientName, final String repositoryName, final GoogleCloudStorageOperationsStats stats)
        throws IOException {
        {
            final Storage storage = clientCache.get(repositoryName);
            if (storage != null) {
                return storage;
            }
        }
        synchronized (this) {
            final Storage existing = clientCache.get(repositoryName);

            if (existing != null) {
                return existing;
            }

            final GoogleCloudStorageClientSettings settings = clientSettings.get(clientName);

            if (settings == null) {
                throw new IllegalArgumentException(
                    "Unknown client name ["
                        + clientName
                        + "]. Existing client configs: "
                        + Strings.collectionToDelimitedString(clientSettings.keySet(), ",")
                );
            }

            logger.debug(
                () -> new ParameterizedMessage("creating GCS client with client_name [{}], endpoint [{}]", clientName, settings.endpoint())
            );
            final Storage storage = createClient(settings, stats);
            clientCache = MapBuilder.newMapBuilder(clientCache).put(repositoryName, storage).immutableMap();
            return storage;
        }
    }

    synchronized void closeRepositoryClient(String repositoryName) {
        clientCache = MapBuilder.newMapBuilder(clientCache).remove(repositoryName).immutableMap();
    }

    /**
     * Creates a client that can be used to manage Google Cloud Storage objects. The client is thread-safe.
     *
     * @param clientSettings client settings to use, including secure settings
     * @param stats the stats collector to use by the underlying SDK
     * @return a new client storage instance that can be used to manage objects
     *         (blobs)
     */
    private Storage createClient(GoogleCloudStorageClientSettings clientSettings, GoogleCloudStorageOperationsStats stats)
        throws IOException {
        final HttpTransport httpTransport = createHttpTransport(clientSettings);

        final GoogleCloudStorageHttpStatsCollector httpStatsCollector = new GoogleCloudStorageHttpStatsCollector(stats);

        final HttpTransportOptions httpTransportOptions = new HttpTransportOptions(
            HttpTransportOptions.newBuilder()
                .setConnectTimeout(toTimeout(clientSettings.connectTimeout()))
                .setReadTimeout(toTimeout(clientSettings.readTimeout()))
                .setHttpTransportFactory(() -> httpTransport)
        ) {

            @Override
            public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> serviceOptions) {
                HttpRequestInitializer requestInitializer = super.getHttpRequestInitializer(serviceOptions);

                return (httpRequest) -> {
                    if (requestInitializer != null) requestInitializer.initialize(httpRequest);

                    httpRequest.setResponseInterceptor(httpStatsCollector);
                };
            }
        };

        final StorageOptions storageOptions = createStorageOptions(clientSettings, httpTransportOptions);
        return storageOptions.getService();
    }

    private HttpTransport createHttpTransport(final GoogleCloudStorageClientSettings clientSettings) throws IOException {
        return AccessController.doPrivilegedChecked(() -> {
            try {
                final NetHttpTransport.Builder builder = new NetHttpTransport.Builder();
                final TruststoreSettings truststoreSettings = clientSettings.truststoreSettings();
                builder.trustCertificates(loadTrustStore(truststoreSettings));

                final ProxySettings proxySettings = clientSettings.proxySettings();
                if (proxySettings != ProxySettings.NO_PROXY_SETTINGS) {
                    if (proxySettings.authenticated()) {
                        Authenticator.setDefault(new Authenticator() {
                            @Override
                            protected PasswordAuthentication getPasswordAuthentication() {
                                return new PasswordAuthentication(proxySettings.username(), proxySettings.password().toCharArray());
                            }
                        });
                    }
                    builder.setProxy(new Proxy(proxySettings.type(), proxySettings.socketAddress()));
                }
                return builder.build();
            } catch (GeneralSecurityException e) {
                throw new IOException("Failed to configure HTTP transport security", e);
            } catch (IOException e) {
                throw e;
            } catch (Exception e) {
                throw new IOException(e);
            }
        });
    }

    private KeyStore loadTrustStore(TruststoreSettings truststoreSettings) throws GeneralSecurityException, IOException {
        KeyStore certTrustStore;
        if (truststoreSettings.isConfigured()) {
            final var truststorePath = truststoreSettings.path();
            final var truststoreType = truststoreSettings.type();
            final SecureString truststorePassword = truststoreSettings.password();
            certTrustStore = KeyStore.getInstance(truststoreType);
            try (var trustStoreStream = Files.newInputStream(truststorePath)) {
                SecurityUtils.loadKeyStore(certTrustStore, trustStoreStream, truststorePassword.toString());
            }
            logger.debug("Loaded custom truststore from path: {} with type: {}", truststorePath, truststoreType);
        } else if (FipsApprovedOnlyMode.isActive()) {
            // FIPS mode is active: create FIPS-compliant (BCFKS) truststore with Google default certs
            certTrustStore = createFipsCompliantGoogleTrustStore();
            logger.debug("Using FIPS-compliant Google default certificate trust store");
        } else {
            // requires java.lang.RuntimePermission "setFactory"
            // Pin the TLS trust certificates.
            certTrustStore = GoogleUtils.getCertificateTrustStore();
            logger.debug("Using Google default certificate trust store");
        }
        return certTrustStore;
    }

    StorageOptions createStorageOptions(
        final GoogleCloudStorageClientSettings clientSettings,
        final HttpTransportOptions httpTransportOptions
    ) {
        final StorageOptions.Builder storageOptionsBuilder = StorageOptions.newBuilder()
            .setTransportOptions(httpTransportOptions)
            .setHeaderProvider(() -> {
                final MapBuilder<String, String> mapBuilder = MapBuilder.newMapBuilder();
                if (Strings.hasLength(clientSettings.applicationName())) {
                    mapBuilder.put("user-agent", clientSettings.applicationName());
                }
                return mapBuilder.immutableMap();
            })
            .setStorageRetryStrategy(new GoogleShouldRetryStorageStrategy());
        if (Strings.hasLength(clientSettings.endpoint())) {
            storageOptionsBuilder.setHost(clientSettings.endpoint());
        }
        // The Project ID must be set before credentials are applied. If it is null,
        // the GCS client will use the default Project ID from the credentials
        // or the GOOGLE_CLOUD_PROJECT environment variable.
        storageOptionsBuilder.setProjectId(clientSettings.projectId());
        if (clientSettings.credential() == null) {
            logger.info("\"Application Default Credentials\" will be in use");
            final GoogleCredentials credentials = googleApplicationDefaultCredentials.get();
            if (credentials != null) {
                storageOptionsBuilder.setCredentials(credentials);
            }
        } else {
            try {
                final HttpTransport outh2HttpTransport = createHttpTransport(clientSettings);
                ServiceAccountCredentials serviceAccountCredentials = AccessController.doPrivilegedChecked(() -> {
                    final ServiceAccountCredentials credentials = ServiceAccountCredentials.fromStream(
                        new ByteArrayInputStream(clientSettings.credential()),
                        () -> outh2HttpTransport
                    );
                    if (credentials.createScopedRequired()) {
                        return (ServiceAccountCredentials) credentials.createScoped(Set.of(StorageScopes.DEVSTORAGE_FULL_CONTROL));
                    }
                    return credentials;
                });
                // override token server URI
                final URI tokenServerUri = clientSettings.tokenUri();
                if (Strings.hasLength(tokenServerUri.toString())) {
                    // Rebuild the service account credentials in order to use a custom Token url.
                    // This is mostly used for testing purpose.
                    serviceAccountCredentials = serviceAccountCredentials.toBuilder().setTokenServerUri(tokenServerUri).build();
                }
                storageOptionsBuilder.setCredentials(serviceAccountCredentials);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return AccessController.doPrivileged(storageOptionsBuilder::build);
    }

    /**
     * Converts timeout values from the settings to a timeout value for the Google
     * Cloud SDK
     **/
    static Integer toTimeout(final TimeValue timeout) {
        // Null or zero in settings means the default timeout
        if (timeout == null || TimeValue.ZERO.equals(timeout)) {
            // negative value means using the default value
            return -1;
        }
        // -1 means infinite timeout
        if (TimeValue.MINUS_ONE.equals(timeout)) {
            // 0 is the infinite timeout expected by Google Cloud SDK
            return 0;
        }
        return Math.toIntExact(timeout.getMillis());
    }

    private KeyStore createFipsCompliantGoogleTrustStore() throws GeneralSecurityException, IOException {
        // Use BCFKS KeyStore type which is required for FIPS mode
        KeyStore trustStore = KeyStore.getInstance("BCFKS", "BCFIPS");
        // Initialize empty BCFKS trust store
        trustStore.load(null, null);

        // Load Google's built-in default trust store
        KeyStore googleDefaultStore = GoogleUtils.getCertificateTrustStore();
        Enumeration<String> aliases = googleDefaultStore.aliases();

        // Copy all certificate entries into the FIPS-compliant BCFKS trust store
        while (aliases.hasMoreElements()) {
            String alias = aliases.nextElement();
            if (googleDefaultStore.isCertificateEntry(alias)) {
                trustStore.setCertificateEntry(alias, googleDefaultStore.getCertificate(alias));
            }
        }

        return trustStore;
    }
}
