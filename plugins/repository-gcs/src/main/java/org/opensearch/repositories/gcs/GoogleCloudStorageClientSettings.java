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
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.util.SecurityUtils;
import com.google.api.services.storage.StorageScopes;
import com.google.auth.oauth2.ServiceAccountCredentials;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.crypto.FipsApprovedOnlyMode;
import org.opensearch.common.settings.SecureSetting;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.settings.SecureString;
import org.opensearch.secure_sm.AccessController;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.Authenticator;
import java.net.InetAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import static org.opensearch.common.settings.Setting.timeSetting;

/**
 * Container for Google Cloud Storage clients settings.
 * @param credential the credentials used by the client to connect to the Storage endpoint.
 * @param endpoint the Storage endpoint URL the client should talk to. Null value sets the default.
 * @param projectId the Google project ID overriding the default way to infer it. Null value sets the default.
 * @param connectTimeout the timeout to establish a connection
 * @param readTimeout the timeout to read data from an established connection
 * @param applicationName the Storage client application name
 * @param httpTransport the GCS SDK HTTP transport implementation. This is used to configure the HTTP client used by the GCS SDK.
 */
public record GoogleCloudStorageClientSettings(ServiceAccountCredentials credential, String endpoint, String projectId,
    TimeValue connectTimeout, TimeValue readTimeout, String applicationName, HttpTransport httpTransport) {

    private final static class ProxyAuthenticator extends Authenticator {
        private final ProxySettings proxySettings;

        private final String proxyHostName;

        @SuppressForbidden(reason = "The java.net.InetSocketAddress#getHostName() here calls only during load and reload of teh plugin")
        private ProxyAuthenticator(final ProxySettings proxySettings) {
            this.proxySettings = proxySettings;
            this.proxyHostName = proxySettings.host().getHostName();
        }

        @Override
        protected PasswordAuthentication getPasswordAuthentication() {
            if (getRequestorType() == RequestorType.PROXY
                && proxyHostName.equalsIgnoreCase(getRequestingHost())
                && getRequestingPort() == proxySettings.port()) {
                return new PasswordAuthentication(proxySettings.username(), proxySettings.password());
            }
            return null;
        }
    }

    private static final String PREFIX = "gcs.client.";

    /** A JSON Service Account file loaded from secure settings. */
    static final Setting.AffixSetting<InputStream> CREDENTIALS_FILE_SETTING = Setting.affixKeySetting(
        PREFIX,
        "credentials_file",
        key -> SecureSetting.secureFile(key, null)
    );

    /** An override for the Storage endpoint to connect to. */
    static final Setting.AffixSetting<String> ENDPOINT_SETTING = Setting.affixKeySetting(
        PREFIX,
        "endpoint",
        key -> Setting.simpleString(key, Setting.Property.NodeScope)
    );

    /** An override for the Google Project ID. */
    static final Setting.AffixSetting<String> PROJECT_ID_SETTING = Setting.affixKeySetting(
        PREFIX,
        "project_id",
        key -> Setting.simpleString(key, Setting.Property.NodeScope)
    );

    /** An override for the Token Server URI in the oauth flow. */
    static final Setting.AffixSetting<URI> TOKEN_URI_SETTING = Setting.affixKeySetting(
        PREFIX,
        "token_uri",
        key -> new Setting<>(key, "", URI::create, Setting.Property.NodeScope)
    );

    /**
     * The timeout to establish a connection. A value of {@code -1} corresponds to an infinite timeout. A value of {@code 0}
     * corresponds to the default timeout of the Google Cloud Storage Java Library.
     */
    static final Setting.AffixSetting<TimeValue> CONNECT_TIMEOUT_SETTING = Setting.affixKeySetting(
        PREFIX,
        "connect_timeout",
        key -> timeSetting(key, TimeValue.ZERO, TimeValue.MINUS_ONE, Setting.Property.NodeScope)
    );

    /**
     * The timeout to read data from an established connection. A value of {@code -1} corresponds to an infinite timeout. A value of
     * {@code 0} corresponds to the default timeout of the Google Cloud Storage Java Library.
     */
    static final Setting.AffixSetting<TimeValue> READ_TIMEOUT_SETTING = Setting.affixKeySetting(
        PREFIX,
        "read_timeout",
        key -> timeSetting(key, TimeValue.ZERO, TimeValue.MINUS_ONE, Setting.Property.NodeScope)
    );

    /** Name used by the client when it uses the Google Cloud JSON API. */
    static final Setting.AffixSetting<String> APPLICATION_NAME_SETTING = Setting.affixKeySetting(
        PREFIX,
        "application_name",
        key -> new Setting<>(key, "repository-gcs", Function.identity(), Setting.Property.NodeScope, Setting.Property.Deprecated)
    );

    /** Proxy type */
    static final Setting.AffixSetting<Proxy.Type> PROXY_TYPE_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.type",
        (key) -> new Setting<Proxy.Type>(
            key,
            Proxy.Type.DIRECT.name(),
            s -> Proxy.Type.valueOf(s.toUpperCase(Locale.ROOT)),
            Setting.Property.NodeScope
        )
    );

    /** The host of a proxy to connect */
    static final Setting.AffixSetting<String> PROXY_HOST_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.host",
        key -> Setting.simpleString(key, Setting.Property.NodeScope),
        () -> PROXY_TYPE_SETTING
    );

    /** The port of a proxy to connect */
    static final Setting.AffixSetting<Integer> PROXY_PORT_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.port",
        key -> Setting.intSetting(key, 0, 0, (1 << 16) - 1, Setting.Property.NodeScope)
    );

    /** The username of a proxy to connect */
    static final Setting.AffixSetting<SecureString> PROXY_USERNAME_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.username",
        key -> SecureSetting.secureString(key, null)
    );

    /** The password of a proxy to connect */
    static final Setting.AffixSetting<SecureString> PROXY_PASSWORD_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.password",
        key -> SecureSetting.secureString(key, null)
    );

    /** The path to the truststore file for SSL/TLS connections */
    static final Setting.AffixSetting<String> TRUSTSTORE_PATH_SETTING = Setting.affixKeySetting(
        PREFIX,
        "truststore.path",
        key -> Setting.simpleString(key, Setting.Property.NodeScope)
    );

    /** The secure password for the truststore */
    static final Setting.AffixSetting<SecureString> TRUSTSTORE_PASSWORD_SETTING = Setting.affixKeySetting(
        PREFIX,
        "truststore.password",
        key -> SecureSetting.secureString(key, null)
    );

    /** The type of the truststore (e.g., BCFKS, PKCS11, PKCS12, JKS) */
    static final Setting.AffixSetting<String> TRUSTSTORE_TYPE_SETTING = Setting.affixKeySetting(
        PREFIX,
        "truststore.type",
        key -> Setting.simpleString(key, Setting.Property.NodeScope)
    );

    public static Map<String, GoogleCloudStorageClientSettings> load(final Settings settings) {
        final Map<String, GoogleCloudStorageClientSettings> clients = new HashMap<>();
        for (final String clientName : settings.getGroups(PREFIX).keySet()) {
            clients.put(clientName, getClientSettings(settings, clientName));
        }
        if (clients.containsKey("default") == false) {
            // this won't find any settings under the default client,
            // but it will pull all the fallback static settings
            clients.put("default", getClientSettings(settings, "default"));
        }
        return Collections.unmodifiableMap(clients);
    }

    static GoogleCloudStorageClientSettings getClientSettings(final Settings settings, final String clientName) {
        final var proxySettings = validateAndCreateProxySettings(settings, clientName);
        final var truststoreSettings = validateAndCreateTruststoreSettings(settings, clientName);
        return new GoogleCloudStorageClientSettings(
            // GCS client rules for diff components diff http client
            loadCredential(settings, clientName, createHttpTransport(proxySettings, truststoreSettings)),
            getConfigValue(settings, clientName, ENDPOINT_SETTING),
            getConfigValue(settings, clientName, PROJECT_ID_SETTING),
            getConfigValue(settings, clientName, CONNECT_TIMEOUT_SETTING),
            getConfigValue(settings, clientName, READ_TIMEOUT_SETTING),
            getConfigValue(settings, clientName, APPLICATION_NAME_SETTING),
            createHttpTransport(proxySettings, truststoreSettings)
        );
    }

    static ProxySettings validateAndCreateProxySettings(final Settings settings, final String clientName) {
        final Proxy.Type proxyType = getConfigValue(settings, clientName, PROXY_TYPE_SETTING);
        final String proxyHost = getConfigValue(settings, clientName, PROXY_HOST_SETTING);
        final int proxyPort = getConfigValue(settings, clientName, PROXY_PORT_SETTING);
        try (
            final SecureString proxyUserName = getConfigValue(settings, clientName, PROXY_USERNAME_SETTING);
            final SecureString proxyPassword = getConfigValue(settings, clientName, PROXY_PASSWORD_SETTING)
        ) {
            // Validate proxy settings
            if (proxyType == Proxy.Type.DIRECT
                && (proxyPort != 0 || Strings.hasText(proxyHost) || Strings.hasText(proxyUserName) || Strings.hasText(proxyPassword))) {
                throw new SettingsException(
                    "Google Cloud Storage proxy port or host or username or password have been set but proxy type is not defined."
                );
            }
            if (proxyType != Proxy.Type.DIRECT && (proxyPort == 0 || Strings.isEmpty(proxyHost))) {
                throw new SettingsException("Google Cloud Storage proxy type has been set but proxy host or port is not defined.");
            }
            if (proxyType == Proxy.Type.DIRECT) {
                return ProxySettings.NO_PROXY_SETTINGS;
            }
            try {
                final var password = Strings.hasText(proxyPassword.toString())
                    ? Arrays.copyOf(proxyPassword.getChars(), proxyPassword.length())
                    : new char[0];
                final InetAddress proxyHostAddress = InetAddress.getByName(proxyHost);
                final var proxySettings = new ProxySettings(proxyType, proxyHostAddress, proxyPort, proxyUserName.toString(), password);
                if (proxySettings.authenticated()) {
                    Authenticator.setDefault(new ProxyAuthenticator(proxySettings));
                }
                return proxySettings;
            } catch (final UnknownHostException e) {
                throw new SettingsException("Google Cloud Storage proxy host is unknown.", e);
            }
        }
    }

    static TruststoreSettings validateAndCreateTruststoreSettings(final Settings settings, final String clientName) {
        final String truststorePathString = getConfigValue(settings, clientName, TRUSTSTORE_PATH_SETTING);
        final String truststoreType = getConfigValue(settings, clientName, TRUSTSTORE_TYPE_SETTING);
        try (final SecureString truststorePassword = getConfigValue(settings, clientName, TRUSTSTORE_PASSWORD_SETTING)) {
            final boolean emptyPath = Strings.hasText(truststorePathString);
            final boolean hasType = Strings.hasText(truststoreType);
            final boolean hasPassword = Strings.hasText(truststorePassword.toString());

            if (!emptyPath && !hasType && !hasPassword) {
                return TruststoreSettings.NO_TRUSTSTORE_SETTINGS;
            }
            if (!hasType) {
                throw new SettingsException(
                    "Google Cloud Storage truststore type is missing. Use '"
                        + TRUSTSTORE_TYPE_SETTING.getConcreteSettingForNamespace(clientName).getKey()
                        + "' setting to configure the truststore type."
                );
            }
            if (!emptyPath) {
                throw new SettingsException(
                    "Google Cloud Storage truststore path is missing. Use '"
                        + TRUSTSTORE_PATH_SETTING.getConcreteSettingForNamespace(clientName).getKey()
                        + "' setting to configure the truststore path."
                );
            }
            final var password = hasPassword ? Arrays.copyOf(truststorePassword.getChars(), truststorePassword.length()) : new char[0];
            return new TruststoreSettings(Path.of(truststorePathString), truststoreType, password);
        }
    }

    private static HttpTransport createHttpTransport(final ProxySettings proxySettings, final TruststoreSettings truststoreSettings) {
        try {
            return AccessController.doPrivilegedChecked(() -> {
                try {
                    final NetHttpTransport.Builder builder = new NetHttpTransport.Builder();
                    if (truststoreSettings != TruststoreSettings.NO_TRUSTSTORE_SETTINGS) {
                        builder.trustCertificates(loadTrustStore(truststoreSettings));
                    }
                    if (proxySettings != ProxySettings.NO_PROXY_SETTINGS) {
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
        } catch (IOException e) {
            throw new SettingsException("Could not create HTTP transport", e);
        }
    }

    static KeyStore loadTrustStore(TruststoreSettings truststoreSettings) throws GeneralSecurityException, IOException {
        KeyStore certTrustStore = null;
        if (truststoreSettings.isConfigured()) {
            final var truststorePath = truststoreSettings.path();
            final var truststoreType = truststoreSettings.type();
            certTrustStore = KeyStore.getInstance(truststoreType);
            try (final var trustStoreStream = Files.newInputStream(truststorePath)) {
                SecurityUtils.loadKeyStore(certTrustStore, trustStoreStream, String.valueOf(truststoreSettings.password()));
            }
        } else if (FipsApprovedOnlyMode.isActive()) {
            // FIPS mode is active: create FIPS-compliant (BCFKS) truststore with Google default certs
            certTrustStore = createFipsCompliantGoogleTrustStore();
        } else {
            // Load the default Google trust store
            certTrustStore = GoogleUtils.getCertificateTrustStore();
        }
        return certTrustStore;
    }

    private static KeyStore createFipsCompliantGoogleTrustStore() throws GeneralSecurityException, IOException {
        // Use BCFKS KeyStore type which is required for FIPS mode
        final KeyStore trustStore = KeyStore.getInstance("BCFKS", "BCFIPS");
        // Initialize empty BCFKS trust store
        trustStore.load(null, null);
        // Load Google's built-in default trust store
        final KeyStore googleDefaultStore = GoogleUtils.getCertificateTrustStore();
        final Enumeration<String> aliases = googleDefaultStore.aliases();
        // Copy all certificate entries into the FIPS-compliant BCFKS trust store
        while (aliases.hasMoreElements()) {
            final String alias = aliases.nextElement();
            if (googleDefaultStore.isCertificateEntry(alias)) {
                trustStore.setCertificateEntry(alias, googleDefaultStore.getCertificate(alias));
            }
        }
        return trustStore;
    }

    /**
     * Loads the service account file corresponding to a given client name. If no
     * file is defined for the client, a {@code null} credential is returned.
     *
     * @param settings
     *            the {@link Settings}
     * @param clientName
     *            the client name
     *
     * @return the {@link ServiceAccountCredentials} to use for the given client,
     *         {@code null} if no service account is defined.
     */
    static ServiceAccountCredentials loadCredential(final Settings settings, final String clientName, final HttpTransport httpTransport) {
        try {
            if (CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(clientName).exists(settings) == false) {
                // explicitly returning null here so that the default credential
                // can be loaded later when creating the Storage client
                return null;
            }
            try (InputStream credStream = CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(clientName).get(settings)) {
                final Collection<String> scopes = Collections.singleton(StorageScopes.DEVSTORAGE_FULL_CONTROL);
                return AccessController.doPrivilegedChecked(() -> {
                    ServiceAccountCredentials credentials = ServiceAccountCredentials.fromStream(credStream, () -> httpTransport);
                    if (credentials.createScopedRequired()) {
                        credentials = (ServiceAccountCredentials) credentials.createScoped(scopes);
                    }
                    final var tokenServerUri = getConfigValue(settings, clientName, TOKEN_URI_SETTING);
                    if (Strings.hasLength(tokenServerUri.toString())) {
                        credentials = credentials.toBuilder().setTokenServerUri(tokenServerUri).build();
                    }
                    return credentials;
                });
            }
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static <T> T getConfigValue(final Settings settings, final String clientName, final Setting.AffixSetting<T> clientSetting) {
        final Setting<T> concreteSetting = clientSetting.getConcreteSettingForNamespace(clientName);
        return concreteSetting.get(settings);
    }
}
