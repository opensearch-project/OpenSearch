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
import com.google.api.client.http.apache.v5.Apache5HttpTransport;
import com.google.api.services.storage.StorageScopes;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.ServiceAccountCredentials;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import org.apache.hc.core5.util.Timeout;
import org.opensearch.common.crypto.FipsApprovedOnlyMode;
import org.opensearch.common.settings.SecureSetting;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.settings.SecureString;
import org.opensearch.repositories.gcs.ProxySettings.Auth.None;
import org.opensearch.repositories.gcs.ProxySettings.Auth.PrivateToken;
import org.opensearch.repositories.gcs.ProxySettings.Auth.UserPassword;
import org.opensearch.secure_sm.AccessController;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.opensearch.common.settings.Setting.intSetting;
import static org.opensearch.common.settings.Setting.timeSetting;

/**
 * Container for Google Cloud Storage clients settings.
 * @param credential the credentials used by the client to connect to the Storage endpoint.
 * @param endpoint the Storage endpoint URL the client should talk to. Null value sets the default.
 * @param projectId the Google project ID overriding the default way to infer it. Null value sets the default.
 * @param applicationName the Storage client application name.
 * @param httpTransport HTTP transport.
 */
public record GoogleCloudStorageClientSettings(ServiceAccountCredentials credential, String endpoint, String projectId,
    String applicationName, HttpTransport httpTransport) {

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

    /**
     * The time to leave a connection alive. A value of {@code -1} corresponds to an infinite timeout. A value of {@code 0}
     * corresponds to the default timeout of the Google Cloud Storage Java Library.
     */
    static final Setting.AffixSetting<TimeValue> CONNECT_TIME_TO_LIVE_SETTING = Setting.affixKeySetting(
        PREFIX,
        "connect_time_to_live",
        key -> timeSetting(key, TimeValue.ZERO, TimeValue.MINUS_ONE, Setting.Property.NodeScope)
    );

    /**
     * Sets maximum total connection value, min value is 10 default is 200
     */
    static final Setting.AffixSetting<Integer> MAX_CONNECTION_TOTAL_SETTING = Setting.affixKeySetting(
        PREFIX,
        "max_connection_total",
        key -> intSetting(key, 200, 10, Setting.Property.NodeScope)
    );

    /**
     * Sets maximum connection per route value, min value is 2 default is 20
     */
    static final Setting.AffixSetting<Integer> MAX_CONNECTION_PER_ROUTE_SETTING = Setting.affixKeySetting(
        PREFIX,
        "max_connection_per_route",
        key -> intSetting(key, 20, 2, Setting.Property.NodeScope)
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
        key -> intSetting(key, 0, 0, (1 << 16) - 1, Setting.Property.NodeScope)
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

    /** The username of a proxy to connect */
    static final Setting.AffixSetting<InputStream> PROXY_PRIVATE_TOKEN_SETTING = Setting.affixKeySetting(
        PREFIX,
        "proxy.private_token",
        key -> SecureSetting.secureFile(key, null)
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
        final var httpTransport = createHttpTransport(settings, clientName);
        return new GoogleCloudStorageClientSettings(
            loadCredential(settings, clientName, httpTransport),
            getConfigValue(settings, clientName, ENDPOINT_SETTING),
            getConfigValue(settings, clientName, PROJECT_ID_SETTING),
            getConfigValue(settings, clientName, APPLICATION_NAME_SETTING),
            httpTransport
        );
    }

    static ProxySettings validateAndCreateProxySettings(final Settings settings, final String clientName) {
        final Proxy.Type proxyType = getConfigValue(settings, clientName, PROXY_TYPE_SETTING);
        final String proxyHost = getConfigValue(settings, clientName, PROXY_HOST_SETTING);
        final int proxyPort = getConfigValue(settings, clientName, PROXY_PORT_SETTING);
        try (
            final SecureString proxyUserName = getConfigValue(settings, clientName, PROXY_USERNAME_SETTING);
            final SecureString proxyPassword = getConfigValue(settings, clientName, PROXY_PASSWORD_SETTING);
            final InputStream proxyPrivateToken = getConfigValue(settings, clientName, PROXY_PRIVATE_TOKEN_SETTING);
        ) {
            if (proxyType == Proxy.Type.DIRECT
                && (proxyPort != 0
                    || Strings.hasText(proxyHost)
                    || Strings.hasText(proxyUserName)
                    || Strings.hasText(proxyPassword)
                    || proxyPrivateToken != null)) {
                throw new SettingsException(
                    "Google Cloud Storage proxy port or "
                        + "host or "
                        + "username or "
                        + "password or "
                        + "private token have been set "
                        + "but proxy type is not defined."
                );
            }
            if (proxyType != Proxy.Type.DIRECT && (proxyPort == 0 || Strings.isEmpty(proxyHost))) {
                throw new SettingsException("Google Cloud Storage proxy type has been set but proxy host or port is not defined.");
            }
            if (proxyType == Proxy.Type.DIRECT) {
                return ProxySettings.NO_PROXY_SETTINGS;
            }

            try {
                final var proxyHostAddress = new InetSocketAddress(InetAddress.getByName(proxyHost), proxyPort);
                final var password = (proxyPassword != null)
                    ? Arrays.copyOf(proxyPassword.getChars(), proxyPassword.length())
                    : new char[0];
                if (Strings.hasText(proxyUserName) && password.length > 0 && proxyPrivateToken != null) {
                    throw new SettingsException(
                        "Google Cloud Storage proxy username and password and private token have been set. "
                            + "Only one of them should be set."
                    );
                }

                if (proxyPrivateToken != null && proxyType != Proxy.Type.SOCKS) {
                    throw new SettingsException(
                        "Google Cloud Storage proxy private token has been set but proxy type is not SOCKS. "
                            + "Private token authentication is only supported for SOCKS proxies."
                    );
                }

                if (Strings.hasText(proxyUserName) && password.length > 0) {
                    return new ProxySettings(proxyType, proxyHostAddress, new UserPassword(proxyUserName.toString(), password));
                } else if (proxyPrivateToken != null) {
                    return new ProxySettings(proxyType, proxyHostAddress, new PrivateToken(proxyPrivateToken.readAllBytes()));
                } else {
                    return new ProxySettings(proxyType, proxyHostAddress, new None());
                }
            } catch (final UnknownHostException e) {
                throw new SettingsException("Google Cloud Storage proxy host is unknown.", e);
            }
        } catch (IOException ioe) {
            throw new SettingsException("Wrong proxy settings for " + clientName, ioe);
        }
    }

    static TruststoreSettings validateAndCreateTruststoreSettings(final Settings settings, final String clientName) {
        final String truststorePathString = getConfigValue(settings, clientName, TRUSTSTORE_PATH_SETTING);
        final String truststoreType = getConfigValue(settings, clientName, TRUSTSTORE_TYPE_SETTING);
        try (final SecureString truststorePassword = getConfigValue(settings, clientName, TRUSTSTORE_PASSWORD_SETTING)) {
            final var password = (truststorePassword != null)
                ? Arrays.copyOf(truststorePassword.getChars(), truststorePassword.length())
                : new char[0];
            final boolean hasPath = Strings.hasText(truststorePathString);
            final boolean hasType = Strings.hasText(truststoreType);

            if (!hasPath && !hasType && password.length == 0) {
                return TruststoreSettings.NO_TRUSTSTORE_SETTINGS;
            }
            if (!hasType) {
                throw new SettingsException(
                    "Google Cloud Storage truststore type is missing. Use '"
                        + TRUSTSTORE_TYPE_SETTING.getConcreteSettingForNamespace(clientName).getKey()
                        + "' setting to configure the truststore type."
                );
            }
            if (!hasPath) {
                throw new SettingsException(
                    "Google Cloud Storage truststore path is missing. Use '"
                        + TRUSTSTORE_PATH_SETTING.getConcreteSettingForNamespace(clientName).getKey()
                        + "' setting to configure the truststore path."
                );
            }

            return new TruststoreSettings(Path.of(truststorePathString), truststoreType, password);
        }
    }

    private static HttpTransport createHttpTransport(final Settings settings, final String clientName) {
        return AccessController.doPrivilegedChecked(() -> {
            final var proxySettings = validateAndCreateProxySettings(settings, clientName);
            final var connectionManager = createClientConnectionManager(settings, clientName, proxySettings);
            final var httpClientBuilder = Apache5HttpTransport.newDefaultHttpClientBuilder();
            if (proxySettings.type() == Proxy.Type.HTTP) {
                final var proxyHost = new HttpHost(proxySettings.host(), proxySettings.port());
                httpClientBuilder.setProxy(proxyHost);
                if (proxySettings.auth() instanceof UserPassword(String username, char[] password)) {
                    final var credentialsProvider = new BasicCredentialsProvider();
                    credentialsProvider.setCredentials(new AuthScope(proxyHost), new UsernamePasswordCredentials(username, password));
                    httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider);
                }
            }
            return new Apache5HttpTransport(httpClientBuilder.setConnectionManager(connectionManager).build());
        });
    }

    static PoolingHttpClientConnectionManager createClientConnectionManager(
        final Settings settings,
        final String clientName,
        final ProxySettings proxySettings
    ) {
        try {
            final var truststoreSettings = validateAndCreateTruststoreSettings(settings, clientName);
            final var connectionManagerBuilder = new PoolingHttpClientConnectionManagerBuilderExtended().setProxySettings(proxySettings)
                .setMaxConnTotal(getConfigValue(settings, clientName, MAX_CONNECTION_TOTAL_SETTING))
                .setMaxConnPerRoute(getConfigValue(settings, clientName, MAX_CONNECTION_PER_ROUTE_SETTING))
                .setDefaultConnectionConfig(createConnectionConfig(settings, clientName))
                .setDefaultSocketConfig(createSocketConfig(settings, clientName));
            if (truststoreSettings != TruststoreSettings.NO_TRUSTSTORE_SETTINGS) {
                connectionManagerBuilder.setTlsSocketStrategy(
                    ClientTlsStrategyBuilder.create()
                        .setSslContext(
                            SSLContextBuilder.create()
                                .setKeyStoreType(truststoreSettings.type())
                                .loadTrustMaterial(truststoreSettings.path(), truststoreSettings.password())
                                .build()
                        )
                        .buildClassic()
                );
            } else if (FipsApprovedOnlyMode.isActive()) {
                connectionManagerBuilder.setTlsSocketStrategy(
                    ClientTlsStrategyBuilder.create()
                        .setSslContext(SSLContextBuilder.create().loadTrustMaterial(createFipsCompliantGoogleTrustStore(), null).build())
                        .buildClassic()
                );
            }
            return connectionManagerBuilder.build();
        } catch (GeneralSecurityException | IOException e) {
            throw new SettingsException("Failed to configure HTTP transport", e);
        }
    }

    static ConnectionConfig createConnectionConfig(final Settings settings, final String clientName) {
        return ConnectionConfig.custom()
            .setConnectTimeout(toTimeout(getConfigValue(settings, clientName, CONNECT_TIMEOUT_SETTING)))
            .setTimeToLive(toTimeout(getConfigValue(settings, clientName, CONNECT_TIME_TO_LIVE_SETTING)))
            .build();
    }

    static SocketConfig createSocketConfig(final Settings settings, final String clientName) {
        return SocketConfig.custom().setSoTimeout(toTimeout(getConfigValue(settings, clientName, READ_TIMEOUT_SETTING))).build();
    }

    private static KeyStore createFipsCompliantGoogleTrustStore() throws GeneralSecurityException, IOException {
        // Use BCFKS KeyStore type which is required for FIPS mode
        KeyStore trustStore = KeyStore.getInstance("BCFKS", "BCFIPS");
        // Initialize empty BCFKS trust store
        trustStore.load(null, null);

        // Load Google's built-in default trust store
        // FIXME this needs to be fix, since getCertificateTrustStore is deprecated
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

    /**
     * Converts timeout values from the settings to a timeout value for the Google
     * Cloud SDK
     **/
    static Timeout toTimeout(final TimeValue timeout) {
        // Null or zero in settings means the default timeout
        if (timeout == null || TimeValue.ZERO.equals(timeout)) {
            // null value means using the default value
            return null;
        }
        // -1 means infinite timeout
        if (TimeValue.MINUS_ONE.equals(timeout)) {
            // 0 is the infinite timeout expected by Google Cloud SDK
            return Timeout.INFINITE;
        }
        return Timeout.ofMilliseconds(timeout.getMillis());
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
                return AccessController.doPrivilegedChecked(() -> {
                    final HttpTransportFactory httpTransportFactory = () -> httpTransport;
                    ServiceAccountCredentials credentials = ServiceAccountCredentials.fromStream(credStream, httpTransportFactory);
                    if (credentials.createScopedRequired()) {
                        credentials = (ServiceAccountCredentials) credentials.createScoped(Set.of(StorageScopes.DEVSTORAGE_FULL_CONTROL));
                    }
                    // override token server URI
                    final URI tokenServerUri = getConfigValue(settings, clientName, TOKEN_URI_SETTING);
                    if (Strings.hasLength(tokenServerUri.toString())) {
                        // Rebuild the service account credentials in order to use a custom Token url.
                        // This is mostly used for testing purpose.
                        credentials = credentials.toBuilder().setTokenServerUri(tokenServerUri).build();
                    }
                    return credentials;
                });
            }
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static <T> T getConfigValue(final Settings settings, final String clientName, final Setting.AffixSetting<T> clientSetting) {
        final Setting<T> concreteSetting = clientSetting.getConcreteSettingForNamespace(clientName);
        return concreteSetting.get(settings);
    }
}
