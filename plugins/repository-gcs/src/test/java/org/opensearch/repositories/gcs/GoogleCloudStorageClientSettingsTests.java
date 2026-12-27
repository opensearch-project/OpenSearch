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

import com.google.api.services.storage.StorageScopes;
import com.google.auth.oauth2.ServiceAccountCredentials;
import org.apache.hc.core5.util.Timeout;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.settings.MockSecureSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsException;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.repositories.gcs.ProxySettings.Auth.None;
import org.opensearch.repositories.gcs.ProxySettings.Auth.PrivateToken;
import org.opensearch.repositories.gcs.ProxySettings.Auth.UserPassword;
import org.opensearch.test.OpenSearchTestCase;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.APPLICATION_NAME_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.CONNECT_TIMEOUT_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.CREDENTIALS_FILE_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.ENDPOINT_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.PROJECT_ID_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.READ_TIMEOUT_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.TOKEN_URI_SETTING;
import static org.opensearch.repositories.gcs.GoogleCloudStorageClientSettings.getClientSettings;

public class GoogleCloudStorageClientSettingsTests extends OpenSearchTestCase {

    public void testLoadWithEmptySettings() {
        final Map<String, GoogleCloudStorageClientSettings> clientsSettings = GoogleCloudStorageClientSettings.load(Settings.EMPTY);
        assertEquals(1, clientsSettings.size());
        assertNotNull(clientsSettings.get("default"));
    }

    public void testLoad() throws Exception {
        final int nbClients = randomIntBetween(1, 5);
        final List<Setting<?>> deprecationWarnings = new ArrayList<>();
        final Tuple<Map<String, GoogleCloudStorageClientSettings>, Settings> randomClients = randomClients(nbClients, deprecationWarnings);
        final Map<String, GoogleCloudStorageClientSettings> expectedClientsSettings = randomClients.v1();

        final Map<String, GoogleCloudStorageClientSettings> actualClientsSettings = GoogleCloudStorageClientSettings.load(
            randomClients.v2()
        );
        assertEquals(expectedClientsSettings.size(), actualClientsSettings.size());

        for (final String clientName : expectedClientsSettings.keySet()) {
            final GoogleCloudStorageClientSettings actualClientSettings = actualClientsSettings.get(clientName);
            assertNotNull(actualClientSettings);
            final GoogleCloudStorageClientSettings expectedClientSettings = expectedClientsSettings.get(clientName);
            assertNotNull(expectedClientSettings);
            assertGoogleCredential(expectedClientSettings.credential(), actualClientSettings.credential());
            assertEquals(expectedClientSettings.endpoint(), actualClientSettings.endpoint());
            assertEquals(expectedClientSettings.projectId(), actualClientSettings.projectId());
            assertEquals(expectedClientSettings.applicationName(), actualClientSettings.applicationName());
            assertNotNull(actualClientSettings.httpTransport());
            if (actualClientSettings.credential() != null && expectedClientSettings.credential() != null) {
                assertEquals(
                    expectedClientSettings.credential().getTokenServerUri(),
                    actualClientSettings.credential().getTokenServerUri()
                );
            }
        }
        if (deprecationWarnings.isEmpty() == false) {
            assertSettingDeprecationsAndWarnings(deprecationWarnings.toArray(new Setting<?>[0]));
        }
    }

    public void testCreateClientConnectionManager() {
        try (
            final var defaultConnManager = GoogleCloudStorageClientSettings.createClientConnectionManager(
                Settings.EMPTY,
                "default",
                ProxySettings.NO_PROXY_SETTINGS
            );
            final var customConnManager = GoogleCloudStorageClientSettings.createClientConnectionManager(
                Settings.builder()
                    .put("gcs.client.default.max_connection_total", 100)
                    .put("gcs.client.default.max_connection_per_route", 10)
                    .build(),
                "default",
                ProxySettings.NO_PROXY_SETTINGS
            )
        ) {
            assertEquals(200, defaultConnManager.getMaxTotal());
            assertEquals(20, defaultConnManager.getDefaultMaxPerRoute());

            assertEquals(100, customConnManager.getMaxTotal());
            assertEquals(10, customConnManager.getDefaultMaxPerRoute());
        }
    }

    public void testCreateConnectionConfig() {
        final var defaultConnConfig = GoogleCloudStorageClientSettings.createConnectionConfig(Settings.EMPTY, "default");
        assertEquals(Timeout.ofMinutes(3), defaultConnConfig.getConnectTimeout()); // Default for Apache HTTP 5
        assertNull(defaultConnConfig.getTimeToLive());

        final var customConnConfig = GoogleCloudStorageClientSettings.createConnectionConfig(
            Settings.builder()
                .put("gcs.client.default.connect_timeout", "100m")
                .put("gcs.client.default.connect_time_to_live", "10s")
                .build(),
            "default"
        );
        assertEquals(Timeout.ofMinutes(100), customConnConfig.getConnectTimeout());
        assertEquals(Timeout.ofSeconds(10), customConnConfig.getTimeToLive());
    }

    public void testCreateSocketConfig() {
        final var defaultSocketConfig = GoogleCloudStorageClientSettings.createSocketConfig(Settings.EMPTY, "default");
        assertEquals(Timeout.ofMinutes(0), defaultSocketConfig.getSoTimeout());

        final var customSocketConfig = GoogleCloudStorageClientSettings.createSocketConfig(
            Settings.builder().put("gcs.client.default.read_timeout", "100m").build(),
            "default"
        );
        assertEquals(Timeout.ofMinutes(100), customSocketConfig.getSoTimeout());
    }

    public void testLoadCredential() throws Exception {
        final List<Setting<?>> deprecationWarnings = new ArrayList<>();
        final Tuple<Map<String, GoogleCloudStorageClientSettings>, Settings> randomClient = randomClients(1, deprecationWarnings);
        final GoogleCloudStorageClientSettings expectedClientSettings = randomClient.v1().values().iterator().next();
        final String clientName = randomClient.v1().keySet().iterator().next();
        assertGoogleCredential(
            expectedClientSettings.credential(),
            GoogleCloudStorageClientSettings.loadCredential(randomClient.v2(), clientName, null)
        );
    }

    public void testNoHttpProxySettingsByDefault() throws Exception {
        final var proxySettings = GoogleCloudStorageClientSettings.validateAndCreateProxySettings(Settings.EMPTY, "default");
        assertEquals(ProxySettings.NO_PROXY_SETTINGS, proxySettings);
    }

    public void testHttpProxySettingsUserPassword() throws Exception {
        final var securitySettings = new MockSecureSettings();
        securitySettings.setString("gcs.client.default.proxy.username", "aaaa");
        securitySettings.setString("gcs.client.default.proxy.password", "bbbb");
        final var settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.SOCKS.toString())
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", "12345")
            .setSecureSettings(securitySettings)
            .build();

        final var expecteUserPassword = new UserPassword("aaaa", "bbbb".toCharArray());
        final var expected = new ProxySettings(
            Proxy.Type.SOCKS,
            new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 12345),
            expecteUserPassword
        );
        final var actual = GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default");
        assertEquals(expected.type(), actual.type());
        assertEquals(expected.host(), actual.host());
        assertEquals(expected.socketAddress().getPort(), actual.socketAddress().getPort());
        assertTrue(actual.auth() instanceof UserPassword);
        final var actualUserPassword = (UserPassword) actual.auth();
        assertEquals(expecteUserPassword.username(), actualUserPassword.username());
        assertArrayEquals(expecteUserPassword.password(), actualUserPassword.password());
    }

    public void testHttpProxySettingsPrivateToken() throws Exception {
        final var securitySettings = new MockSecureSettings();
        securitySettings.setFile("gcs.client.default.proxy.private_token", "i_am_proiavte_token".getBytes(StandardCharsets.UTF_8));
        final var settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.SOCKS.toString())
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", "12345")
            .setSecureSettings(securitySettings)
            .build();

        final var expecteUserPassword = new UserPassword("aaaa", "bbbb".toCharArray());
        final var expected = new ProxySettings(
            Proxy.Type.SOCKS,
            new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 12345),
            expecteUserPassword
        );
        final var actual = GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default");
        assertEquals(expected.type(), actual.type());
        assertEquals(expected.host(), actual.host());
        assertEquals(expected.socketAddress().getPort(), actual.socketAddress().getPort());
        assertTrue(actual.auth() instanceof PrivateToken);
        final var actualPrivateToken = (PrivateToken) actual.auth();
        assertEquals("i_am_proiavte_token", new String(actualPrivateToken.token(), StandardCharsets.UTF_8));
    }

    public void testHttpProxySettingsNoAuth() throws Exception {
        final var securitySettings = new MockSecureSettings();
        final var settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.SOCKS.toString())
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", "12345")
            .setSecureSettings(securitySettings)
            .build();

        final var expecteUserPassword = new UserPassword("aaaa", "bbbb".toCharArray());
        final var expected = new ProxySettings(
            Proxy.Type.SOCKS,
            new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 12345),
            expecteUserPassword
        );
        final var actual = GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default");
        assertEquals(expected.type(), actual.type());
        assertEquals(expected.host(), actual.host());
        assertEquals(expected.socketAddress().getPort(), actual.socketAddress().getPort());
        assertTrue(actual.auth() instanceof None);
    }

    public void testHttpProxySettingsOneOfMethodShouldBeSelected() throws Exception {
        final var securitySettings = new MockSecureSettings();
        securitySettings.setString("gcs.client.default.proxy.username", "aaaa");
        securitySettings.setString("gcs.client.default.proxy.password", "bbbb");
        securitySettings.setFile("gcs.client.default.proxy.private_token", "i_am_proiavte_token".getBytes(StandardCharsets.UTF_8));
        final var settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.SOCKS.toString())
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", "12345")
            .setSecureSettings(securitySettings)
            .build();
        final var e = assertThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default")
        );
        assertEquals(
            "Google Cloud Storage proxy username and password and private token have been set. " + "Only one of them should be set.",
            e.getMessage()
        );
    }

    public void testHttpProxySettingsPrivateTokenOnlyForSocks() throws Exception {
        final var securitySettings = new MockSecureSettings();
        securitySettings.setFile("gcs.client.default.proxy.private_token", "i_am_proiavte_token".getBytes(StandardCharsets.UTF_8));
        final var settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.HTTP.toString())
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", "12345")
            .setSecureSettings(securitySettings)
            .build();
        final var e = assertThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default")
        );
        assertEquals(
            "Google Cloud Storage proxy private token has been set but proxy type is not SOCKS. "
                + "Private token authentication is only supported for SOCKS proxies.",
            e.getMessage()
        );
    }

    public void testProxyWithWrongHost() {
        final var securitySettings = new MockSecureSettings();
        securitySettings.setString("gcs.client.default.proxy.username", "aaaa");
        securitySettings.setString("gcs.client.default.proxy.password", "bbbb");
        final Settings settings = Settings.builder()
            .put("gcs.client.default.proxy.type", Proxy.Type.SOCKS.toString())
            .put("gcs.client.default.proxy.host", "thisisnotavalidhostorwehavebeensuperunlucky")
            .put("gcs.client.default.proxy.port", 8080)
            .setSecureSettings(securitySettings)
            .build();
        final SettingsException e = expectThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default")
        );
        assertEquals("Google Cloud Storage proxy host is unknown.", e.getMessage());
    }

    public void testProxyTypeNotSet() {
        final Settings hostPortSettings = Settings.builder()
            .put("gcs.client.default.proxy.host", "127.0.0.1")
            .put("gcs.client.default.proxy.port", 8080)
            .build();

        SettingsException e = expectThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateProxySettings(hostPortSettings, "default")
        );
        assertEquals(
            "Google Cloud Storage proxy port or host or username or password or private token have been set but proxy type is not defined.",
            e.getMessage()
        );

        final MockSecureSettings secureSettings = new MockSecureSettings();
        secureSettings.setString("gcs.client.default.proxy.username", "aaaa");
        secureSettings.setString("gcs.client.default.proxy.password", "bbbb");
        final Settings usernamePasswordSettings = Settings.builder().setSecureSettings(secureSettings).build();

        e = expectThrows(SettingsException.class, () -> GoogleCloudStorageClientSettings.load(usernamePasswordSettings));
        assertEquals(
            "Google Cloud Storage proxy port or host or username or password or private token have been set but proxy type is not defined.",
            e.getMessage()
        );
    }

    public void testProxyHostNotSet() {
        final Settings settings = Settings.builder()
            .put("gcs.client.default.proxy.port", 8080)
            .put("gcs.client.default.proxy.type", Proxy.Type.HTTP.toString())
            .build();
        final SettingsException e = expectThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateProxySettings(settings, "default")
        );
        assertEquals("Google Cloud Storage proxy type has been set but proxy host or port is not defined.", e.getMessage());
    }

    public void testDefaultTrustStoreSettings() {
        final var truststoreSettings = GoogleCloudStorageClientSettings.validateAndCreateTruststoreSettings(Settings.EMPTY, "default");
        assertEquals(TruststoreSettings.NO_TRUSTSTORE_SETTINGS, truststoreSettings);
    }

    public void testSetTrustStoreSettings() {
        final var truststoreSettings = GoogleCloudStorageClientSettings.validateAndCreateTruststoreSettings(Settings.EMPTY, "default");
        assertEquals(TruststoreSettings.NO_TRUSTSTORE_SETTINGS, truststoreSettings);
    }

    public void testTrustStoreSettingsNoType() {
        final var e = assertThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateTruststoreSettings(
                Settings.builder().put("gcs.client.default.truststore.path", "/some/path").build(),
                "default"
            )
        );
        assertEquals(
            "Google Cloud Storage truststore type is missing. "
                + "Use 'gcs.client.default.truststore.type'"
                + " setting to configure the truststore type.",
            e.getMessage()
        );
    }

    public void testTrustStoreSettingsNoPath() {
        final var e = assertThrows(
            SettingsException.class,
            () -> GoogleCloudStorageClientSettings.validateAndCreateTruststoreSettings(
                Settings.builder().put("gcs.client.default.truststore.type", KeyStore.getDefaultType()).build(),
                "default"
            )
        );
        assertEquals(
            "Google Cloud Storage truststore path is missing. "
                + "Use 'gcs.client.default.truststore.path' "
                + "setting to configure the truststore path.",
            e.getMessage()
        );
    }

    public void testCustomTruststoreConfiguration() throws Exception {
        final var truststorePath = getDataPath("/google.p12");
        final var clientName = "gcs1";
        final var secureSettings = new MockSecureSettings();
        secureSettings.setString("gcs.client.gcs1.truststore.password", "notasecret");

        final var settings = Settings.builder()
            .setSecureSettings(secureSettings)
            .put("gcs.client.gcs1.truststore.path", truststorePath.toString())
            .put("gcs.client.gcs1.truststore.type", "PKCS12")
            .build();

        final var truststoreSettings = GoogleCloudStorageClientSettings.validateAndCreateTruststoreSettings(settings, clientName);
        assertNotNull(truststoreSettings);
        assertTrue(truststoreSettings.isConfigured());
        assertEquals(truststorePath.toString(), truststoreSettings.path().toString());
        assertEquals("notasecret", String.valueOf(truststoreSettings.password()));
        assertEquals("PKCS12", truststoreSettings.type());
    }

    /** Generates a given number of GoogleCloudStorageClientSettings along with the Settings to build them from **/
    private Tuple<Map<String, GoogleCloudStorageClientSettings>, Settings> randomClients(
        final int nbClients,
        final List<Setting<?>> deprecationWarnings
    ) throws Exception {
        final Map<String, GoogleCloudStorageClientSettings> expectedClients = new HashMap<>();

        final Settings.Builder settings = Settings.builder();
        final MockSecureSettings secureSettings = new MockSecureSettings();

        for (int i = 0; i < nbClients; i++) {
            final String clientName = randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
            final GoogleCloudStorageClientSettings clientSettings = randomClient(clientName, settings, secureSettings, deprecationWarnings);
            expectedClients.put(clientName, clientSettings);
        }

        if (randomBoolean()) {
            final GoogleCloudStorageClientSettings clientSettings = randomClient("default", settings, secureSettings, deprecationWarnings);
            expectedClients.put("default", clientSettings);
        } else {
            expectedClients.put("default", getClientSettings(Settings.EMPTY, "default"));
        }

        return Tuple.tuple(expectedClients, settings.setSecureSettings(secureSettings).build());
    }

    /** Generates a random GoogleCloudStorageClientSettings along with the Settings to build it **/
    private static GoogleCloudStorageClientSettings randomClient(
        final String clientName,
        final Settings.Builder settings,
        final MockSecureSettings secureSettings,
        final List<Setting<?>> deprecationWarnings
    ) throws Exception {

        final Tuple<ServiceAccountCredentials, byte[]> credentials = randomCredential(clientName);
        ServiceAccountCredentials credential = credentials.v1();
        secureSettings.setFile(CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(clientName).getKey(), credentials.v2());

        String endpoint;
        if (randomBoolean()) {
            endpoint = randomFrom(
                "http://www.opensearch.org",
                "http://metadata.google.com:88/oauth",
                "https://www.googleapis.com",
                "https://www.opensearch.org:443",
                "http://localhost:8443",
                "https://www.googleapis.com/oauth/token"
            );
            settings.put(ENDPOINT_SETTING.getConcreteSettingForNamespace(clientName).getKey(), endpoint);
        } else {
            endpoint = ENDPOINT_SETTING.getDefault(Settings.EMPTY);
        }

        URI tokenUri;
        if (randomBoolean()) {
            tokenUri = new URI("http://opensearch.org/oauth/token/1");
            settings.put(TOKEN_URI_SETTING.getConcreteSettingForNamespace(clientName).getKey(), tokenUri.toString());
            credential = credential.toBuilder().setTokenServerUri(tokenUri).build();
        }

        String projectId;
        if (randomBoolean()) {
            projectId = randomAlphaOfLength(5);
            settings.put(PROJECT_ID_SETTING.getConcreteSettingForNamespace(clientName).getKey(), projectId);
        } else {
            projectId = PROJECT_ID_SETTING.getDefault(Settings.EMPTY);
        }

        TimeValue connectTimeout;
        if (randomBoolean()) {
            connectTimeout = randomTimeout();
            settings.put(CONNECT_TIMEOUT_SETTING.getConcreteSettingForNamespace(clientName).getKey(), connectTimeout.getStringRep());
        }

        TimeValue readTimeout;
        if (randomBoolean()) {
            readTimeout = randomTimeout();
            settings.put(READ_TIMEOUT_SETTING.getConcreteSettingForNamespace(clientName).getKey(), readTimeout.getStringRep());
        }

        String applicationName;
        if (randomBoolean()) {
            applicationName = randomAlphaOfLength(5);
            settings.put(APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName).getKey(), applicationName);
            deprecationWarnings.add(APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName));
        } else {
            applicationName = APPLICATION_NAME_SETTING.getDefault(Settings.EMPTY);
        }

        return new GoogleCloudStorageClientSettings(credential, endpoint, projectId, applicationName, null);
    }

    /** Generates a random GoogleCredential along with its corresponding Service Account file provided as a byte array **/
    private static Tuple<ServiceAccountCredentials, byte[]> randomCredential(final String clientName) throws Exception {
        final KeyPair keyPair = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        final String encodedPrivateKey = Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded());
        final var serviceAccount = String.format(Locale.ROOT, """
            {
                "type": "service_account",
                "project_id": "project_id_%s",
                "private_key_id": "private_key_id_%s",
                "private_key": "-----BEGIN PRIVATE KEY-----\\n%s\\n-----END PRIVATE KEY-----\\n",
                "client_email": "%s",
                "client_id": "id_%s"
            }
            """, clientName, clientName, encodedPrivateKey, clientName, clientName);
        return Tuple.tuple(
            ServiceAccountCredentials.newBuilder()
                .setClientId("id_" + clientName)
                .setClientEmail(clientName)
                .setProjectId("project_id_" + clientName)
                .setPrivateKey(keyPair.getPrivate())
                .setPrivateKeyId("private_key_id_" + clientName)
                .setScopes(Collections.singleton(StorageScopes.DEVSTORAGE_FULL_CONTROL))
                .build(),
            serviceAccount.getBytes(StandardCharsets.UTF_8)
        );
    }

    private static TimeValue randomTimeout() {
        return randomFrom(TimeValue.MINUS_ONE, TimeValue.ZERO, TimeValue.parseTimeValue(randomPositiveTimeValue(), "test"));
    }

    private static void assertGoogleCredential(ServiceAccountCredentials expected, ServiceAccountCredentials actual) {
        if (expected != null) {
            assertEquals(expected.getServiceAccountUser(), actual.getServiceAccountUser());
            assertEquals(expected.getClientId(), actual.getClientId());
            assertEquals(expected.getClientEmail(), actual.getClientEmail());
            assertEquals(expected.getAccount(), actual.getAccount());
            assertEquals(expected.getProjectId(), actual.getProjectId());
            assertEquals(expected.getScopes(), actual.getScopes());
            assertEquals(expected.getPrivateKey(), actual.getPrivateKey());
            assertEquals(expected.getPrivateKeyId(), actual.getPrivateKeyId());
        } else {
            assertNull(actual);
        }
    }

    public void testToTimeout() {
        assertNull(GoogleCloudStorageClientSettings.toTimeout(null));
        assertNull(GoogleCloudStorageClientSettings.toTimeout(TimeValue.ZERO));
        assertEquals(Timeout.INFINITE, GoogleCloudStorageClientSettings.toTimeout(TimeValue.MINUS_ONE));
    }
}
