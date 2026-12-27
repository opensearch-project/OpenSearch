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

import org.opensearch.common.SuppressForbidden;
import org.opensearch.repositories.gcs.ProxySettings.Auth.PrivateToken;
import org.opensearch.repositories.gcs.ProxySettings.Auth.UserPassword;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.IDN;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

import static java.util.Objects.requireNonNull;

public class Socks5Socket extends Socket {
    private static final int VERSION = 0x05;

    // Auth methods (RFC 1928 Section 3)
    private static final int CMD_CONNECT = 0x01;

    private static final int NO_AUTH_METHOD = 0x00;

    private static final int USER_PASSWORD_METHOD = 0x02;
    private static final int NO_METHODS = -1;
    private static final int PRIVATE_TOKEN_METHOD = 0x80; // private token between 0x80 and 0xFE (inclusive) is supported
    private static final int NO_ACCEPTABLE = 0xFF;

    private static final int IP_V4 = 0x01;
    private static final int DOMAIN_NAME = 0x03;
    private static final int IP_V6 = 0x04;

    private InetSocketAddress externalAddress;

    private final ProxySettings proxySettings;

    public Socks5Socket(final ProxySettings proxySettings) {
        super();
        this.proxySettings = requireNonNull(proxySettings);
        requireNonNull(this.proxySettings.auth());
        requireNonNull(this.proxySettings.socketAddress());
    }

    @Override
    public InetAddress getInetAddress() {
        return externalAddress != null ? externalAddress.getAddress() : super.getInetAddress();
    }

    @Override
    public int getPort() {
        return externalAddress != null ? externalAddress.getPort() : super.getPort();
    }

    @Override
    public SocketAddress getRemoteSocketAddress() {
        return externalAddress != null ? externalAddress : super.getRemoteSocketAddress();
    }

    @Override
    @SuppressForbidden(reason = "It needs to open a socket to connect to the proxy server")
    public void connect(SocketAddress endpoint) throws IOException {
        connect(endpoint, 0);
    }

    private int remainingMillis(long deadlineMillis) throws IOException {
        if (deadlineMillis == 0L) return 0;

        final long remaining = deadlineMillis - System.currentTimeMillis();
        if (remaining > 0) return (int) remaining;

        throw new SocketTimeoutException();
    }

    @Override
    @SuppressForbidden(reason = "It needs to open a socket to connect to the proxy server")
    public void connect(SocketAddress endpoint, int timeout) throws IOException {
        if (!(endpoint instanceof InetSocketAddress remoteAddress)) {
            throw new IllegalArgumentException("Endpoint must be an InetSocketAddress");
        }
        final var deadlineMillis = deadlineMillis(timeout);
        super.connect(proxySettings.socketAddress(), remainingMillis(deadlineMillis));

        final BufferedOutputStream out = new BufferedOutputStream(getOutputStream(), 512);
        final InputStream in = getInputStream();

        final var authMethod = initialRequest(out, in, deadlineMillis);
        authenticationRequest(authMethod, out, in, deadlineMillis);
        connectRequest(out, in, remoteAddress, deadlineMillis);
    }

    private int read(final InputStream in, final byte[] data, final long deadlineMillis) throws IOException {
        int received = 0;
        int originalTimeout = getSoTimeout();
        try {
            while (received < data.length) {
                int count;
                int remaining = remainingMillis(deadlineMillis);
                setSoTimeout(remaining);
                try {
                    count = in.read(data, received, data.length - received);
                } catch (SocketTimeoutException e) {
                    throw new SocketTimeoutException("SOCKS: connect timed out");
                }
                if (count < 0) throw new SocketException("SOCKS: malformed reply from server");
                received += count;
            }
        } finally {
            setSoTimeout(originalTimeout);
        }
        return received;
    }

    private long deadlineMillis(int timeout) {
        if (timeout < 0) throw new IllegalArgumentException("timeout cannot be negative");
        if (timeout == 0) {
            return 0;
        } else {
            long finish = System.currentTimeMillis() + timeout;
            return (finish < 0 ? Long.MAX_VALUE : finish);
        }
    }

    private byte initialRequest(final OutputStream out, final InputStream in, final long deadlineMillis) throws IOException {
        final var data = new byte[2];
        // send initial request
        out.write(VERSION);

        // Number of authentication methods supported, we do not support GSSAPI
        switch (proxySettings.auth()) {
            case UserPassword(var username, var password) -> {
                out.write(2);
                out.write(NO_AUTH_METHOD);
                out.write(USER_PASSWORD_METHOD);
            }
            case PrivateToken(var token) -> {
                out.write(2);
                out.write(NO_AUTH_METHOD);
                out.write(PRIVATE_TOKEN_METHOD);
            }
            default -> {
                out.write(1);
                out.write(NO_AUTH_METHOD);
            }
        }
        out.flush();

        final var length = read(in, data, deadlineMillis);
        if (length != 2 || data[0] != VERSION) {
            throw new SocketException("SOCKS: malformed reply from SOCKS server");
        }
        if (data[1] == NO_METHODS) {
            throw new SocketException("SOCKS: no acceptable methods");
        }
        return data[1];
    }

    private static void writeLength(final OutputStream out, int length) throws IOException {
        // RFC 1929 allows length of at most 255 bytes
        if (length > NO_ACCEPTABLE || length < 0) {
            throw new SocketException("SOCKS: invalid field length: " + length);
        }
        out.write(length);
    }

    private void authenticationRequest(final byte authMethod, final OutputStream out, final InputStream in, final long deadlineMillis)
        throws IOException {
        // Implementation of the authentication request
        if (authMethod == NO_AUTH_METHOD) {
            return;
        }
        if (authMethod != USER_PASSWORD_METHOD && !privateTokenAuthentication(authMethod)) {
            throw new SocketException("SOCKS: unsupported authentication method: " + authMethod);
        }
        if (authMethod == USER_PASSWORD_METHOD) {
            if (!(proxySettings.auth() instanceof UserPassword userPassword)) {
                throw new SocketException("SOCKS: username/password authentication required but not provided");
            }
            encodeUserPasswordMethod(out, userPassword);
        }
        if (privateTokenAuthentication(authMethod)) {
            if (!(proxySettings.auth() instanceof PrivateToken(byte[] token))) {
                throw new SocketException("SOCKS: private token authentication required but not provided");
            }
            encodePrivateTokenMethod(out, token);
        }
        final var data = new byte[2];
        final var length = read(in, data, deadlineMillis);
        if (length != 2 || data[0] != 0x01 || data[1] != 0x00) {
            // RFC 1929 Section 2.2: If the server returns a status other than 0x00,
            // the client MUST close the connection.
            in.close();
            out.close();
            throw new SocketException("SOCKS: authentication failed");
        }
    }

    private void encodeUserPasswordMethod(final OutputStream out, final UserPassword userPassword) throws IOException {
        out.write(0x01);
        final var usernameBytes = userPassword.username().getBytes(StandardCharsets.US_ASCII);
        writeLength(out, usernameBytes.length);
        out.write(usernameBytes);
        if (userPassword.password() == null) {
            out.write(0);
        } else {
            final var passwordBytes = new String(userPassword.password()).getBytes(StandardCharsets.US_ASCII);
            writeLength(out, passwordBytes.length);
            out.write(passwordBytes);
        }
        out.flush();
    }

    private boolean privateTokenAuthentication(final byte method) throws IOException {
        int b = method & 0xFF;
        return b >= PRIVATE_TOKEN_METHOD && b <= 0xFE;
    }

    private void encodePrivateTokenMethod(final OutputStream out, final byte[] token) throws IOException {
        out.write(0x01);
        writeLength(out, token.length);
        out.write(token);
        out.flush();
    }

    private void encodeConnectMethod(final OutputStream out, final InetSocketAddress endpoint) throws IOException {
        try {
            out.write(VERSION);
            out.write(CMD_CONNECT);
            out.write(0);
            if (endpoint.isUnresolved()) {
                out.write(DOMAIN_NAME);
                final var domainNameBytes = IDN.toASCII(endpoint.getHostString()).getBytes(StandardCharsets.US_ASCII);
                writeLength(out, domainNameBytes.length);
                out.write(domainNameBytes);
            } else if (endpoint.getAddress() instanceof Inet6Address) {
                out.write(IP_V6);
                out.write(endpoint.getAddress().getAddress());
            } else {
                out.write(IP_V4);
                out.write(endpoint.getAddress().getAddress());
            }
            out.write((endpoint.getPort() >> 8) & 0xff);
            out.write((endpoint.getPort() >> 0) & 0xff);
            out.flush();
        } catch (IllegalArgumentException ioe) {
            throw new SocketException("SOCKS: invalid host", ioe);
        }
    }

    private void connectRequest(BufferedOutputStream out, InputStream in, final InetSocketAddress endpoint, long deadlineMillis)
        throws IOException {
        encodeConnectMethod(out, endpoint);

        var data = new byte[4];
        var length = read(in, data, deadlineMillis);
        if (length != 4 || data[0] != VERSION) throw new SocketException("SOCKS: reply from server has bad length");
        try {
            if (data[1] != 0x00) {
                throw new SocketException("SOCKS: connect failed: " + translateConnectError(data[1]));
            }
            this.externalAddress = switch (data[3]) {
                case IP_V4 -> {
                    data = new byte[4];
                    length = read(in, data, deadlineMillis);
                    if (length != 4) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    data = new byte[2];
                    length = read(in, data, deadlineMillis);
                    if (length != 2) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    yield endpoint;
                }
                case IP_V6 -> {
                    data = new byte[16];
                    length = read(in, data, deadlineMillis);
                    if (length != 16) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    data = new byte[2];
                    length = read(in, data, deadlineMillis);
                    if (length != 2) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    yield endpoint;
                }
                case DOMAIN_NAME -> {
                    data = new byte[1];
                    length = read(in, data, deadlineMillis);
                    if (length != 1) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    final var domainLength = data[0] & 0xFF;
                    data = new byte[domainLength];
                    length = read(in, data, deadlineMillis);
                    if (length != domainLength) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    data = new byte[2];
                    length = read(in, data, deadlineMillis);
                    if (length != 2) throw new SocketException("SOCKS: reply from SOCKS server badly formatted");
                    yield endpoint;
                }
                default -> throw new IOException("SOCKS: unsupported address type in reply: " + data[3]);
            };
        } catch (IOException e) {
            // If the server returns error the client MUST close the connection
            in.close();
            out.close();
            throw e;
        }
    }

    private String translateConnectError(final byte errorCode) {
        return switch (errorCode) {
            case 0x01 -> "general SOCKS server failure";
            case 0x02 -> "connection not allowed by ruleset";
            case 0x03 -> "network unreachable";
            case 0x04 -> "host unreachable";
            case 0x05 -> "connection refused";
            case 0x06 -> "TTL expired";
            case 0x07 -> "command not supported";
            case 0x08 -> "address type not supported";
            default -> "unknown reply code (" + errorCode + ")";
        };
    }

}
