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
import org.opensearch.repositories.gcs.ProxySettings.Auth;
import org.opensearch.repositories.gcs.ProxySettings.Auth.None;
import org.opensearch.repositories.gcs.ProxySettings.Auth.PrivateToken;
import org.opensearch.repositories.gcs.ProxySettings.Auth.UserPassword;
import org.opensearch.secure_sm.AccessController;
import org.opensearch.test.OpenSearchTestCase;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@SuppressForbidden(reason = "This test needs to open sockets to test the SOCKS5 proxy implementation")
public class Socks5SocketTests extends OpenSearchTestCase {

    public void testConstructorValidationAndUnconnectedState() throws IOException {
        InetSocketAddress proxyAddr = new InetSocketAddress(InetAddress.getLoopbackAddress(), 1080);
        expectThrows(NullPointerException.class, () -> new Socks5Socket(null));
        expectThrows(NullPointerException.class, () -> new Socks5Socket(new ProxySettings(Proxy.Type.SOCKS, proxyAddr, null)));
        expectThrows(NullPointerException.class, () -> new Socks5Socket(new ProxySettings(Proxy.Type.SOCKS, null, new None())));

        try (Socks5Socket socket = new Socks5Socket(new ProxySettings(Proxy.Type.SOCKS, proxyAddr, new None()))) {
            assertNull(socket.getInetAddress());
            assertEquals(0, socket.getPort());
            assertNull(socket.getRemoteSocketAddress());
        }
    }

    public void testConnectInvalidArguments() throws IOException {
        InetSocketAddress proxyAddr = new InetSocketAddress(InetAddress.getLoopbackAddress(), 1080);
        ProxySettings proxySettings = new ProxySettings(Proxy.Type.SOCKS, proxyAddr, new None());

        try (Socks5Socket socket = new Socks5Socket(proxySettings)) {
            SocketExceptionOrIllegalArgument: {
                final var ex = expectThrows(IllegalArgumentException.class, () -> socket.connect(new SocketAddress() {
                }));
                assertEquals("Endpoint must be an InetSocketAddress", ex.getMessage());
            }
        }

        try (Socks5Socket socket = new Socks5Socket(proxySettings)) {
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> AccessController.doPrivilegedChecked(
                    () -> socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), 443), -1)
                )
            );
            assertEquals("timeout cannot be negative", ex.getMessage());
        }
    }

    public void testConnectNoAuthIPv4AndTunnelData() throws Exception {
        InetAddress targetIp = InetAddress.getByAddress(new byte[] { (byte) 192, 0, 2, 10 });
        InetSocketAddress target = new InetSocketAddress(targetIp, 8443);

        try (MockSocks5Server server = new MockSocks5Server((in, out, latch) -> {
            byte[] greeting = readExact(in, 3);
            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00 }, greeting);
            out.write(new byte[] { 0x05, 0x00 });
            out.flush();

            byte[] connectReq = readExact(in, 10);
            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00, 0x01, (byte) 192, 0, 2, 10, (byte) 0x20, (byte) 0xFB }, connectReq);
            // Reply with IPv4 bound address
            out.write(new byte[] { 0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x04, 0x38 });
            out.flush();

            byte[] payload = readExact(in, 4);
            assertArrayEquals("ping".getBytes(StandardCharsets.US_ASCII), payload);
            out.write("pong".getBytes(StandardCharsets.US_ASCII));
            out.flush();
        })) {
            ProxySettings proxySettings = new ProxySettings(Proxy.Type.SOCKS, server.address(), new None());
            try (Socks5Socket socket = new Socks5Socket(proxySettings)) {
                AccessController.doPrivilegedChecked(() -> socket.connect(target, 5_000));
                assertEquals(target, socket.getRemoteSocketAddress());
                assertEquals(targetIp, socket.getInetAddress());
                assertEquals(8443, socket.getPort());

                socket.getOutputStream().write("ping".getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                byte[] response = socket.getInputStream().readNBytes(4);
                assertArrayEquals("pong".getBytes(StandardCharsets.US_ASCII), response);
            }
        }
    }

    public void testConnectUserPasswordAuthIPv6Endpoint() throws Exception {
        byte[] ipv6Bytes = new byte[] { 0x20, 0x01, 0x0d, (byte) 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
        InetSocketAddress target = new InetSocketAddress(InetAddress.getByAddress(ipv6Bytes), 443);

        try (MockSocks5Server server = new MockSocks5Server((in, out, latch) -> {
            assertArrayEquals(new byte[] { 0x05, 0x02, 0x00, 0x02 }, readExact(in, 4));
            out.write(new byte[] { 0x05, 0x02 });
            out.flush();

            assertEquals(0x01, in.readUnsignedByte());
            byte[] user = readExact(in, in.readUnsignedByte());
            assertEquals("alice", new String(user, StandardCharsets.US_ASCII));
            byte[] pass = readExact(in, in.readUnsignedByte());
            assertEquals("s3cr3t", new String(pass, StandardCharsets.US_ASCII));
            out.write(new byte[] { 0x01, 0x00 });
            out.flush();

            byte[] header = readExact(in, 4);
            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00, 0x04 }, header);
            assertArrayEquals(ipv6Bytes, readExact(in, 16));
            assertArrayEquals(new byte[] { 0x01, (byte) 0xBB }, readExact(in, 2));

            // Reply with IPv6 bound address
            out.write(new byte[] { 0x05, 0x00, 0x00, 0x04 });
            out.write(new byte[16]);
            out.write(new byte[] { 0x01, (byte) 0xBB });
            out.flush();
        })) {
            ProxySettings proxySettings = new ProxySettings(
                Proxy.Type.SOCKS,
                server.address(),
                new UserPassword("alice", "s3cr3t".toCharArray())
            );
            try (Socks5Socket socket = new Socks5Socket(proxySettings)) {
                AccessController.doPrivilegedChecked(() -> socket.connect(target, 5_000));
                assertEquals(target, socket.getRemoteSocketAddress());
                assertEquals(443, socket.getPort());
            }
        }
    }

    public void testConnectUserPasswordWithNullPassword() throws Exception {
        InetSocketAddress target = InetSocketAddress.createUnresolved("storage.googleapis.com", 443);

        try (MockSocks5Server server = new MockSocks5Server((in, out, latch) -> {
            assertArrayEquals(new byte[] { 0x05, 0x02, 0x00, 0x02 }, readExact(in, 4));
            out.write(new byte[] { 0x05, 0x02 });
            out.flush();

            assertArrayEquals(new byte[] { 0x01, 0x03, 'b', 'o', 'b', 0x00 }, readExact(in, 6));
            out.write(new byte[] { 0x01, 0x00 });
            out.flush();

            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00, 0x03 }, readExact(in, 4));
            byte[] host = readExact(in, in.readUnsignedByte());
            assertEquals("storage.googleapis.com", new String(host, StandardCharsets.US_ASCII));
            assertArrayEquals(new byte[] { 0x01, (byte) 0xBB }, readExact(in, 2));

            out.write(new byte[] { 0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x01, (byte) 0xBB });
            out.flush();
        })) {
            ProxySettings settings = new ProxySettings(Proxy.Type.SOCKS, server.address(), new UserPassword("bob", null));
            try (Socks5Socket socket = new Socks5Socket(settings)) {
                AccessController.doPrivilegedChecked(() -> socket.connect(target));
                assertEquals(target, socket.getRemoteSocketAddress());
            }
        }
    }

    public void testConnectPrivateTokenAuthUnresolvedIdnDomainAndDomainReply() throws Exception {
        byte[] token = "bearer-secret-token".getBytes(StandardCharsets.US_ASCII);
        InetSocketAddress target = InetSocketAddress.createUnresolved("xn--brln-3ya.example", 8080);

        try (MockSocks5Server server = new MockSocks5Server((in, out, latch) -> {
            assertArrayEquals(new byte[] { 0x05, 0x02, 0x00, (byte) 0x80 }, readExact(in, 4));
            // Any method in 0x80..0xFE is valid private token authentication
            out.write(new byte[] { 0x05, (byte) 0xFE });
            out.flush();

            assertEquals(0x01, in.readUnsignedByte());
            assertArrayEquals(token, readExact(in, in.readUnsignedByte()));
            out.write(new byte[] { 0x01, 0x00 });
            out.flush();

            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00, 0x03 }, readExact(in, 4));
            byte[] domain = readExact(in, in.readUnsignedByte());
            assertEquals("xn--brln-3ya.example", new String(domain, StandardCharsets.US_ASCII));
            assertArrayEquals(new byte[] { 0x1F, (byte) 0x90 }, readExact(in, 2));

            // Reply with DOMAIN_NAME bound address
            byte[] boundDomain = "proxy.local".getBytes(StandardCharsets.US_ASCII);
            out.write(new byte[] { 0x05, 0x00, 0x00, 0x03, (byte) boundDomain.length });
            out.write(boundDomain);
            out.write(new byte[] { 0x04, 0x38 });
            out.flush();
        })) {
            ProxySettings proxySettings = new ProxySettings(Proxy.Type.SOCKS, server.address(), new PrivateToken(token));
            try (Socks5Socket socket = new Socks5Socket(proxySettings)) {
                AccessController.doPrivilegedChecked(() -> socket.connect(target, 5_000));
                assertEquals(target, socket.getRemoteSocketAddress());
                assertNull(socket.getInetAddress());
                assertEquals(8080, socket.getPort());
            }
        }
    }

    public void testServerSelectsNoAuthWhenCredentialsConfigured() throws Exception {
        InetSocketAddress target = InetSocketAddress.createUnresolved("example.com", 80);

        try (MockSocks5Server server = new MockSocks5Server((in, out, latch) -> {
            assertArrayEquals(new byte[] { 0x05, 0x02, 0x00, 0x02 }, readExact(in, 4));
            out.write(new byte[] { 0x05, 0x00 });
            out.flush();

            assertArrayEquals(new byte[] { 0x05, 0x01, 0x00, 0x03 }, readExact(in, 4));
            readExact(in, in.readUnsignedByte() + 2);
            out.write(new byte[] { 0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 80 });
            out.flush();
        })) {
            ProxySettings settings = new ProxySettings(Proxy.Type.SOCKS, server.address(), new UserPassword("user", "pass".toCharArray()));
            try (Socks5Socket socket = new Socks5Socket(settings)) {
                AccessController.doPrivilegedChecked(() -> socket.connect(target, 5_000));
                assertEquals(target, socket.getRemoteSocketAddress());
            }
        }
    }

    public void testHandshakeAndAuthenticationErrors() throws Exception {
        InetSocketAddress target = InetSocketAddress.createUnresolved("example.com", 443);

        // Server rejects all methods (0xFF)
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x05, (byte) 0xFF });
            out.flush();
        }, SocketException.class, "SOCKS: no acceptable methods");

        // Wrong SOCKS version in greeting reply
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x04, 0x00 });
            out.flush();
        }, SocketException.class, "SOCKS: malformed reply from SOCKS server");

        // Premature EOF from server
        assertConnectFails(
            new None(),
            target,
            (in, out, latch) -> readExact(in, 3),
            SocketException.class,
            "SOCKS: malformed reply from server"
        );

        // Unsupported method selected (0x01 GSSAPI)
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x05, 0x01 });
            out.flush();
        }, SocketException.class, "SOCKS: unsupported authentication method: 1");

        // Server requires username/password when Auth.None is configured
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x05, 0x02 });
            out.flush();
        }, SocketException.class, "SOCKS: username/password authentication required but not provided");

        // Server requires private token when Auth.None is configured
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x05, (byte) 0x80 });
            out.flush();
        }, SocketException.class, "SOCKS: private token authentication required but not provided");

        // Authentication rejected by server (status != 0x00)
        assertConnectFails(new UserPassword("user", "wrong".toCharArray()), target, (in, out, latch) -> {
            readExact(in, 4);
            out.write(new byte[] { 0x05, 0x02 });
            out.flush();
            readExact(in, 12);
            out.write(new byte[] { 0x01, 0x01 });
            out.flush();
        }, SocketException.class, "SOCKS: authentication failed");

        // Field length > 255 bytes
        assertConnectFails(new PrivateToken(new byte[256]), target, (in, out, latch) -> {
            readExact(in, 4);
            out.write(new byte[] { 0x05, (byte) 0x80 });
            out.flush();
            latch.await(5, TimeUnit.SECONDS);
        }, SocketException.class, "SOCKS: invalid field length: 256");
    }

    public void testConnectReplyErrorsAndUnsupportedAddressType() throws Exception {
        InetSocketAddress target = InetSocketAddress.createUnresolved("example.com", 443);
        Object[][] errorCases = new Object[][] {
            { (byte) 0x01, "SOCKS: connect failed: general SOCKS server failure" },
            { (byte) 0x02, "SOCKS: connect failed: connection not allowed by ruleset" },
            { (byte) 0x03, "SOCKS: connect failed: network unreachable" },
            { (byte) 0x04, "SOCKS: connect failed: host unreachable" },
            { (byte) 0x05, "SOCKS: connect failed: connection refused" },
            { (byte) 0x06, "SOCKS: connect failed: TTL expired" },
            { (byte) 0x07, "SOCKS: connect failed: command not supported" },
            { (byte) 0x08, "SOCKS: connect failed: address type not supported" },
            { (byte) 0x09, "SOCKS: connect failed: unknown reply code (9)" } };

        for (Object[] errorCase : errorCases) {
            byte code = (byte) errorCase[0];
            String expectedMessage = (String) errorCase[1];
            assertConnectFails(new None(), target, (in, out, latch) -> {
                readExact(in, 3);
                out.write(new byte[] { 0x05, 0x00 });
                out.flush();
                readExact(in, 4);
                readExact(in, in.readUnsignedByte() + 2);
                out.write(new byte[] { 0x05, code, 0x00, 0x01 });
                out.flush();
            }, SocketException.class, expectedMessage);
        }

        // Unsupported bound address type in successful CONNECT reply
        assertConnectFails(new None(), target, (in, out, latch) -> {
            readExact(in, 3);
            out.write(new byte[] { 0x05, 0x00 });
            out.flush();
            readExact(in, 4);
            readExact(in, in.readUnsignedByte() + 2);
            out.write(new byte[] { 0x05, 0x00, 0x00, 0x09 });
            out.flush();
        }, IOException.class, "SOCKS: unsupported address type in reply: 9");
    }

    public void testConnectHandshakeTimeout() throws Exception {
        InetSocketAddress target = InetSocketAddress.createUnresolved("example.com", 443);

        try (MockSocks5Server server = new MockSocks5Server((in, out, releaseLatch) -> {
            readExact(in, 3);
            releaseLatch.await(10, TimeUnit.SECONDS);
        })) {
            ProxySettings settings = new ProxySettings(Proxy.Type.SOCKS, server.address(), new None());
            try (Socks5Socket socket = new Socks5Socket(settings)) {
                expectThrows(SocketTimeoutException.class, () -> AccessController.doPrivilegedChecked(() -> socket.connect(target, 100)));
            }
        }
    }

    private static <T extends IOException> void assertConnectFails(
        Auth auth,
        InetSocketAddress target,
        ServerHandler handler,
        Class<T> expectedException,
        String expectedMessage
    ) throws Exception {
        try (MockSocks5Server server = new MockSocks5Server(handler)) {
            ProxySettings settings = new ProxySettings(Proxy.Type.SOCKS, server.address(), auth);
            try (Socks5Socket socket = new Socks5Socket(settings)) {
                T ex = expectThrows(expectedException, () -> AccessController.doPrivilegedChecked(() -> socket.connect(target, 5_000)));
                assertEquals(expectedMessage, ex.getMessage());
            }
        }
    }

    private static byte[] readExact(DataInputStream in, int length) throws IOException {
        byte[] buf = new byte[length];
        in.readFully(buf);
        return buf;
    }

    @FunctionalInterface
    private interface ServerHandler {
        void handle(DataInputStream in, OutputStream out, CountDownLatch releaseLatch) throws Exception;
    }

    private static final class MockSocks5Server implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final Thread thread;
        private final CountDownLatch releaseLatch = new CountDownLatch(1);
        private final AtomicReference<Throwable> failure = new AtomicReference<>();

        MockSocks5Server(ServerHandler handler) throws IOException {
            this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            this.thread = new Thread(() -> {
                try (
                    Socket client = serverSocket.accept();
                    InputStream rawIn = client.getInputStream();
                    DataInputStream in = new DataInputStream(rawIn);
                    OutputStream out = client.getOutputStream()
                ) {
                    handler.handle(in, out, releaseLatch);
                } catch (Throwable t) {
                    if (serverSocket.isClosed() == false) {
                        failure.set(t);
                    }
                }
            }, "mock-socks5-server");
            this.thread.start();
        }

        InetSocketAddress address() {
            return new InetSocketAddress(serverSocket.getInetAddress(), serverSocket.getLocalPort());
        }

        @Override
        public void close() throws Exception {
            releaseLatch.countDown();
            serverSocket.close();
            thread.join(5_000);
            Throwable err = failure.get();
            if (err instanceof AssertionError assertionError) {
                throw assertionError;
            }
        }
    }
}
