/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http.reactor.netty4;

import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.transport.TransportAddress;
import org.opensearch.http.HttpRequest;
import org.opensearch.http.HttpServerTransport;
import org.opensearch.rest.BytesRestResponse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.zip.GZIPOutputStream;

import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import reactor.netty.http.HttpProtocol;

import static org.opensearch.core.rest.RestStatus.OK;
import static org.opensearch.http.TestDispatcherBuilder.dispatcherBuilderWithDefaults;
import static org.opensearch.test.OpenSearchTestCase.randomFrom;
import static org.opensearch.test.OpenSearchTestCase.randomIntBetween;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Helpers shared by the {@link ReactorNetty4HttpServerTransport} tests that check how {@code http.max_content_length}
 * is enforced, over plain and secure connections.
 */
public final class MaxContentLengthTestUtils {

    private MaxContentLengthTestUtils() {}

    /**
     * Starts the transport created by {@code transportFactory} with a dispatcher that records what it receives, sends
     * {@code content} once over each of the given protocols with a client created by {@code clientFactory}, and checks
     * the response status and, when the request is expected to be dispatched, what the server received.
     *
     * @param transportFactory creates the transport under test for the given dispatcher
     * @param protocols the protocols to send the request over
     * @param clientFactory creates a client for the given protocol
     * @param content the request body, as sent on the wire
     * @param gzip whether the request body is gzip-encoded
     * @param chunked whether the request body is sent in chunks without a content length
     * @param expectedStatus the expected response status
     * @param expectedDispatchedContentLength the expected (decoded) body length when the request is dispatched
     */
    public static void runMaxContentLengthTest(
        Function<HttpServerTransport.Dispatcher, ReactorNetty4HttpServerTransport> transportFactory,
        HttpProtocol[] protocols,
        Function<HttpProtocol, ReactorHttpClient> clientFactory,
        byte[] content,
        boolean gzip,
        boolean chunked,
        HttpResponseStatus expectedStatus,
        int expectedDispatchedContentLength
    ) throws InterruptedException {
        final AtomicInteger dispatched = new AtomicInteger();
        final AtomicInteger dispatchedContentLength = new AtomicInteger(-1);
        final AtomicReference<HttpRequest.HttpVersion> dispatchedProtocol = new AtomicReference<>();
        final AtomicReference<String> dispatchedContentLengthHeader = new AtomicReference<>();
        final HttpServerTransport.Dispatcher dispatcher = dispatcherBuilderWithDefaults().withDispatchRequest(
            (request, channel, threadContext) -> {
                dispatched.incrementAndGet();
                dispatchedContentLength.set(request.content().length());
                dispatchedProtocol.set(request.getHttpRequest().protocolVersion());
                dispatchedContentLengthHeader.set(request.header(HttpHeaderNames.CONTENT_LENGTH.toString()));
                channel.sendResponse(new BytesRestResponse(OK, BytesRestResponse.TEXT_CONTENT_TYPE, new BytesArray("done")));
            }
        ).build();

        try (ReactorNetty4HttpServerTransport transport = transportFactory.apply(dispatcher)) {
            transport.start();
            final TransportAddress remoteAddress = randomFrom(transport.boundAddress().boundAddresses());

            // Cover each protocol explicitly instead of relying on a random protocol choice
            for (HttpProtocol protocol : protocols) {
                dispatched.set(0);
                dispatchedContentLength.set(-1);
                dispatchedProtocol.set(null);
                dispatchedContentLengthHeader.set(null);

                try (ReactorHttpClient client = clientFactory.apply(protocol)) {
                    final FullHttpRequest request = new DefaultFullHttpRequest(
                        HttpVersion.HTTP_1_1,
                        HttpMethod.POST,
                        "/",
                        Unpooled.wrappedBuffer(content)
                    );
                    request.headers().set(HttpHeaderNames.HOST, "localhost");
                    request.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
                    if (gzip) {
                        request.headers().set(HttpHeaderNames.CONTENT_ENCODING, HttpHeaderValues.GZIP);
                    }

                    final FullHttpResponse response;
                    if (chunked) {
                        response = client.sendChunked(remoteAddress.address(), request, chunks(content, randomIntBetween(2, 16)));
                    } else {
                        HttpUtil.setContentLength(request, content.length);
                        response = client.send(remoteAddress.address(), request);
                    }
                    try {
                        assertThat("protocol " + protocol, response.status(), equalTo(expectedStatus));
                    } finally {
                        response.release();
                    }
                }

                if (expectedStatus == HttpResponseStatus.OK) {
                    if (chunked) {
                        // Make sure the body really arrived without a content length (so it went through the consumer's check)
                        assertThat("protocol " + protocol, dispatchedContentLengthHeader.get(), nullValue());
                    }
                    assertThat("protocol " + protocol, dispatched.get(), equalTo(1));
                    assertThat("protocol " + protocol, dispatchedContentLength.get(), equalTo(expectedDispatchedContentLength));
                    assertThat(
                        "protocol " + protocol,
                        dispatchedProtocol.get(),
                        equalTo(protocol == HttpProtocol.HTTP11 ? HttpRequest.HttpVersion.HTTP_1_1 : HttpRequest.HttpVersion.HTTP_2_0)
                    );
                } else {
                    assertThat("protocol " + protocol, dispatched.get(), equalTo(0));
                }
            }
        }
    }

    /**
     * Returns the given content compressed with gzip.
     */
    public static byte[] gzip(byte[] content) throws IOException {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(bytes)) {
            out.write(content);
        }
        return bytes.toByteArray();
    }

    /**
     * Splits the given content into (at most) {@code count} chunks of about the same size.
     */
    public static List<byte[]> chunks(byte[] content, int count) {
        final List<byte[]> chunks = new ArrayList<>(count);
        final int chunkSize = (content.length + count - 1) / count;
        for (int offset = 0; offset < content.length; offset += chunkSize) {
            chunks.add(Arrays.copyOfRange(content, offset, Math.min(content.length, offset + chunkSize)));
        }
        return chunks;
    }
}
