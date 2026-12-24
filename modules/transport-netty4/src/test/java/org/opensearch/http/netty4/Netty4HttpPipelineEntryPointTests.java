/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http.netty4;

import org.opensearch.common.network.NetworkService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.MockBigArrays;
import org.opensearch.common.util.MockPageCacheRecycler;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.http.HttpPipelinedRequest;
import org.opensearch.http.NullDispatcher;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.SharedGroupFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http2.DefaultHttp2Headers;
import io.netty.handler.codec.http2.DefaultHttp2HeadersFrame;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2StreamChannel;
import io.netty.handler.codec.http2.Http2StreamChannelBootstrap;

public class Netty4HttpPipelineEntryPointTests extends OpenSearchTestCase {
    public void testCleartextNegotiationReplaysFirstRequestThroughPlugin() throws Exception {
        assertCleartextRequests(false);
    }

    public void testCleartextNegotiationWithResponseCompression() throws Exception {
        assertCleartextRequests(true);
    }

    public void testHttp2PriorKnowledgeInitializesStreamAndPreservesParentPipeline() throws Exception {
        Settings settings = Settings.builder().put("http.port", "0").build();
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ObservingTransport transport = new ObservingTransport(settings, threadPool, true)) {
            EmbeddedChannel server = new EmbeddedChannel(transport.configureServerChannelHandler());
            server.pipeline().addLast("parent_marker", transport.parentMarker);
            EmbeddedChannel client = new EmbeddedChannel(
                Http2FrameCodecBuilder.forClient().build(),
                new Http2MultiplexHandler(new ChannelInboundHandlerAdapter())
            );
            try {
                Http2StreamChannel stream = new Http2StreamChannelBootstrap(client).handler(new ChannelInboundHandlerAdapter())
                    .open()
                    .syncUninterruptibly()
                    .getNow();
                stream.writeAndFlush(
                    new DefaultHttp2HeadersFrame(
                        new DefaultHttp2Headers().method("GET").scheme("http").authority("localhost").path("/http2"),
                        true
                    )
                ).syncUninterruptibly();
                Object bytes;
                while ((bytes = client.readOutbound()) != null) {
                    server.writeInbound(bytes);
                }
                server.runPendingTasks();
                server.checkException();
                assertEquals(List.of("/http2"), transport.verifiedUris);
                assertEquals(List.of("/http2::0"), transport.deliveredRequests);
                assertEquals(
                    List.of("verifier_factory", "verifier_added", "decompressor_factory", "get_handler", "handler_added"),
                    transport.events
                );
                assertNull(server.pipeline().get("header_verifier"));
                assertNotNull(transport.streamPipeline.get("decoder_decompress"));
                assertNotNull(transport.streamPipeline.get("aggregator"));
            } finally {
                client.finishAndReleaseAll();
                server.finishAndReleaseAll();
            }
        } finally {
            terminate(threadPool);
        }
    }

    private void assertCleartextRequests(boolean compression) throws Exception {
        Settings settings = Settings.builder().put("http.port", "0").put("http.compression", compression).build();
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ObservingTransport transport = new ObservingTransport(settings, threadPool)) {
            EmbeddedChannel channel = new EmbeddedChannel(transport.configureServerChannelHandler());
            ByteBuf first = Unpooled.copiedBuffer(
                "POST /first HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\none",
                StandardCharsets.US_ASCII
            );
            ByteBuf second = Unpooled.copiedBuffer(
                "POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\ntwo",
                StandardCharsets.US_ASCII
            );
            try {
                assertNull(channel.pipeline().get("header_verifier"));
                assertNull(channel.pipeline().get("handler"));
                assertTrue(transport.events.isEmpty());
                channel.writeInbound(first);
                channel.writeInbound(second);
                channel.checkException();
                assertEquals(List.of("/first", "/second"), transport.verifiedUris);
                assertEquals(List.of("/first:one:0", "/second:two:1"), transport.deliveredRequests);
                assertEquals(
                    List.of("get_handler", "handler_added", "verifier_factory", "verifier_added", "decompressor_factory"),
                    transport.events
                );
                List<String> names = channel.pipeline().names();
                assertTrue(names.indexOf("aggregator") < names.indexOf("plugin"));
                assertTrue(names.indexOf("plugin") < names.indexOf("request_creator"));
                assertTrue(names.indexOf("request_creator") < names.indexOf("response_creator"));
                assertTrue(names.indexOf("response_creator") < names.indexOf("pipelining"));
                assertTrue(names.indexOf("pipelining") < names.indexOf("handler"));
                assertEquals(compression, channel.pipeline().get("encoder_compress") != null);
                assertEquals(2, transport.pluginRequests.size());
                transport.pluginRequests.forEach(request -> assertEquals(0, request.refCnt()));
            } finally {
                channel.finishAndReleaseAll();
            }
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
        } finally {
            terminate(threadPool);
        }
    }

    private class ObservingTransport extends Netty4HttpServerTransport {
        private final List<String> events = new ArrayList<>();
        private final List<String> verifiedUris = new ArrayList<>();
        private final List<String> deliveredRequests = new ArrayList<>();
        private final List<FullHttpRequest> pluginRequests = new ArrayList<>();
        private final ChannelHandler parentMarker = new ChannelInboundHandlerAdapter();
        private final boolean http2;
        private ChannelPipeline streamPipeline;

        ObservingTransport(Settings settings, ThreadPool threadPool) {
            this(settings, threadPool, false);
        }

        ObservingTransport(Settings settings, ThreadPool threadPool, boolean http2) {
            super(
                settings,
                new NetworkService(List.of()),
                new MockBigArrays(new MockPageCacheRecycler(settings), new NoneCircuitBreakerService()),
                threadPool,
                xContentRegistry(),
                new NullDispatcher(),
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                new SharedGroupFactory(settings),
                NoopTracer.INSTANCE
            );
            this.http2 = http2;
        }

        @Override
        public ChannelHandler configureServerChannelHandler() {
            return new HttpChannelHandler(this, handlingSettings) {
                @Override
                public ChannelHandler getRequestHandler() {
                    events.add("get_handler");
                    if (http2) {
                        assertNotNull(streamPipeline.get("request_creator"));
                        assertNotNull(streamPipeline.get("response_creator"));
                        assertNotNull(streamPipeline.get("pipelining"));
                    }
                    return new ChannelInboundHandlerAdapter() {
                        @Override
                        public void handlerAdded(ChannelHandlerContext context) {
                            events.add("handler_added");
                            if (http2) {
                                assertNotNull(context.pipeline().get("header_verifier"));
                                Netty4HttpChannel httpChannel = context.channel().attr(HTTP_CHANNEL_KEY).get();
                                assertSame(parentMarker, httpChannel.get("parent_marker", ChannelHandler.class).orElseThrow());
                            } else {
                                assertNull(context.pipeline().get("header_verifier"));
                                assertNull(context.pipeline().get("request_creator"));
                            }
                        }

                        @Override
                        public void channelRead(ChannelHandlerContext context, Object message) {
                            HttpPipelinedRequest request = (HttpPipelinedRequest) message;
                            try {
                                deliveredRequests.add(request.uri() + ":" + request.content().utf8ToString() + ":" + request.getSequence());
                            } finally {
                                request.release();
                            }
                        }
                    };
                }
            };
        }

        @Override
        protected ChannelInboundHandlerAdapter createHeaderVerifier() {
            events.add("verifier_factory");
            return new ChannelInboundHandlerAdapter() {
                @Override
                public void handlerAdded(ChannelHandlerContext context) {
                    events.add("verifier_added");
                    if (http2) {
                        streamPipeline = context.pipeline();
                        assertNull(context.pipeline().get("handler"));
                        return;
                    }
                    assertNotNull(context.pipeline().get("handler"));
                    context.pipeline().addBefore("handler", "plugin", new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext context, Object message) {
                            FullHttpRequest request = (FullHttpRequest) message;
                            assertTrue(request.refCnt() > 0);
                            pluginRequests.add(request);
                            context.fireChannelRead(message);
                        }
                    });
                }

                @Override
                public void channelRead(ChannelHandlerContext context, Object message) {
                    if (message instanceof HttpRequest request) {
                        verifiedUris.add(request.uri());
                    }
                    context.fireChannelRead(message);
                }
            };
        }

        @Override
        protected ChannelInboundHandlerAdapter createDecompressor() {
            events.add("decompressor_factory");
            return super.createDecompressor();
        }
    }
}
