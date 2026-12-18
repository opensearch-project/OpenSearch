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
import org.opensearch.http.HttpServerTransport;
import org.opensearch.http.NullDispatcher;
import org.opensearch.plugins.SecureHttpTransportSettingsProvider;
import org.opensearch.plugins.TransportExceptionHandler;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.SharedGroupFactory;
import org.junit.After;
import org.junit.Before;

import javax.net.ssl.SSLEngine;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http2.DefaultHttp2Headers;
import io.netty.handler.codec.http2.DefaultHttp2HeadersFrame;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2StreamChannel;
import io.netty.handler.codec.http2.Http2StreamChannelBootstrap;
import io.netty.handler.codec.http2.Http2StreamFrameToHttpObjectCodec;
import io.netty.handler.logging.LoggingHandler;

/**
 * Pins down what plugins and subclasses observe of the request pipelines on every protocol entry point: the names and the
 * order of the handlers, the moment the extension points are invoked at and the place the handlers of a plugin end up at.
 */
public class Netty4HttpPipelineOrderTests extends OpenSearchTestCase {

    private ThreadPool threadPool;

    @Before
    public void setup() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void shutdown() {
        terminate(threadPool);
    }

    public void testCleartextHttp1IsAssembledOnFirstRequestAroundPluginHandlers() {
        assertCleartextHttp1(true);
    }

    public void testCleartextHttp1WithoutCompression() {
        assertCleartextHttp1(false);
    }

    private void assertCleartextHttp1(boolean compression) {
        final ObservingTransport transport = new ObservingTransport(settings(compression), true);
        final EmbeddedChannel channel = new EmbeddedChannel(transport.configureServerChannelHandler());
        try {
            // Nothing but the guards and the protocol negotiation until the client turns out to talk HTTP/1.1
            assertEquals(List.of("byte_buf_sizer", "read_timeout"), namedHandlers(channel.pipeline()));
            assertEquals(List.of(), transport.events);

            channel.writeInbound(request("/first", "one"));
            channel.writeInbound(request("/second", "two"));
            channel.checkException();

            final List<String> expected = new ArrayList<>(
                List.of("byte_buf_sizer", "read_timeout", "header_verifier", "decoder_compress", "aggregator")
            );
            if (compression) {
                expected.add("encoder_compress");
            }
            // The plugin asked to be placed before the request handler while the pipeline was still being assembled
            expected.addAll(List.of("plugin", "request_creator", "response_creator", "pipelining", "handler"));
            assertEquals(expected, namedHandlers(channel.pipeline()));

            assertEquals(
                List.of(
                    "getRequestHandler",
                    "handler added",
                    "createHeaderVerifier",
                    "header_verifier added",
                    "createDecompressor",
                    // the first request is replayed through the handlers it has caused to be added
                    "plugin read /first",
                    "dispatched /first:one:0",
                    "plugin read /second",
                    "dispatched /second:two:1"
                ),
                transport.events
            );
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testNegotiatedHttp1() {
        assertNegotiatedHttp1(true);
    }

    public void testNegotiatedHttp1WithoutCompression() {
        assertNegotiatedHttp1(false);
    }

    private void assertNegotiatedHttp1(boolean compression) {
        final ObservingTransport transport = new ObservingTransport(settings(compression), false);
        final EmbeddedChannel channel = new EmbeddedChannel();
        try {
            // What the TLS transport does once HTTP/1.1 is negotiated (or no ALPN took place at all)
            transport.newChannelHandler().configureDefaultHttpPipeline(channel.pipeline());

            assertEquals(
                expectedHandlers(
                    compression,
                    "decoder",
                    "header_verifier",
                    "decoder_compress",
                    "encoder",
                    "aggregator",
                    "encoder_compress",
                    "request_creator",
                    "response_creator",
                    "pipelining",
                    "handler"
                ),
                namedHandlers(channel.pipeline())
            );
            assertEquals(List.of("createHeaderVerifier", "header_verifier added", "createDecompressor"), transport.events);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testHttp2PriorKnowledgeStream() {
        assertHttp2PriorKnowledgeStream(true);
    }

    public void testHttp2PriorKnowledgeStreamWithoutCompression() {
        assertHttp2PriorKnowledgeStream(false);
    }

    private void assertHttp2PriorKnowledgeStream(boolean compression) {
        final ObservingTransport transport = new ObservingTransport(settings(compression), false);
        final EmbeddedChannel server = new EmbeddedChannel(transport.configureServerChannelHandler());
        final EmbeddedChannel client = new EmbeddedChannel(
            Http2FrameCodecBuilder.forClient().build(),
            new Http2MultiplexHandler(new ChannelInboundHandlerAdapter())
        );
        try {
            final Http2StreamChannel stream = new Http2StreamChannelBootstrap(client).handler(new ChannelInboundHandlerAdapter())
                .open()
                .syncUninterruptibly()
                .getNow();
            stream.writeAndFlush(
                new DefaultHttp2HeadersFrame(
                    new DefaultHttp2Headers().method("GET").scheme("http").authority("localhost").path("/h2"),
                    true
                )
            ).syncUninterruptibly();
            for (Object bytes = client.readOutbound(); bytes != null; bytes = client.readOutbound()) {
                server.writeInbound(bytes);
            }
            server.runPendingTasks();
            server.checkException();

            // The connection carries no request handlers, each stream has got its own
            assertEquals(List.of("byte_buf_sizer", "read_timeout"), namedHandlers(server.pipeline()));

            final ChannelPipeline streamPipeline = transport.requestPipeline;
            assertNotSame(server.pipeline(), streamPipeline);
            assertTrue(streamPipeline.first() instanceof LoggingHandler);
            assertEquals(Http2StreamFrameToHttpObjectCodec.class, streamPipeline.get(streamPipeline.names().get(1)).getClass());
            // The stream differs from HTTP/1.1 by the name of the decompressor and by compressing ahead of the aggregator
            assertEquals(
                expectedHandlers(
                    compression,
                    "byte_buf_sizer",
                    "read_timeout",
                    "header_verifier",
                    "decoder_decompress",
                    "encoder_compress",
                    "aggregator",
                    "request_creator",
                    "response_creator",
                    "pipelining",
                    "handler"
                ),
                namedHandlers(streamPipeline)
            );
            assertEquals(
                List.of(
                    "createHeaderVerifier",
                    "header_verifier added",
                    "createDecompressor",
                    "getRequestHandler",
                    "handler added",
                    "dispatched /h2::0"
                ),
                transport.events
            );
        } finally {
            client.finishAndReleaseAll();
            server.finishAndReleaseAll();
        }
    }

    public void testHttp3RequestStream() {
        assertHttp3RequestStream(true);
    }

    public void testHttp3RequestStreamWithoutCompression() {
        assertHttp3RequestStream(false);
    }

    private void assertHttp3RequestStream(boolean compression) {
        final List<String> events = new ArrayList<>();
        final Settings nodeSettings = settings(compression);
        final SecureHttpTransportSettingsProvider secureSettingsProvider = new SecureHttpTransportSettingsProvider() {
            @Override
            public Optional<TransportExceptionHandler> buildHttpServerExceptionHandler(Settings settings, HttpServerTransport transport) {
                return Optional.empty();
            }

            @Override
            public Optional<SSLEngine> buildSecureHttpServerEngine(Settings settings, HttpServerTransport transport) {
                return Optional.empty();
            }
        };
        final class ObservingHttp3Transport extends Netty4Http3ServerTransport {
            ObservingHttp3Transport() {
                super(
                    nodeSettings,
                    new NetworkService(List.of()),
                    new MockBigArrays(new MockPageCacheRecycler(nodeSettings), new NoneCircuitBreakerService()),
                    Netty4HttpPipelineOrderTests.this.threadPool,
                    xContentRegistry(),
                    new NullDispatcher(),
                    new ClusterSettings(nodeSettings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    new SharedGroupFactory(nodeSettings),
                    secureSettingsProvider,
                    NoopTracer.INSTANCE
                );
            }

            HttpChannelHandler newChannelHandler() {
                return new HttpChannelHandler(this, handlingSettings);
            }

            @Override
            protected ChannelInboundHandlerAdapter createHeaderVerifier() {
                events.add("createHeaderVerifier");
                return new ChannelInboundHandlerAdapter() {
                    @Override
                    public void handlerAdded(ChannelHandlerContext ctx) {
                        events.add("header_verifier added");
                    }
                };
            }

            @Override
            protected ChannelInboundHandlerAdapter createDecompressor() {
                events.add("createDecompressor");
                return super.createDecompressor();
            }
        }

        final EmbeddedChannel channel = new EmbeddedChannel();
        try {
            new ObservingHttp3Transport().newChannelHandler().configurePipeline(channel);

            assertEquals(
                expectedHandlers(
                    compression,
                    "header_verifier",
                    "decoder_compress",
                    "aggregator",
                    "encoder_compress",
                    "request_creator",
                    "response_creator",
                    "pipelining",
                    "handler"
                ),
                namedHandlers(channel.pipeline())
            );
            if (compression) {
                assertEquals(HttpContentCompressor.class, channel.pipeline().get("encoder_compress").getClass());
            }
            assertEquals(Netty4Http3RequestCreator.class, channel.pipeline().get("request_creator").getClass());
            assertEquals(List.of("createHeaderVerifier", "header_verifier added", "createDecompressor"), events);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static List<String> expectedHandlers(boolean compression, String... names) {
        final List<String> expected = new ArrayList<>(List.of(names));
        if (compression == false) {
            assertTrue(expected.remove("encoder_compress"));
        }
        return expected;
    }

    private static Settings settings(boolean compression) {
        return Settings.builder().put("http.port", "0").put("http.compression", compression).build();
    }

    private static Object request(String uri, String content) {
        return Unpooled.copiedBuffer(
            "POST " + uri + " HTTP/1.1\r\nHost: localhost\r\nContent-Length: " + content.length() + "\r\n\r\n" + content,
            StandardCharsets.US_ASCII
        );
    }

    /** The handlers added under an explicit name, the ones extensions are able to refer to. */
    private static List<String> namedHandlers(ChannelPipeline pipeline) {
        return pipeline.names().stream().filter(name -> name.contains("#") == false).collect(Collectors.toList());
    }

    /**
     * Records the invocations of the extension points along with the additions of the handlers they supply. If asked to, the
     * header verifier acts as a plugin that places its own handler before the request handler as soon as it is added itself.
     */
    private class ObservingTransport extends Netty4HttpServerTransport {
        private final List<String> events = new ArrayList<>();
        private final boolean addsPluginHandler;
        private ChannelPipeline requestPipeline;

        ObservingTransport(Settings settings, boolean addsPluginHandler) {
            super(
                settings,
                new NetworkService(List.of()),
                new MockBigArrays(new MockPageCacheRecycler(settings), new NoneCircuitBreakerService()),
                Netty4HttpPipelineOrderTests.this.threadPool,
                xContentRegistry(),
                new NullDispatcher(),
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                new SharedGroupFactory(settings),
                NoopTracer.INSTANCE
            );
            this.addsPluginHandler = addsPluginHandler;
        }

        HttpChannelHandler newChannelHandler() {
            return new HttpChannelHandler(this, handlingSettings) {
                @Override
                public ChannelHandler getRequestHandler() {
                    events.add("getRequestHandler");
                    return new ChannelInboundHandlerAdapter() {
                        @Override
                        public void handlerAdded(ChannelHandlerContext ctx) {
                            events.add("handler added");
                        }

                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) {
                            final HttpPipelinedRequest request = (HttpPipelinedRequest) msg;
                            try {
                                events.add(
                                    "dispatched " + request.uri() + ":" + request.content().utf8ToString() + ":" + request.getSequence()
                                );
                            } finally {
                                request.release();
                            }
                        }
                    };
                }
            };
        }

        @Override
        public ChannelHandler configureServerChannelHandler() {
            return newChannelHandler();
        }

        @Override
        protected ChannelInboundHandlerAdapter createHeaderVerifier() {
            events.add("createHeaderVerifier");
            return new ChannelInboundHandlerAdapter() {
                @Override
                public void handlerAdded(ChannelHandlerContext ctx) {
                    events.add("header_verifier added");
                    requestPipeline = ctx.pipeline();
                    if (addsPluginHandler) {
                        ctx.pipeline().addBefore("handler", "plugin", new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                // The content is complete by the time it gets here
                                events.add("plugin read " + ((FullHttpRequest) msg).uri());
                                ctx.fireChannelRead(msg);
                            }
                        });
                    }
                }
            };
        }

        @Override
        protected ChannelInboundHandlerAdapter createDecompressor() {
            events.add("createDecompressor");
            return super.createDecompressor();
        }
    }
}
