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

package org.opensearch.http.netty4;

import org.apache.logging.log4j.Logger;
import org.opensearch.http.HttpHandlingSettings;
import org.opensearch.transport.NettyAllocator;
import org.opensearch.transport.NettyByteBufSizer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.CompressionOptions;
import io.netty.handler.codec.compression.StandardCompressionOptions;
import io.netty.handler.codec.compression.ZstdEncoder;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.timeout.ReadTimeoutHandler;

/**
 * The ordered stages every HTTP request channel is assembled from, whichever protocol carries it: an HTTP/1.1 connection,
 * an HTTP/2 stream or an HTTP/3 request stream.
 * <p>
 * Each stage owns the handler name, the handler construction and the handler lifetime (shared per channel initializer or
 * created per channel). The order of the stages is not decided here: every protocol entry point spells its own order out
 * as a chain of stage calls, with the protocol specific handlers ({@link Assembly#add(String, ChannelHandler)}) and the
 * plugin extension points in between.
 * <p>
 * The available stages of a request channel (the entry point determines their order):
 * <ol>
 *   <li>{@link Assembly#channelGuards()}: {@code byte_buf_sizer}, {@code read_timeout}</li>
 *   <li>{@link Assembly#headerVerifier(ChannelHandler)}: {@code header_verifier}, sees the request head before any content</li>
 *   <li>{@link Assembly#decompressor(ChannelHandler)}: request content decompression</li>
 *   <li>{@link Assembly#aggregator()}: {@code aggregator}, enforces the max content length</li>
 *   <li>{@link Assembly#responseCompressor()}: {@code encoder_compress}, only if compression is enabled</li>
 *   <li>{@link Assembly#requestDispatch()}: {@code request_creator}, {@code response_creator}, {@code pipelining}</li>
 * </ol>
 * followed by the request handler ({@code handler}).
 */
final class Netty4HttpPipelineStages {

    /** Where a stage puts its handlers, so that the same stages serve appended and anchored assembly alike. */
    @FunctionalInterface
    private interface Placement {
        void place(String name, ChannelHandler handler);
    }

    private final Logger logger;
    private final HttpHandlingSettings handlingSettings;
    private final int readTimeoutMillis;
    private final int maxCompositeBufferComponents;
    private final int pipeliningMaxEvents;
    private final Function<CompressionOptions[], HttpContentCompressor> compressorFactory;

    // Sharable handlers, one per channel initializer
    private final NettyByteBufSizer byteBufSizer = new NettyByteBufSizer();
    private final ChannelHandler requestCreator;
    private final Netty4HttpResponseCreator responseCreator = new Netty4HttpResponseCreator();

    /**
     * @param logger the logger of the transport, used by the pipelining handler
     * @param compressorFactory creates the response compressor out of the supported compression options, the only part
     *        of the response compression that differs between the protocols
     * @param requestCreator sharable handler that converts the aggregated request to the {@link Netty4HttpRequest}
     */
    Netty4HttpPipelineStages(
        Logger logger,
        HttpHandlingSettings handlingSettings,
        int readTimeoutMillis,
        int maxCompositeBufferComponents,
        int pipeliningMaxEvents,
        Function<CompressionOptions[], HttpContentCompressor> compressorFactory,
        ChannelHandler requestCreator
    ) {
        this.logger = logger;
        this.handlingSettings = handlingSettings;
        this.readTimeoutMillis = readTimeoutMillis;
        this.maxCompositeBufferComponents = maxCompositeBufferComponents;
        this.pipeliningMaxEvents = pipeliningMaxEvents;
        this.compressorFactory = compressorFactory;
        this.requestCreator = requestCreator;
    }

    /** Every stage is added at the end of the pipeline. */
    Assembly appendTo(ChannelPipeline pipeline) {
        return new Assembly(pipeline::addLast);
    }

    /** Every stage is added right before the {@code anchor}, behind anything that has been placed there already. */
    Assembly before(ChannelPipeline pipeline, String anchor) {
        return new Assembly((name, handler) -> pipeline.addBefore(anchor, name, handler));
    }

    /** The first handler replaces the {@code placeholder}, each one that follows is added right after its predecessor. */
    Assembly inPlaceOf(ChannelPipeline pipeline, ChannelHandler placeholder) {
        return new Assembly(new Placement() {
            private String previous;

            @Override
            public void place(String name, ChannelHandler handler) {
                if (previous == null) {
                    pipeline.replace(placeholder, name, handler);
                } else {
                    pipeline.addAfter(previous, name, handler);
                }
                previous = name;
            }
        });
    }

    /**
     * Adds stages to a single pipeline, in the order of the calls. Since a stage is in place before the arguments of the
     * next call are evaluated, the extension points passed along as arguments are invoked in the order of the calls as well:
     * the decompressor is not created before the header verifier has been added, for one. Keep the invocations of the
     * extension points inline for that reason, hoisting them to local variables changes what the extensions observe.
     */
    final class Assembly {
        private final Placement placement;

        private Assembly(Placement placement) {
            this.placement = placement;
        }

        /** A handler specific to the protocol or supplied by an extension point, like the codec or the request handler. */
        Assembly add(String name, ChannelHandler handler) {
            placement.place(name, handler);
            return this;
        }

        Assembly channelGuards() {
            return add("byte_buf_sizer", byteBufSizer).add(
                "read_timeout",
                new ReadTimeoutHandler(readTimeoutMillis, TimeUnit.MILLISECONDS)
            );
        }

        Assembly headerVerifier(ChannelHandler headerVerifier) {
            return add("header_verifier", headerVerifier);
        }

        Assembly decompressor(ChannelHandler handler) {
            return add("decoder_compress", handler);
        }

        // Preserve the historical name on HTTP/2 stream pipelines.
        Assembly http2Decompressor(ChannelHandler handler) {
            return add("decoder_decompress", handler);
        }

        /** The only place where the request content is aggregated and its max length is enforced. */
        Assembly aggregator() {
            final HttpObjectAggregator aggregator = new HttpObjectAggregator(handlingSettings.getMaxContentLength());
            aggregator.setMaxCumulationBufferComponents(maxCompositeBufferComponents);
            return add("aggregator", aggregator);
        }

        Assembly responseCompressor() {
            if (handlingSettings.isCompression()) {
                add("encoder_compress", compressorFactory.apply(compressionOptions(handlingSettings.getCompressionLevel())));
            }
            return this;
        }

        Assembly requestDispatch() {
            return add("request_creator", requestCreator).add("response_creator", responseCreator)
                .add("pipelining", new Netty4HttpPipeliningHandler(logger, pipeliningMaxEvents));
        }
    }

    /**
     * Copy of {@link HttpContentCompressor} default compression options with ZSTD excluded:
     * although zstd-jni is on the classpath, {@link ZstdEncoder} requires direct buffers support
     * which by default {@link NettyAllocator} does not provide.
     *
     * @param compressionLevel
     *        {@code 1} yields the fastest compression and {@code 9} yields the
     *        best compression.  {@code 0} means no compression.  The default
     *        compression level is {@code 6}.
     *
     * @return default compression options
     */
    private static CompressionOptions[] compressionOptions(int compressionLevel) {
        // The defaults of HttpContentCompressor: 15 window bits (the size of the history buffer) and memory level 8
        final int windowBits = 15;
        final int memLevel = 8;

        final List<CompressionOptions> options = new ArrayList<CompressionOptions>(4);
        options.add(StandardCompressionOptions.gzip(compressionLevel, windowBits, memLevel));
        options.add(StandardCompressionOptions.deflate(compressionLevel, windowBits, memLevel));
        options.add(StandardCompressionOptions.snappy());

        if (Brotli.isAvailable()) {
            options.add(StandardCompressionOptions.brotli());
        }

        return options.toArray(new CompressionOptions[0]);
    }
}
