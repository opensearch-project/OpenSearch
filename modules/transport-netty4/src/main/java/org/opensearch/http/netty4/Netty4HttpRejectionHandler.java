/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http.netty4;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.ExceptionsHelper;
import org.opensearch.common.util.concurrent.FutureUtils;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DuplexChannel;
import io.netty.channel.socket.SocketChannelConfig;
import io.netty.handler.codec.http.HttpExpectationFailedEvent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.ScheduledFuture;

/**
 * Delivers an HTTP/1 response sent while its connection's request is still arriving before the connection closes.
 * <p>
 * Closing a socket that still has request data to read can reset the connection and discard a response the client has
 * not read yet, as described in RFC 9112 section 9.6. The guards from {@link #newHttpHandler()} sit in front of the HTTP
 * aggregation stages and leave every decision about what to answer, and whether to close, to the handlers behind them.
 * They replace an immediate close with a staged one in two cases, whatever the status of the response:
 * <ul>
 * <li>the end of a response that announces {@code Connection: close} is written while a request is arriving, or</li>
 * <li>a close is requested while a request is arriving and a final response has been written since it began.</li>
 * </ul>
 * A close with no response, and a close after the request has ended, stay immediate.
 * <p>
 * For a staged close this handler is installed before TLS and HTTP decoding. It discards remaining input, defers
 * pipeline closes, and enables input half-closure so a client FIN cannot interrupt delivery. Response write, TLS
 * {@code close_notify}, and TCP output shutdown run in order under one hard {@link #WRITE_TIMEOUT_NANOS} deadline,
 * including their completion callbacks. The connection then drains until peer EOF, {@link #DRAIN_IDLE_NANOS} of
 * inactivity, or {@link #DRAIN_MAX_NANOS} total.
 */
final class Netty4HttpRejectionHandler extends ChannelDuplexHandler {

    static final String NAME = "http_rejection";
    private static final Logger logger = LogManager.getLogger(Netty4HttpRejectionHandler.class);

    private static final long WRITE_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);
    // Match the defaults of NGINX's lingering_timeout and lingering_time.
    private static final long DRAIN_IDLE_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final long DRAIN_MAX_NANOS = TimeUnit.SECONDS.toNanos(30);

    private final BooleanSupplier transportRunning;
    // What the guards have seen of the request being read, and of the responses written since it began.
    private boolean requestArriving;
    private boolean closeAnnounced;
    private ChannelPromise earlyResponse;
    private ChannelHandlerContext context;
    private String operation;
    private boolean draining;
    private boolean closed;
    private ScheduledFuture<?> timer;

    Netty4HttpRejectionHandler(BooleanSupplier transportRunning) {
        this.transportRunning = transportRunning;
    }

    /** Shares one connection's state across its HTTP stages; any of them can start the staged close. */
    ChannelHandler newHttpHandler() {
        return new ChannelDuplexHandler() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                if (context != null) {
                    // Already decoded from input read before the staged close began, including pipelined requests.
                    ReferenceCountUtil.release(msg);
                    return;
                }
                // Update before forwarding: the handlers behind this one respond, and close, from inside the call.
                if (msg instanceof HttpRequest) {
                    requestArriving = true;
                    closeAnnounced = false;
                    earlyResponse = null;
                }
                if (msg instanceof LastHttpContent) {
                    requestArriving = false;
                }
                ctx.fireChannelRead(msg);
            }

            @Override
            public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
                if (evt instanceof HttpExpectationFailedEvent) {
                    // The decoder expects a new request, not the body of the one whose expectation failed.
                    requestArriving = false;
                }
                ctx.fireUserEventTriggered(evt);
            }

            @Override
            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                if (context == null) {
                    ctx.fireExceptionCaught(cause);
                } else {
                    ExceptionsHelper.maybeDieOnAnotherThread(cause);
                    logger.debug("ignoring exception on a connection that is closing after an early response", cause);
                }
            }

            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (context == null && requestArriving && msg instanceof HttpObject && isInterim(msg) == false) {
                    if (msg instanceof HttpResponse response) {
                        // The header itself: an HTTP/1.0 response without one does not say whether a close follows.
                        closeAnnounced = response.headers().containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE, true);
                    }
                    earlyResponse = promise = promise.unvoid();
                    if (closeAnnounced && msg instanceof LastHttpContent && ctx.channel() instanceof DuplexChannel channel) {
                        // The close this response announces would otherwise race with the rest of the request.
                        closeAfter(channel, promise);
                    }
                }
                ctx.write(msg, promise);
            }

            @Override
            public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
                if (context == null
                    && requestArriving
                    && earlyResponse != null
                    && transportRunning.getAsBoolean()
                    && ctx.channel().isActive()
                    && ctx.channel() instanceof DuplexChannel channel) {
                    ctx.flush();
                    closeAfter(channel, earlyResponse);
                }
                if (context == null) {
                    ctx.close(promise);
                } else {
                    // Straight to the handler at the head of the pipeline, which defers this close unless the transport is
                    // stopping. SslHandler, in between, would time out a close it cannot finish and ignore any later one.
                    Netty4HttpRejectionHandler.this.close(context, promise);
                }
            }
        };
    }

    private static boolean isInterim(Object msg) {
        return msg instanceof HttpResponse response && response.status().codeClass() == HttpStatusClass.INFORMATIONAL;
    }

    /** Installs close protection for a response that is being, or has been, written. Its promise bounds the delivery lifecycle. */
    void closeAfter(DuplexChannel channel, ChannelPromise response) {
        assert channel.eventLoop().inEventLoop();
        // First, in front of TLS: every close() requested behind this handler reaches it before the socket, and the input
        // it discards is neither decrypted nor decoded. The response itself is written through the whole pipeline.
        channel.pipeline().addFirst(NAME, this);
        timer = channel.eventLoop().schedule(() -> {
            logger.debug("closing {} after the early response's write deadline expired during {}", channel, operation);
            closeNow();
        }, WRITE_TIMEOUT_NANOS, TimeUnit.NANOSECONDS);
        await("response write", response, this::shutdownTls);
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        assert ctx.executor().inEventLoop();
        context = ctx;
        if (ctx.channel().config() instanceof SocketChannelConfig config) {
            config.setAllowHalfClosure(true);
        }
        // Keep reading: data left unread in the receive buffer would turn the final close into a reset.
        ctx.channel().config().setAutoRead(true);
    }

    private void await(String operation, ChannelFuture future, Runnable next) {
        this.operation = operation;
        future.addListener(completed -> {
            assert context.executor().inEventLoop();
            if (closed) {
                return;
            }
            if (completed.isSuccess() && context.channel().isActive()) {
                next.run();
            } else {
                logger.debug("closing {} during {} after an early response", context.channel(), operation, completed.cause());
                closeNow();
            }
        });
    }

    private void shutdownTls() {
        final SslHandler ssl = context.pipeline().get(SslHandler.class);
        if (ssl == null) {
            shutdownOutput();
        } else {
            await("TLS shutdown", ssl.closeOutbound(), this::shutdownOutput);
        }
    }

    private void shutdownOutput() {
        await("TCP output shutdown", ((DuplexChannel) context.channel()).shutdownOutput(), this::drain);
    }

    private void drain() {
        draining = true;
        operation = "input drain";
        cancelTimer();
        if (((DuplexChannel) context.channel()).isInputShutdown()) {
            closeNow();
        } else {
            // Observe raw input before this handler discards it, and let Netty close on inactivity.
            context.pipeline().addBefore(NAME, null, new ReadTimeoutHandler(DRAIN_IDLE_NANOS, TimeUnit.NANOSECONDS));
            timer = context.executor().schedule(() -> {
                logger.debug("closing {} after the drain total timeout", context.channel());
                closeNow();
            }, DRAIN_MAX_NANOS, TimeUnit.NANOSECONDS);
        }
    }

    private void closeNow() {
        assert context.executor().inEventLoop();
        if (closed) {
            return;
        }
        finish();
        // starts in front of this handler: bypasses both the deferral below and SslHandler's own close handling
        context.close();
    }

    private void finish() {
        closed = true;
        cancelTimer();
    }

    private void cancelTimer() {
        FutureUtils.cancel(timer);
        timer = null;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ReferenceCountUtil.release(msg);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof ChannelInputShutdownEvent) {
            // without this handler Netty would have closed the connection: it can only end once the response is out
            if (draining) {
                closeNow();
            }
            return;
        }
        ctx.fireUserEventTriggered(evt);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        ExceptionsHelper.maybeDieOnAnotherThread(cause);
        // Socket errors and the drain's idle timeout arrive here; the HTTP guards handle decoding errors.
        logger.debug("closing {} after an exception during the early response's {}", ctx.channel(), operation, cause);
        closeNow();
    }

    @Override
    public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
        if (transportRunning.getAsBoolean()) {
            // must not overtake the response; the timer still bounds how long the connection stays open
            ctx.channel().closeFuture().addListener(f -> promise.trySuccess());
        } else {
            ctx.close(promise);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        finish();
        ctx.fireChannelInactive();
    }
}
