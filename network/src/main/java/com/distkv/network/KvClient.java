package com.distkv.network;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Blocking client for ONE server. One outstanding request at a time: {@link #send} is synchronized
 * and blocks until the reply arrives.
 *
 * <p>Phase 4 fix: the Phase 3 version kept replies in a queue, so a reply that arrived after a
 * timeout would be handed to the NEXT request (silently returning the wrong answer). Now: - there
 * is at most one pending request, tracked explicitly; - on timeout or interrupt the connection is
 * closed, so a late reply can never be matched to a later request; - if the server goes away, the
 * pending request fails immediately with an IOException instead of waiting out the full timeout; -
 * a connection that is already closed is detected BEFORE anything is written, so callers can safely
 * reconnect and retry that case.
 */
public class KvClient implements AutoCloseable {

  public static final long DEFAULT_REQUEST_TIMEOUT_MS = 5_000;
  private static final int CONNECT_TIMEOUT_MS = 3_000;
  private static final int MAX_FRAME_LENGTH = 64 * 1024 * 1024;

  private final String address;
  private final long requestTimeoutMs;
  private final EventLoopGroup group;
  private final boolean ownsGroup;
  private final Channel channel;
  private final AtomicReference<CompletableFuture<Response>> pending = new AtomicReference<>();

  public KvClient(String host, int port) throws IOException, InterruptedException {
    this(host, port, DEFAULT_REQUEST_TIMEOUT_MS);
  }

  public KvClient(String host, int port, long requestTimeoutMs)
      throws IOException, InterruptedException {
    this(host, port, requestTimeoutMs, new NioEventLoopGroup(1), true);
  }

  /**
   * Runs the connection on {@code group}, which the caller shuts down. Lets many connections share
   * a few I/O threads.
   */
  public KvClient(String host, int port, long requestTimeoutMs, EventLoopGroup group)
      throws IOException, InterruptedException {
    this(host, port, requestTimeoutMs, group, false);
  }

  private KvClient(
      String host, int port, long requestTimeoutMs, EventLoopGroup group, boolean ownsGroup)
      throws IOException, InterruptedException {
    this.address = host + ":" + port;
    this.requestTimeoutMs = requestTimeoutMs;
    this.group = group;
    this.ownsGroup = ownsGroup;

    Bootstrap bootstrap = new Bootstrap();
    bootstrap
        .group(group)
        .channel(NioSocketChannel.class)
        .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MS)
        .option(ChannelOption.TCP_NODELAY, true)
        .handler(
            new ChannelInitializer<SocketChannel>() {
              @Override
              protected void initChannel(SocketChannel ch) {
                ch.pipeline()
                    .addLast(new LengthFieldBasedFrameDecoder(MAX_FRAME_LENGTH, 0, 4, 0, 4));
                ch.pipeline().addLast(new ResponseDecoder());
                ch.pipeline().addLast(new CommandEncoder());
                ch.pipeline().addLast(new ReplyHandler());
              }
            });
    try {
      this.channel = bootstrap.connect(host, port).sync().channel();
    } catch (InterruptedException e) {
      releaseGroup();
      throw e;
    } catch (Exception e) {
      releaseGroup();
      throw new IOException("Could not connect to " + address + ": " + e.getMessage(), e);
    }
  }

  public boolean isActive() {
    return channel.isActive();
  }

  public synchronized Response send(Command cmd) throws IOException, InterruptedException {
    if (!channel.isActive()) {
      throw new IOException("Connection to " + address + " is closed");
    }
    CompletableFuture<Response> future = new CompletableFuture<>();
    pending.set(future);
    channel
        .writeAndFlush(cmd)
        .addListener(
            (ChannelFutureListener)
                f -> {
                  if (!f.isSuccess()) {
                    failPending(f.cause());
                  }
                });
    try {
      return future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      abandon(future);
      throw new SocketTimeoutException(
          "No reply from " + address + " within " + requestTimeoutMs + " ms");
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException io) {
        throw io;
      }
      throw new IOException("Request to " + address + " failed: " + cause, cause);
    } catch (InterruptedException e) {
      abandon(future);
      throw e;
    }
  }

  /**
   * Give up on a request: close the connection so its reply can never be mistaken for another's.
   */
  private void abandon(CompletableFuture<Response> future) {
    pending.compareAndSet(future, null);
    channel.close();
  }

  private void failPending(Throwable cause) {
    CompletableFuture<Response> f = pending.getAndSet(null);
    if (f != null) {
      f.completeExceptionally(cause);
    }
  }

  @Override
  public void close() {
    channel.close();
    releaseGroup();
  }

  private void releaseGroup() {
    if (ownsGroup) {
      group.shutdownGracefully(0, 2, TimeUnit.SECONDS);
    }
  }

  private final class ReplyHandler extends SimpleChannelInboundHandler<Response> {
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Response msg) {
      CompletableFuture<Response> f = pending.getAndSet(null);
      if (f != null) {
        f.complete(msg);
      }
      // No pending request means an unsolicited reply; drop it.
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
      failPending(new ClosedChannelException());
      super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
      failPending(cause);
      ctx.close();
    }
  }
}
