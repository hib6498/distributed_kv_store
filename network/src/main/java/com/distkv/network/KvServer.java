package com.distkv.network;

import com.distkv.common.metrics.Metrics;
import com.distkv.persistence.PersistentKeyValueStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/**
 * Netty server for one node.
 *
 * <p>Phase 4 fix: the CommandHandler used to run on Netty's I/O threads. Every write calls fsync,
 * so a slow disk would stall socket reads for every other connection sharing that thread. Handlers
 * now run on a separate executor group. Netty pins each connection to one executor of that group,
 * so replies on a connection still go out in the order the requests came in.
 */
public class KvServer {

  private static final int MAX_FRAME_LENGTH = 64 * 1024 * 1024;
  private static final int DEFAULT_HANDLER_THREADS = 16;

  private final PersistentKeyValueStore store;
  private final int requestedPort;
  private final int handlerThreads;
  private final Metrics metrics;
  private EventLoopGroup bossGroup;
  private EventLoopGroup workerGroup;
  private EventExecutorGroup handlerGroup;
  private Channel serverChannel;

  /** Pass port 0 to bind an ephemeral port (useful for tests); see {@link #port()}. */
  public KvServer(PersistentKeyValueStore store, int port) {
    this(store, port, DEFAULT_HANDLER_THREADS);
  }

  public KvServer(PersistentKeyValueStore store, int port, int handlerThreads) {
    this(store, port, handlerThreads, Metrics.disabled());
  }

  public KvServer(PersistentKeyValueStore store, int port, Metrics metrics) {
    this(store, port, DEFAULT_HANDLER_THREADS, metrics);
  }

  public KvServer(
      PersistentKeyValueStore store, int port, int handlerThreads, Metrics metrics) {
    this.metrics = metrics;
    this.store = store;
    this.requestedPort = port;
    this.handlerThreads = handlerThreads;
  }

  private static void shutdown(EventExecutorGroup group) {
    if (group != null) {
      group.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
    }
  }

  public void start() throws InterruptedException {
    bossGroup = new NioEventLoopGroup(1);
    workerGroup = new NioEventLoopGroup();
    handlerGroup = new DefaultEventExecutorGroup(handlerThreads);

    ServerBootstrap bootstrap = new ServerBootstrap();
    bootstrap
        .group(bossGroup, workerGroup)
        .channel(NioServerSocketChannel.class)
        .childHandler(
            new ChannelInitializer<SocketChannel>() {
              @Override
              protected void initChannel(SocketChannel ch) {
                ch.pipeline()
                    .addLast(new LengthFieldBasedFrameDecoder(MAX_FRAME_LENGTH, 0, 4, 0, 4));
                ch.pipeline().addLast(new CommandDecoder(metrics));
                ch.pipeline().addLast(new ResponseEncoder(metrics));
                ch.pipeline().addLast(handlerGroup, new CommandHandler(store, metrics));
              }
            });
    serverChannel = bootstrap.bind(requestedPort).sync().channel();
  }

  public void awaitTermination() throws InterruptedException {
    serverChannel.closeFuture().sync();
  }

  /**
   * Stops accepting connections, closes existing ones, and WAITS until the port is actually
   * released (earlier versions returned immediately, which made "stop a node, then check it is
   * unreachable" racy). Must not be called from a Netty thread.
   */
  public void stop() {
    if (serverChannel != null) {
      serverChannel.close().syncUninterruptibly();
    }
    shutdown(bossGroup);
    shutdown(workerGroup);
    shutdown(handlerGroup);
  }

  /** Actual bound port; differs from the requested port when 0 was passed. */
  public int port() {
    return ((InetSocketAddress) serverChannel.localAddress()).getPort();
  }
}
