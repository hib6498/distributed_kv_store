package com.distkv.network;

import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import com.distkv.persistence.PersistentKeyValueStore;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import java.util.Optional;

public class CommandHandler extends SimpleChannelInboundHandler<TimedCommand> {

  private final PersistentKeyValueStore store;

  private final Metrics metrics;

  public CommandHandler(PersistentKeyValueStore store) {
    this(store, Metrics.disabled());
  }

  public CommandHandler(PersistentKeyValueStore store, Metrics metrics) {
    this.store = store;
    this.metrics = metrics;
  }

  @Override
  protected void channelRead0(ChannelHandlerContext ctx, TimedCommand timed) {
    metrics.record(Stage.HANDLER_QUEUE, timed.decodedNanos());
    Response response = handle(timed.command());
    if (response instanceof Response.Error) {
      metrics.error();
    }
    long writeStart = metrics.now();
    // Timed on completion because the write is handed to the connection's I/O thread. The promise
    // comes from the channel so that the listener runs on that thread: a promise from ctx would
    // queue the listener behind this handler's pending requests and count that wait as write time.
    ctx.writeAndFlush(response, ctx.channel().newPromise())
        .addListener(
            f -> {
              if (f.isSuccess()) {
                long end = metrics.now();
                metrics.recordBetween(Stage.SOCKET_WRITE, writeStart, end);
                metrics.recordBetween(Stage.SERVER_TOTAL, timed.receivedNanos(), end);
              } else {
                metrics.error();
                f.cause().printStackTrace();
              }
            });
  }

  private Response handle(Command cmd) {
    try {
      switch (cmd) {
        case Command.Get get -> {
          Optional<byte[]> value = store.get(get.key());
          return value.<Response>map(Response.Value::new).orElseGet(Response.NotFound::new);
        }
        case Command.Set set -> {
          store.set(set.key(), set.value(), set.ttlMs());
          return new Response.Ok();
        }
        case Command.Del del -> {
          return new Response.Bool(store.del(del.key()));
        }
        case Command.Expire expire -> {
          return new Response.Bool(store.expire(expire.key(), expire.ttlMs()));
        }
        case Command.Ttl ttl -> {
          Optional<Long> remaining = store.ttl(ttl.key());
          return remaining.<Response>map(Response.TtlValue::new).orElseGet(Response.NotFound::new);
        }
        default -> {
          return new Response.Error("Unhandled command: " + cmd.getClass());
        }
      }
    } catch (Exception e) {
      return new Response.Error(
          e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
    }
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
    ctx.writeAndFlush(
        new Response.Error(
            cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage()));
    ctx.close();
  }
}
