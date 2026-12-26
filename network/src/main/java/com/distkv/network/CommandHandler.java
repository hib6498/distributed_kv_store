package com.distkv.network;

import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import com.distkv.persistence.PersistentKeyValueStore;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Executes one connection's commands as they arrive and replies in the same order. A write's reply
 * waits for its commit without blocking a thread, so one connection per instance.
 */
public class CommandHandler extends SimpleChannelInboundHandler<TimedCommand> {

  private final PersistentKeyValueStore store;

  private final Metrics metrics;

  // Completes when every reply queued so far has been handed to the channel. Touched only on this
  // handler's executor.
  private CompletableFuture<Void> replies = CompletableFuture.completedFuture(null);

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
    CompletableFuture<Ready> ready =
        execute(timed.command())
            .handle(
                (response, error) ->
                    new Ready(error == null ? response : toError(error), metrics.now()));
    // With nothing queued ahead there is no order to protect, so a finished reply skips the trip
    // through the executor's queue, where it would wait behind other connections' requests.
    if (replies.isDone() && ready.isDone()) {
      send(ctx, timed, ready.join());
      return;
    }
    replies =
        replies
            .thenCompose(previous -> ready)
            .thenAcceptAsync(r -> send(ctx, timed, r), ctx.executor());
  }

  /** A response that can be sent, and when it became so. */
  private record Ready(Response response, long readyNanos) {}

  private void send(ChannelHandlerContext ctx, TimedCommand timed, Ready ready) {
    metrics.record(Stage.REPLY_WAIT, ready.readyNanos());
    if (ready.response() instanceof Response.Error) {
      metrics.error();
    }
    long writeStart = metrics.now();
    // Timed on completion because the write is handed to the connection's I/O thread. The promise
    // comes from the channel so that the listener runs on that thread: a promise from ctx would
    // queue the listener behind this handler's pending requests and count that wait as write time.
    ctx.writeAndFlush(ready.response(), ctx.channel().newPromise())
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

  private CompletableFuture<Response> execute(Command cmd) {
    try {
      return switch (cmd) {
        case Command.Set set ->
            store
                .setAsync(set.key(), set.value(), set.ttlMs())
                .thenApply(v -> new Response.Ok());
        case Command.Del del -> store.delAsync(del.key()).thenApply(Response.Bool::new);
        case Command.Expire expire ->
            store.expireAsync(expire.key(), expire.ttlMs()).thenApply(Response.Bool::new);
        default -> CompletableFuture.completedFuture(read(cmd));
      };
    } catch (Exception e) {
      return CompletableFuture.completedFuture(toError(e));
    }
  }

  private static Response toError(Throwable error) {
    Throwable cause =
        error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    return new Response.Error(
        cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage());
  }

  private Response read(Command cmd) {
    switch (cmd) {
      case Command.Get get -> {
        Optional<byte[]> value = store.get(get.key());
        return value.<Response>map(Response.Value::new).orElseGet(Response.NotFound::new);
      }
      case Command.Ttl ttl -> {
        Optional<Long> remaining = store.ttl(ttl.key());
        return remaining.<Response>map(Response.TtlValue::new).orElseGet(Response.NotFound::new);
      }
      default -> {
        return new Response.Error("Unhandled command: " + cmd.getClass());
      }
    }
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
    // Queued behind earlier replies so that the error is not taken for the answer to one of them.
    replies =
        replies.thenAcceptAsync(
            v -> {
              ctx.writeAndFlush(toError(cause));
              ctx.close();
            },
            ctx.executor());
  }
}
