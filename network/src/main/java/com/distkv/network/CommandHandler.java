package com.distkv.network;

import com.distkv.persistence.PersistentKeyValueStore;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import java.util.Optional;

public class CommandHandler extends SimpleChannelInboundHandler<Command> {

  private final PersistentKeyValueStore store;

  public CommandHandler(PersistentKeyValueStore store) {
    this.store = store;
  }

  @Override
  protected void channelRead0(ChannelHandlerContext ctx, Command cmd) {
    ctx.writeAndFlush(handle(cmd));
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
