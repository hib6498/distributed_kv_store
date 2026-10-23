package com.distkv.network;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

final class CommandEncoder extends MessageToByteEncoder<Command> {
  @Override
  protected void encode(ChannelHandlerContext ctx, Command msg, ByteBuf out) {
    byte[] payload = CommandCodec.encodeCommand(msg);
    out.writeInt(payload.length);
    out.writeBytes(payload);
  }
}
