package com.distkv.network;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

final class ResponseEncoder extends MessageToByteEncoder<Response> {
  @Override
  protected void encode(ChannelHandlerContext ctx, Response msg, ByteBuf out) {
    byte[] payload = CommandCodec.encodeResponse(msg);
    out.writeInt(payload.length);
    out.writeBytes(payload);
  }
}
