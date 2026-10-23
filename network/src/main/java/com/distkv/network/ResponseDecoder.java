package com.distkv.network;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageDecoder;
import java.util.List;

final class ResponseDecoder extends MessageToMessageDecoder<ByteBuf> {
  @Override
  protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
    byte[] payload = new byte[in.readableBytes()];
    in.readBytes(payload);
    out.add(CommandCodec.decodeResponse(payload));
  }
}
