package com.distkv.network;

import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

final class ResponseEncoder extends MessageToByteEncoder<Response> {

  private final Metrics metrics;

  ResponseEncoder(Metrics metrics) {
    this.metrics = metrics;
  }

  @Override
  protected void encode(ChannelHandlerContext ctx, Response msg, ByteBuf out) {
    long start = metrics.now();
    byte[] payload = CommandCodec.encodeResponse(msg);
    out.writeInt(payload.length);
    out.writeBytes(payload);
    metrics.record(Stage.SERIALIZE, start);
  }
}
