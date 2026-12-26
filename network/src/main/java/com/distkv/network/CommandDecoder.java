package com.distkv.network;

import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageDecoder;
import java.util.List;

final class CommandDecoder extends MessageToMessageDecoder<ByteBuf> {

  private final Metrics metrics;

  CommandDecoder(Metrics metrics) {
    this.metrics = metrics;
  }

  @Override
  protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
    long received = metrics.now();
    byte[] payload = new byte[in.readableBytes()];
    in.readBytes(payload);
    Command command = CommandCodec.decodeCommand(payload);
    long decoded = metrics.now();
    metrics.recordBetween(Stage.DESERIALIZE, received, decoded);
    out.add(new TimedCommand(command, received, decoded));
  }
}
