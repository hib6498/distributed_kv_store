package com.distkv.network;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/**
 * Wire payload format (the 4-byte length-prefix framing itself is handled by Netty's
 * LengthFieldBasedFrameDecoder / the encoders in this package, not here — this class only deals
 * with what's inside a frame).
 *
 * <p>Command payload: [1 byte type][type-specific fields] Response payload: [1 byte
 * type][type-specific fields]
 */
final class CommandCodec {

  private static final byte CMD_GET = 1;
  private static final byte CMD_SET = 2;
  private static final byte CMD_DEL = 3;
  private static final byte CMD_EXPIRE = 4;
  private static final byte CMD_TTL = 5;
  private static final byte RESP_VALUE = 1;
  private static final byte RESP_BOOL = 2;
  private static final byte RESP_TTL = 3;
  private static final byte RESP_OK = 4;
  private static final byte RESP_NOT_FOUND = 5;
  private static final byte RESP_ERROR = 6;
  private static final long NO_TTL_SENTINEL = -1L; // relative TTLs are always >= 0

  private CommandCodec() {}

  static byte[] encodeCommand(Command cmd) {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(buf);
    try {
      switch (cmd) {
        case Command.Get get -> {
          out.writeByte(CMD_GET);
          writeString(out, get.key());
        }
        case Command.Set set -> {
          out.writeByte(CMD_SET);
          writeString(out, set.key());
          writeBytes(out, set.value());
          out.writeLong(set.ttlMs() == null ? NO_TTL_SENTINEL : set.ttlMs());
        }
        case Command.Del del -> {
          out.writeByte(CMD_DEL);
          writeString(out, del.key());
        }
        case Command.Expire expire -> {
          out.writeByte(CMD_EXPIRE);
          writeString(out, expire.key());
          out.writeLong(expire.ttlMs());
        }
        case Command.Ttl ttl -> {
          out.writeByte(CMD_TTL);
          writeString(out, ttl.key());
        }
        default -> throw new IllegalArgumentException("Unhandled Command type: " + cmd.getClass());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return buf.toByteArray();
  }

  static Command decodeCommand(byte[] payload) throws IOException {
    DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
    byte type = in.readByte();
    return switch (type) {
      case CMD_GET -> new Command.Get(readString(in));
      case CMD_SET -> {
        String key = readString(in);
        byte[] value = readBytes(in);
        long ttlMs = in.readLong();
        yield new Command.Set(key, value, ttlMs == NO_TTL_SENTINEL ? null : ttlMs);
      }
      case CMD_DEL -> new Command.Del(readString(in));
      case CMD_EXPIRE -> new Command.Expire(readString(in), in.readLong());
      case CMD_TTL -> new Command.Ttl(readString(in));
      default -> throw new IOException("Unknown command type byte: " + type);
    };
  }

  static byte[] encodeResponse(Response resp) {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(buf);
    try {
      switch (resp) {
        case Response.Value value -> {
          out.writeByte(RESP_VALUE);
          writeBytes(out, value.data());
        }
        case Response.Bool bool -> {
          out.writeByte(RESP_BOOL);
          out.writeBoolean(bool.value());
        }
        case Response.TtlValue ttl -> {
          out.writeByte(RESP_TTL);
          out.writeLong(ttl.remainingMs());
        }
        case Response.Ok ok -> out.writeByte(RESP_OK);
        case Response.NotFound notFound -> out.writeByte(RESP_NOT_FOUND);
        case Response.Error error -> {
          out.writeByte(RESP_ERROR);
          writeString(out, error.message());
        }
        default ->
            throw new IllegalArgumentException("Unhandled Response type: " + resp.getClass());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return buf.toByteArray();
  }

  static Response decodeResponse(byte[] payload) throws IOException {
    DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
    byte type = in.readByte();
    return switch (type) {
      case RESP_VALUE -> new Response.Value(readBytes(in));
      case RESP_BOOL -> new Response.Bool(in.readBoolean());
      case RESP_TTL -> new Response.TtlValue(in.readLong());
      case RESP_OK -> new Response.Ok();
      case RESP_NOT_FOUND -> new Response.NotFound();
      case RESP_ERROR -> new Response.Error(readString(in));
      default -> throw new IOException("Unknown response type byte: " + type);
    };
  }

  private static void writeString(DataOutputStream out, String s) throws IOException {
    writeBytes(out, s.getBytes(StandardCharsets.UTF_8));
  }

  private static String readString(DataInputStream in) throws IOException {
    return new String(readBytes(in), StandardCharsets.UTF_8);
  }

  private static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
    out.writeInt(b.length);
    out.write(b);
  }

  private static byte[] readBytes(DataInputStream in) throws IOException {
    int len = in.readInt();
    byte[] b = new byte[len];
    in.readFully(b);
    return b;
  }
}
