package com.distkv.persistence;

import com.distkv.common.Op;
import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Wire format for one AOF record:
 *
 * <p>[4 bytes: payload length N] [N bytes: payload] [4 bytes: CRC32 of payload]
 *
 * <p>payload = [8 bytes: seq] [1 byte: op type] [type-specific fields]
 *
 * <p>The length prefix + trailing checksum together are what let {@link FileAofLog} tell a genuine
 * end-of-file apart from a torn write left behind by a crash: a torn write either has an
 * implausible/negative length, runs out of bytes before N are available, or has a payload whose CRC
 * doesn't match — all three are treated identically by {@link #readFrame} as "nothing more to read
 * here".
 */
final class AofRecordCodec {

  private static final byte TYPE_SET = 1;
  private static final byte TYPE_DEL = 2;
  private static final byte TYPE_EXPIRE = 3;
  private static final long NO_TTL_SENTINEL = Long.MIN_VALUE;
  private static final int MAX_RECORD_BYTES = 64 * 1024 * 1024; // sanity bound, not a real limit
  private AofRecordCodec() {}

  static byte[] encodeFrame(long seq, Op op) {
    ByteBuffer frame = encodeFrame(seq, op, ByteBuffer.allocate(0));
    byte[] bytes = new byte[frame.remaining()];
    frame.get(bytes);
    return bytes;
  }

  /**
   * Encodes one frame, writing into {@code reusable} when it is large enough so that steady-state
   * appends allocate no frame buffer.
   *
   * @return the buffer holding the frame, ready to be read: {@code reusable}, or a larger direct
   *     buffer if the frame did not fit
   */
  static ByteBuffer encodeFrame(long seq, Op op, ByteBuffer reusable) {
    byte[] key;
    byte[] value = null;
    byte type;
    long expiresAt = NO_TTL_SENTINEL;
    switch (op) {
      case Op.Set set -> {
        type = TYPE_SET;
        key = set.key().getBytes(StandardCharsets.UTF_8);
        value = set.value();
        if (set.expiresAtEpochMs() != null) {
          expiresAt = set.expiresAtEpochMs();
        }
      }
      case Op.Del del -> {
        type = TYPE_DEL;
        key = del.key().getBytes(StandardCharsets.UTF_8);
      }
      case Op.Expire expire -> {
        type = TYPE_EXPIRE;
        key = expire.key().getBytes(StandardCharsets.UTF_8);
        expiresAt = expire.expiresAtEpochMs();
      }
      default -> throw new IllegalArgumentException("Unhandled Op type: " + op.getClass());
    }

    int payloadLength = Long.BYTES + Byte.BYTES + Integer.BYTES + key.length;
    if (type == TYPE_SET) {
      payloadLength += Integer.BYTES + value.length;
    }
    if (type != TYPE_DEL) {
      payloadLength += Long.BYTES;
    }

    int frameLength = Integer.BYTES + payloadLength + Integer.BYTES;
    ByteBuffer out =
        frameLength <= reusable.capacity() ? reusable : ByteBuffer.allocateDirect(frameLength);
    out.clear();
    out.putInt(payloadLength).putLong(seq).put(type).putInt(key.length).put(key);
    if (type == TYPE_SET) {
      out.putInt(value.length).put(value);
    }
    if (type != TYPE_DEL) {
      out.putLong(expiresAt);
    }

    CRC32 crc = new CRC32();
    crc.update(out.duplicate().flip().position(Integer.BYTES));
    out.putInt((int) crc.getValue());
    return out.flip();
  }

  /**
   * Reads one frame from {@code in}. Empty means "no valid record here" — either a clean EOF or a
   * torn/corrupt trailing record. The caller (FileAofLog) treats both cases the same: stop reading.
   */
  static Optional<DecodedRecord> readFrame(DataInput in) {
    try {
      int length = in.readInt();
      if (length < 0 || length > MAX_RECORD_BYTES) {
        return Optional.empty(); // implausible length -> torn write, not a real record
      }
      byte[] payload = new byte[length];
      in.readFully(payload); // throws EOFException if fewer bytes remain than claimed
      int storedCrc = in.readInt();
      CRC32 crc = new CRC32();
      crc.update(payload);
      if ((int) crc.getValue() != storedCrc) {
        return Optional.empty(); // corrupted payload
      }
      return Optional.of(decodePayload(payload));
    } catch (EOFException e) {
      return Optional.empty(); // clean EOF, or torn write right at the boundary
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static DecodedRecord decodePayload(byte[] payload) throws IOException {
    DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
    long seq = in.readLong();
    byte type = in.readByte();
    Op op =
        switch (type) {
          case TYPE_SET -> {
            String key = new String(readBytes(in), StandardCharsets.UTF_8);
            byte[] value = readBytes(in);
            long expiresAt = in.readLong();
            yield new Op.Set(key, value, expiresAt == NO_TTL_SENTINEL ? null : expiresAt);
          }
          case TYPE_DEL -> new Op.Del(new String(readBytes(in), StandardCharsets.UTF_8));
          case TYPE_EXPIRE ->
              new Op.Expire(new String(readBytes(in), StandardCharsets.UTF_8), in.readLong());
          default -> throw new IOException("Unknown op type byte: " + type);
        };
    return new DecodedRecord(seq, op);
  }

  private static byte[] readBytes(DataInput in) throws IOException {
    int len = in.readInt();
    byte[] b = new byte[len];
    in.readFully(b);
    return b;
  }

  record DecodedRecord(long seq, Op op) {}
}
