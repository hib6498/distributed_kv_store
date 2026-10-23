package com.distkv.persistence;

import com.distkv.common.Op;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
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
    byte[] payload = encodePayload(seq, op);
    CRC32 crc = new CRC32();
    crc.update(payload);
    ByteArrayOutputStream frame = new ByteArrayOutputStream(payload.length + 8);
    DataOutputStream out = new DataOutputStream(frame);
    try {
      out.writeInt(payload.length);
      out.write(payload);
      out.writeInt((int) crc.getValue());
    } catch (IOException e) {
      // Writing to an in-memory ByteArrayOutputStream cannot actually fail.
      throw new UncheckedIOException(e);
    }
    return frame.toByteArray();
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

  private static byte[] encodePayload(long seq, Op op) {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(buf);
    try {
      out.writeLong(seq);
      switch (op) {
        case Op.Set set -> {
          out.writeByte(TYPE_SET);
          writeBytes(out, set.key().getBytes(StandardCharsets.UTF_8));
          writeBytes(out, set.value());
          out.writeLong(set.expiresAtEpochMs() == null ? NO_TTL_SENTINEL : set.expiresAtEpochMs());
        }
        case Op.Del del -> {
          out.writeByte(TYPE_DEL);
          writeBytes(out, del.key().getBytes(StandardCharsets.UTF_8));
        }
        case Op.Expire expire -> {
          out.writeByte(TYPE_EXPIRE);
          writeBytes(out, expire.key().getBytes(StandardCharsets.UTF_8));
          out.writeLong(expire.expiresAtEpochMs());
        }
        default -> throw new IllegalArgumentException("Unhandled Op type: " + op.getClass());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return buf.toByteArray();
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

  private static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
    out.writeInt(b.length);
    out.write(b);
  }

  private static byte[] readBytes(DataInput in) throws IOException {
    int len = in.readInt();
    byte[] b = new byte[len];
    in.readFully(b);
    return b;
  }

  record DecodedRecord(long seq, Op op) {}
}
