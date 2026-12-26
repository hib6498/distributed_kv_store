package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.Op;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class AofRecordCodecTest {
  // NOTE: Op.Set holds a byte[] field, and Java records generate equals()
  // using Objects.equals() per-component — which for arrays is REFERENCE
  // equality, not content equality. assertEquals(opA, opB) will silently
  // pass or fail incorrectly if you rely on it here. Compare fields
  // individually instead, as this helper does.
  private static void assertOpEquals(Op expected, Op actual) {
    assertEquals(expected.getClass(), actual.getClass());
    switch (expected) {
      case Op.Set es
          when actual instanceof Op.Set(String key, byte[] value, Long expiresAtEpochMs) -> {
        assertEquals(es.key(), key);
        assertArrayEquals(es.value(), value);
        assertEquals(es.expiresAtEpochMs(), expiresAtEpochMs);
      }
      case Op.Del ed when actual instanceof Op.Del(String key) -> assertEquals(ed.key(), key);
      case Op.Expire ee when actual instanceof Op.Expire(String key, long expiresAtEpochMs) -> {
        assertEquals(ee.key(), key);
        assertEquals(ee.expiresAtEpochMs(), expiresAtEpochMs);
      }
      default -> fail("Unhandled op comparison for " + expected.getClass());
    }
  }

  @Test
  void roundTripsSetOpWithTtl() {
    Op.Set op = new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), 12345L);
    byte[] frame = AofRecordCodec.encodeFrame(7, op);

    var decoded = AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(frame)));
    assertTrue(decoded.isPresent());
    assertEquals(7, decoded.get().seq());
    assertOpEquals(op, decoded.get().op());
  }

  @Test
  void roundTripsSetOpWithNoTtl() {
    Op.Set op = new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    byte[] frame = AofRecordCodec.encodeFrame(1, op);
    var decoded = AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(frame)));
    assertOpEquals(op, decoded.get().op());
  }

  @Test
  void roundTripsDelOp() {
    Op.Del op = new Op.Del("k1");
    byte[] frame = AofRecordCodec.encodeFrame(2, op);
    var decoded = AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(frame)));
    assertOpEquals(op, decoded.get().op());
  }

  @Test
  void roundTripsExpireOp() {
    Op.Expire op = new Op.Expire("k1", 99999L);
    byte[] frame = AofRecordCodec.encodeFrame(3, op);
    var decoded = AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(frame)));
    assertOpEquals(op, decoded.get().op());
  }

  @Test
  void detectsTruncatedFrame() {
    Op.Set op = new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    byte[] frame = AofRecordCodec.encodeFrame(1, op);
    byte[] truncated = Arrays.copyOf(frame, frame.length - 3); // chop off the tail

    var decoded =
        AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(truncated)));
    assertTrue(
        decoded.isEmpty(), "a torn/truncated record should be reported as absent, not throw");
  }

  @Test
  void detectsCorruptedPayload() {
    Op.Set op = new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    byte[] frame = AofRecordCodec.encodeFrame(1, op);
    frame[6] ^= (byte) 0xFF; // flip a byte inside the payload; checksum should catch it

    var decoded = AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(frame)));
    assertTrue(decoded.isEmpty(), "a corrupted payload should fail its checksum check");
  }

  @Test
  void emptyStreamReturnsEmpty() {
    var decoded =
        AofRecordCodec.readFrame(new DataInputStream(new ByteArrayInputStream(new byte[0])));
    assertTrue(decoded.isEmpty());
  }

  @Test
  void reusedAndGrownBuffersHoldTheSameBytes() {
    ByteBuffer reusable = ByteBuffer.allocateDirect(64);
    Op large = new Op.Set("big", new byte[500], 5L);
    Op small = new Op.Del("k1");

    ByteBuffer grown = AofRecordCodec.encodeFrame(1, large, reusable);
    assertNotSame(reusable, grown);
    assertEquals(ByteBuffer.wrap(AofRecordCodec.encodeFrame(1, large)), grown);

    ByteBuffer reused = AofRecordCodec.encodeFrame(2, small, grown);
    assertSame(grown, reused);
    assertEquals(ByteBuffer.wrap(AofRecordCodec.encodeFrame(2, small)), reused);
  }
}
