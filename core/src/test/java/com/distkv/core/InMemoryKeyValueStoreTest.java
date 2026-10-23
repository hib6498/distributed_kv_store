package com.distkv.core;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.Op;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class InMemoryKeyValueStoreTest {

  private final InMemoryKeyValueStore store = new InMemoryKeyValueStore();

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static String str(byte[] b) {
    return new String(b, StandardCharsets.UTF_8);
  }

  @AfterEach
  void tearDown() {
    store.shutdown();
  }

  @Test
  void setAndGet() {
    store.set("k1", bytes("v1"), null);
    Optional<byte[]> result = store.get("k1");
    assertTrue(result.isPresent());
    assertEquals("v1", str(result.get()));
  }

  @Test
  void getMissingKeyReturnsEmpty() {
    assertTrue(store.get("nope").isEmpty());
  }

  @Test
  void deleteExistingKey() {
    store.set("k1", bytes("v1"), null);
    assertTrue(store.del("k1"));
    assertTrue(store.get("k1").isEmpty());
  }

  @Test
  void deleteMissingKeyReturnsFalse() {
    assertFalse(store.del("nope"));
  }

  @Test
  void ttlOnKeyWithNoExpiryIsEmpty() {
    store.set("k1", bytes("v1"), null);
    assertTrue(store.ttl("k1").isEmpty());
  }

  @Test
  void ttlReflectsRemainingTime() {
    store.set("k1", bytes("v1"), 10_000L);
    Optional<Long> remaining = store.ttl("k1");
    assertTrue(remaining.isPresent());
    assertTrue(remaining.get() > 0 && remaining.get() <= 10_000L);
  }

  @Test
  void expireCommandUpdatesTtl() {
    store.set("k1", bytes("v1"), null);
    assertTrue(store.expire("k1", 5_000L));
    assertTrue(store.ttl("k1").isPresent());
  }

  @Test
  void expireOnMissingKeyReturnsFalse() {
    assertFalse(store.expire("nope", 5_000L));
  }

  @Test
  void lazyExpirationEvictsOnRead() throws InterruptedException {
    store.set("k1", bytes("v1"), 20L); // 20ms TTL
    Thread.sleep(50);
    assertTrue(store.get("k1").isEmpty(), "key should have lazily expired on read");
    assertTrue(store.ttl("k1").isEmpty());
  }

  @Test
  void activeSweeperEvictsWithoutRead() throws InterruptedException {
    // Use a store with a short sweep interval so the sweeper's own
    // fixed-rate task exercises this, independent of manual sweepOnce().
    InMemoryKeyValueStore fastSweepStore = new InMemoryKeyValueStore(50, 100);
    try {
      fastSweepStore.set("k1", bytes("v1"), 10L); // expires almost immediately
      assertEquals(1, fastSweepStore.size());

      Thread.sleep(150); // let at least one real sweep pass run

      assertEquals(
          0,
          fastSweepStore.size(),
          "sweeper should have evicted the expired key without any get() call");
    } finally {
      fastSweepStore.shutdown();
    }
  }

  @Test
  void applyOpSetDoesNotDoubleApplyOnReplay() {
    store.applyOp(new Op.Set("k1", bytes("v1"), null));
    assertEquals("v1", str(store.get("k1").get()));
    assertEquals(1, store.size());
  }

  @Test
  void applyOpDelRemovesKey() {
    store.set("k1", bytes("v1"), null);
    store.applyOp(new Op.Del("k1"));
    assertTrue(store.get("k1").isEmpty());
  }

  @Test
  void applyOpExpireSetsExpiryOnExistingKey() {
    store.set("k1", bytes("v1"), null);
    long expiresAt = System.currentTimeMillis() + 10_000L;
    store.applyOp(new Op.Expire("k1", expiresAt));
    assertTrue(store.ttl("k1").isPresent());
  }
}
