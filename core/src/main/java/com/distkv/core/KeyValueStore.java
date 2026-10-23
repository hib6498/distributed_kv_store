package com.distkv.core;

import com.distkv.common.Entry;
import com.distkv.common.Op;
import java.util.Map;
import java.util.Optional;

/**
 * The storage engine contract. Implementations do not know about persistence or networking — {@code
 * applyOp} exists specifically so the persistence layer can replay logged operations on startup
 * without re-appending them to the log.
 */
public interface KeyValueStore {

  /** Set a key. If ttlMs is null, the key has no expiry. */
  void set(String key, byte[] value, Long ttlMs);

  /** Get a key's value. Empty if the key doesn't exist or has lazily expired. */
  Optional<byte[]> get(String key);

  /** Delete a key. Returns true if the key existed (and was not already expired). */
  boolean del(String key);

  /**
   * Set/update the TTL on an existing key. Returns false if the key doesn't exist or is already
   * expired.
   */
  boolean expire(String key, long ttlMs);

  /**
   * Milliseconds remaining until expiry. Empty if the key doesn't exist, is expired, or has no TTL
   * set.
   */
  Optional<Long> ttl(String key);

  /**
   * Apply an already-decided operation directly to the map, bypassing whatever persistence logging
   * normally happens on the public mutating methods above. Used exclusively during AOF/snapshot
   * replay.
   */
  void applyOp(Op op);

  /**
   * Number of live (non-expired-by-lazy-check) keys currently tracked. Exposed mainly for tests and
   * metrics — not part of the wire protocol.
   */
  int size();

  /**
   * Stops the background TTL sweeper thread. Call on graceful shutdown and in tests to avoid
   * leaking scheduler threads.
   */
  void shutdown();

  /**
   * A point-in-time copy of all live (non-expired) entries. Added for Phase 2 — the persistence
   * layer needs this to write a snapshot. Returns a copy, not a live view, so the caller can safely
   * serialize it without racing further writes.
   */
  Map<String, Entry> allEntries();
}
