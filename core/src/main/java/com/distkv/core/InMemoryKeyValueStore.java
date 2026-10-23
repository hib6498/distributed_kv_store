package com.distkv.core;

import com.distkv.common.Entry;
import com.distkv.common.Op;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * In-memory storage engine.
 *
 * <p>TTL handling is two-pronged, matching Redis's approach: - Lazy: every read checks expiry and
 * evicts on the way out. - Active: a background sweeper periodically samples a batch of keys and
 * evicts any that are expired, so TTL'd keys that are never read again don't sit in memory forever.
 *
 * <p>NOTE on sweep sampling: this samples "the first N keys returned by the map's iterator" rather
 * than true uniform-random keys, since ConcurrentHashMap has no O(1) random-access method. That's a
 * simplification versus Redis's actual cursor-based random sampling — fine for this project's
 * scale, worth revisiting if key counts get large enough that iteration order clusters expired keys
 * unevenly.
 */
public class InMemoryKeyValueStore implements KeyValueStore {

  private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();
  private final ScheduledExecutorService sweeper;
  private final int sweepSampleSize;
  private final Random random = new Random();

  public InMemoryKeyValueStore() {
    this(1000, 20); // sweep every 1s, sample 20 keys per pass — tune later
  }

  /**
   * @param sweepIntervalMs how often the background sweeper runs
   * @param sweepSampleSize how many keys it inspects per pass
   */
  public InMemoryKeyValueStore(long sweepIntervalMs, int sweepSampleSize) {
    this.sweepSampleSize = sweepSampleSize;
    this.sweeper =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "ttl-sweeper");
              t.setDaemon(true);
              return t;
            });
    this.sweeper.scheduleAtFixedRate(
        this::sweepOnce, sweepIntervalMs, sweepIntervalMs, TimeUnit.MILLISECONDS);
  }

  @Override
  public void set(String key, byte[] value, Long ttlMs) {
    Long expiresAt = ttlMs == null ? null : System.currentTimeMillis() + ttlMs;
    map.put(key, new Entry(value, expiresAt));
  }

  @Override
  public Optional<byte[]> get(String key) {
    Entry e = map.get(key);
    if (e == null) {
      return Optional.empty();
    }
    if (e.isExpiredAt(System.currentTimeMillis())) {
      // Remove only if it's still the same entry we just read — avoids
      // clobbering a concurrent write that raced in with a fresh value.
      map.remove(key, e);
      return Optional.empty();
    }
    return Optional.of(e.value());
  }

  @Override
  public boolean del(String key) {
    Entry removed = map.remove(key);
    if (removed == null) {
      return false;
    }
    // Deleting an already-expired-but-not-yet-swept key still counts as
    // "didn't really exist" from the caller's point of view.
    return !removed.isExpiredAt(System.currentTimeMillis());
  }

  @Override
  public boolean expire(String key, long ttlMs) {
    long newExpiry = System.currentTimeMillis() + ttlMs;
    // computeIfPresent gives us atomicity: read-check-replace happens
    // under the map's per-bucket lock, no separate get()+put() race.
    Entry[] result = new Entry[1];
    map.computeIfPresent(
        key,
        (k, existing) -> {
          if (existing.isExpiredAt(System.currentTimeMillis())) {
            return null; // triggers removal; key was effectively already gone
          }
          Entry updated = new Entry(existing.value(), newExpiry);
          result[0] = updated;
          return updated;
        });
    return result[0] != null;
  }

  @Override
  public Optional<Long> ttl(String key) {
    Entry e = map.get(key);
    if (e == null || !e.hasTtl()) {
      return Optional.empty();
    }
    long now = System.currentTimeMillis();
    if (e.isExpiredAt(now)) {
      map.remove(key, e);
      return Optional.empty();
    }
    return Optional.of(e.expiresAtEpochMs() - now);
  }

  @Override
  public void applyOp(Op op) {
    // Replay path: apply directly to the map, no expiry side-effects beyond
    // what the operation itself specifies, and no re-logging.
    switch (op) {
      case Op.Set set -> map.put(set.key(), new Entry(set.value(), set.expiresAtEpochMs()));
      case Op.Del del -> map.remove(del.key());
      case Op.Expire expire ->
          map.computeIfPresent(
              expire.key(),
              (k, existing) -> new Entry(existing.value(), expire.expiresAtEpochMs()));
      default -> throw new IllegalArgumentException("Unhandled Op type: " + op.getClass());
    }
  }

  @Override
  public int size() {
    return map.size();
  }

  @Override
  public Map<String, Entry> allEntries() {
    long now = System.currentTimeMillis();
    Map<String, Entry> copy = new HashMap<>();
    // Fuzzy snapshot: ConcurrentHashMap iteration isn't a single atomic
    // point-in-time view under concurrent writes. That's fine here — the
    // exact-consistency guarantee comes from PersistentKeyValueStore
    // holding its write lock around the whole call to this method plus
    // the AOF watermark capture, not from this method being atomic by itself.
    for (Map.Entry<String, Entry> e : map.entrySet()) {
      if (!e.getValue().isExpiredAt(now)) {
        copy.put(e.getKey(), e.getValue());
      }
    }
    return copy;
  }

  @Override
  public void shutdown() {
    sweeper.shutdownNow();
  }

  /**
   * One pass of the active sweeper: sample a batch of keys, evict any that are expired.
   * Package-private and callable directly so tests don't have to sleep for a real interval to
   * exercise this path.
   */
  void sweepOnce() {
    long now = System.currentTimeMillis();
    List<String> sample = new ArrayList<>(sweepSampleSize);
    for (String key : map.keySet()) {
      sample.add(key);
      if (sample.size() >= sweepSampleSize) {
        break;
      }
    }
    for (String key : sample) {
      Entry e = map.get(key);
      if (e != null && e.isExpiredAt(now)) {
        map.remove(key, e);
      }
    }
  }
}
