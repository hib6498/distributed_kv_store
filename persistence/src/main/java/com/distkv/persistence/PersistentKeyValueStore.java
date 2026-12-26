package com.distkv.persistence;

import com.distkv.common.Entry;
import com.distkv.common.Op;
import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import com.distkv.core.KeyValueStore;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Wires a KeyValueStore together with an AOF and periodic snapshots.
 *
 * <p>DURABILITY CONTRACT: every mutating call appends to the AOF (which fsyncs before returning)
 * BEFORE applying the change to the in-memory store, and BEFORE this method returns to the caller.
 * If the process dies at any point before a call returns, the client was never acked for that
 * specific call, so losing it is fine. If the process dies AFTER a call returns, the op is
 * guaranteed already durable in the AOF and will be replayed on recovery. There is no ordering in
 * this class where the store is mutated without the op having been logged first — that would let a
 * write survive in memory but vanish on restart, silently diverging from what was acknowledged.
 *
 * <p>Note this applies uniformly to set/del/expire, including cases like deleting a key that
 * doesn't exist: the Del is still logged unconditionally before checking whether it actually did
 * anything. That's deliberate — Ops are all idempotent absolute assignments (Set replaces a value
 * outright, Del removes if present, Expire sets an absolute timestamp), so logging a no-op delete
 * is harmless, and it keeps the append-before-apply ordering uniform across every mutating method
 * instead of being an exception for del/expire.
 *
 * <p>CONCURRENCY: a single write lock serializes all mutations and snapshotting. This is a
 * deliberate simplification — real throughput will suffer under concurrent writers — in exchange
 * for an exact (not fuzzy) snapshot watermark and eliminating a whole class of interleaving bugs
 * for very little code. Worth revisiting with per-key locking if profiling shows this is an actual
 * bottleneck later.
 */
public class PersistentKeyValueStore {

  private final KeyValueStore store;
  private final PersistenceLog aof;
  private final SnapshotStore snapshots;
  private final ReentrantLock writeLock = new ReentrantLock();
  private final ScheduledExecutorService snapshotScheduler;
  private final Metrics metrics;

  public PersistentKeyValueStore(KeyValueStore store, PersistenceLog aof, SnapshotStore snapshots) {
    this(store, aof, snapshots, 0);
  }

  /**
   * @param autoSnapshotIntervalMs if > 0, triggerSnapshot() is called on this schedule
   *     automatically; pass 0 to disable and call triggerSnapshot() manually instead
   */
  public PersistentKeyValueStore(
      KeyValueStore store,
      PersistenceLog aof,
      SnapshotStore snapshots,
      long autoSnapshotIntervalMs) {
    this(store, aof, snapshots, autoSnapshotIntervalMs, Metrics.disabled());
  }

  public PersistentKeyValueStore(
      KeyValueStore store,
      PersistenceLog aof,
      SnapshotStore snapshots,
      long autoSnapshotIntervalMs,
      Metrics metrics) {
    this.metrics = metrics;
    this.store = store;
    this.aof = aof;
    this.snapshots = snapshots;
    recover();
    if (autoSnapshotIntervalMs > 0) {
      this.snapshotScheduler =
          Executors.newSingleThreadScheduledExecutor(
              r -> {
                Thread t = new Thread(r, "snapshot-scheduler");
                t.setDaemon(true);
                return t;
              });
      this.snapshotScheduler.scheduleAtFixedRate(
          this::triggerSnapshot,
          autoSnapshotIntervalMs,
          autoSnapshotIntervalMs,
          TimeUnit.MILLISECONDS);
    } else {
      this.snapshotScheduler = null;
    }
  }

  private void recover() {
    SnapshotStore.SnapshotResult snap = snapshots.loadSnapshot();
    snap.entries()
        .forEach(
            (key, entry) ->
                store.applyOp(new Op.Set(key, entry.value(), entry.expiresAtEpochMs())));
    aof.ensureSeqAtLeast(snap.watermarkSeq());
    aof.replay(
        (seq, op) -> {
          if (seq > snap.watermarkSeq()) {
            store.applyOp(op);
          }
          // seq <= watermark is guaranteed already reflected in the snapshot
          // (see triggerSnapshot() — the watermark is captured under the same
          // write lock as the state copy). Skipped purely to avoid redundant
          // work, not because replaying it again would be unsafe.
        });
  }

  public void set(String key, byte[] value, Long ttlMs) {
    Long expiresAt = ttlMs == null ? null : System.currentTimeMillis() + ttlMs;
    Op op = new Op.Set(key, value, expiresAt);
    lockForWrite();
    try {
      aof.append(op);
      long start = metrics.now();
      store.applyOp(op);
      metrics.record(Stage.MEMORY_UPDATE, start);
    } finally {
      writeLock.unlock();
    }
  }

  public boolean del(String key) {
    lockForWrite();
    try {
      aof.append(new Op.Del(key)); // logged unconditionally, see class javadoc
      long start = metrics.now();
      boolean existed = store.del(key);
      metrics.record(Stage.MEMORY_UPDATE, start);
      return existed;
    } finally {
      writeLock.unlock();
    }
  }

  public boolean expire(String key, long ttlMs) {
    long expiresAt = System.currentTimeMillis() + ttlMs;
    lockForWrite();
    try {
      aof.append(new Op.Expire(key, expiresAt)); // logged unconditionally, see class javadoc
      long start = metrics.now();
      boolean updated = store.expire(key, ttlMs);
      metrics.record(Stage.MEMORY_UPDATE, start);
      return updated;
    } finally {
      writeLock.unlock();
    }
  }

  public Optional<byte[]> get(String key) {
    return store.get(key);
  }

  public Optional<Long> ttl(String key) {
    return store.ttl(key);
  }

  public void triggerSnapshot() {
    writeLock.lock();
    long start = metrics.now();
    try {
      long watermark = aof.currentSeq();
      Map<String, Entry> stateCopy = store.allEntries();
      snapshots.writeSnapshot(stateCopy, watermark);
      aof.truncateUpTo(watermark);
      metrics.record(Stage.SNAPSHOT, start);
    } finally {
      writeLock.unlock();
    }
  }

  private void lockForWrite() {
    long start = metrics.now();
    writeLock.lock();
    metrics.record(Stage.LOCK_WAIT, start);
  }

  public int size() {
    return store.size();
  }

  public void shutdown() {
    if (snapshotScheduler != null) {
      snapshotScheduler.shutdownNow();
    }
    aof.close();
    store.shutdown();
  }
}
