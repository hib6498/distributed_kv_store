package com.distkv.persistence;

import com.distkv.common.Entry;
import com.distkv.common.Op;
import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import com.distkv.core.KeyValueStore;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Wires a KeyValueStore together with an AOF and periodic snapshots.
 *
 * <p>DURABILITY CONTRACT: every mutating call appends to the AOF and then applies the change to the
 * in-memory store, in that order, under one lock. The call is acknowledged (its future completes,
 * or the blocking form returns) only once the AOF's commit for the record completes; how durable
 * that makes it depends on the log's {@link FsyncPolicy}. The store is never mutated without the op
 * having been logged first.
 *
 * <p>VISIBILITY: a change can be read by others shortly before its writer is acknowledged.
 *
 * <p>Note this applies uniformly to set/del/expire, including cases like deleting a key that
 * doesn't exist: the Del is still logged unconditionally before checking whether it actually did
 * anything. That's deliberate — Ops are all idempotent absolute assignments (Set replaces a value
 * outright, Del removes if present, Expire sets an absolute timestamp), so logging a no-op delete
 * is harmless, and it keeps the append-before-apply ordering uniform across every mutating method
 * instead of being an exception for del/expire.
 *
 * <p>CONCURRENCY: a single write lock serializes appends, memory updates and snapshotting, which
 * gives an exact snapshot watermark. Waiting for durability happens outside the lock, so that many
 * writes can share one fsync.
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
    await(setAsync(key, value, ttlMs));
  }

  public boolean del(String key) {
    return await(delAsync(key));
  }

  public boolean expire(String key, long ttlMs) {
    return await(expireAsync(key, ttlMs));
  }

  public CompletableFuture<Void> setAsync(String key, byte[] value, Long ttlMs) {
    Long expiresAt = ttlMs == null ? null : System.currentTimeMillis() + ttlMs;
    Op op = new Op.Set(key, value, expiresAt);
    lockForWrite();
    try {
      long seq = aof.append(op);
      long start = metrics.now();
      store.applyOp(op);
      metrics.record(Stage.MEMORY_UPDATE, start);
      return commit(seq);
    } finally {
      writeLock.unlock();
    }
  }

  public CompletableFuture<Boolean> delAsync(String key) {
    lockForWrite();
    try {
      long seq = aof.append(new Op.Del(key)); // logged unconditionally, see class javadoc
      long start = metrics.now();
      boolean existed = store.del(key);
      metrics.record(Stage.MEMORY_UPDATE, start);
      return commit(seq).thenApply(v -> existed);
    } finally {
      writeLock.unlock();
    }
  }

  public CompletableFuture<Boolean> expireAsync(String key, long ttlMs) {
    long expiresAt = System.currentTimeMillis() + ttlMs;
    lockForWrite();
    try {
      long seq = aof.append(new Op.Expire(key, expiresAt)); // logged unconditionally
      long start = metrics.now();
      boolean updated = store.expire(key, ttlMs);
      metrics.record(Stage.MEMORY_UPDATE, start);
      return commit(seq).thenApply(v -> updated);
    } finally {
      writeLock.unlock();
    }
  }

  private CompletableFuture<Void> commit(long seq) {
    long start = metrics.now();
    CompletableFuture<Void> committed = aof.commit(seq);
    committed.thenRun(() -> metrics.record(Stage.COMMIT_WAIT, start));
    return committed;
  }

  private static <T> T await(CompletableFuture<T> future) {
    try {
      return future.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      throw e;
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
      // A snapshot taken after a failed flush would persist writes that were reported as failed.
      aof.checkHealthy();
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
      // A running snapshot is left to finish: interrupting it would close the file channels it
      // is using and mark the log as failed.
      snapshotScheduler.shutdown();
      try {
        snapshotScheduler.awaitTermination(30, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    aof.close();
    store.shutdown();
  }
}
