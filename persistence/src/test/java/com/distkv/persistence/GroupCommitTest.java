package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.metrics.Metrics;
import com.distkv.core.InMemoryKeyValueStore;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GroupCommitTest {

  @TempDir Path tmp;

  private PersistentKeyValueStore store(FileAofLog aof) {
    return new PersistentKeyValueStore(
        new InMemoryKeyValueStore(), aof, new SnapshotStore(tmp.resolve("snapshot.dat")));
  }

  @Test
  void writesArrivingDuringAFlushShareTheNextOne() throws Exception {
    AtomicInteger flushes = new AtomicInteger();
    CountDownLatch flushing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    FileAofLog aof =
        new FileAofLog(
            tmp.resolve("aof.log"),
            Metrics.disabled(),
            channel -> {
              flushes.incrementAndGet();
              flushing.countDown();
              try {
                release.await();
              } catch (InterruptedException e) {
                throw new IOException(e);
              }
              channel.force(false);
            });
    PersistentKeyValueStore store = store(aof);

    List<CompletableFuture<Void>> writes = new ArrayList<>();
    writes.add(store.setAsync("first", new byte[1], null));
    assertTrue(flushing.await(5, TimeUnit.SECONDS));
    for (int i = 0; i < 50; i++) {
      writes.add(store.setAsync("key" + i, new byte[1], null));
    }
    assertTrue(writes.stream().noneMatch(CompletableFuture::isDone), "acked before the flush");

    release.countDown();
    CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
    assertEquals(2, flushes.get());
    store.shutdown();
  }

  @Test
  void aFailedFlushFailsTheWriteAndEveryLaterOne() throws Exception {
    FileAofLog aof =
        new FileAofLog(
            tmp.resolve("aof.log"),
            Metrics.disabled(),
            channel -> {
              throw new IOException("disk gone");
            });
    PersistentKeyValueStore store = store(aof);

    CompletableFuture<Void> write = store.setAsync("k", new byte[1], null);
    assertThrows(ExecutionException.class, () -> write.get(5, TimeUnit.SECONDS));
    assertThrows(RuntimeException.class, () -> store.set("k2", new byte[1], null));
    assertThrows(RuntimeException.class, store::triggerSnapshot);
    store.shutdown();
  }

  @Test
  void compactionWhileWritingKeepsEveryAcknowledgedWrite() throws Exception {
    FileAofLog aof = new FileAofLog(tmp.resolve("aof.log"));
    PersistentKeyValueStore store = store(aof);
    List<CompletableFuture<Void>> writes = new ArrayList<>();
    for (int i = 0; i < 2000; i++) {
      writes.add(store.setAsync("key" + i, new byte[10], null));
      if (i % 200 == 0) {
        store.triggerSnapshot();
      }
    }
    CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
    store.shutdown();

    PersistentKeyValueStore recovered = store(new FileAofLog(tmp.resolve("aof.log")));
    assertEquals(2000, recovered.size());
    recovered.shutdown();
  }
}
