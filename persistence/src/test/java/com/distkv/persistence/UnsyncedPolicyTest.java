package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.Op;
import com.distkv.common.metrics.Metrics;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class UnsyncedPolicyTest {

  private static final Op OP = new Op.Del("k");

  @TempDir Path tmp;

  private FileAofLog log(Duration interval, FileAofLog.Syncer syncer) throws IOException {
    return new FileAofLog(
        tmp.resolve("aof.log"), FsyncPolicy.EVERYSEC, interval, Metrics.disabled(), syncer);
  }

  @Test
  void commitDoesNotWaitForAFlushAndCloseFlushes() throws Exception {
    AtomicInteger flushes = new AtomicInteger();
    FileAofLog aof = log(Duration.ofHours(1), channel -> flushes.incrementAndGet());

    assertTrue(aof.commit(aof.append(OP)).isDone());
    assertEquals(0, flushes.get());

    aof.close();
    assertEquals(1, flushes.get());
  }

  @Test
  void underNoNothingIsFlushedUntilClose() throws Exception {
    AtomicInteger flushes = new AtomicInteger();
    FileAofLog aof =
        new FileAofLog(
            tmp.resolve("aof.log"),
            FsyncPolicy.NO,
            Duration.ofMillis(10),
            Metrics.disabled(),
            channel -> flushes.incrementAndGet());

    assertTrue(aof.commit(aof.append(OP)).isDone());
    Thread.sleep(100);
    assertEquals(0, flushes.get());

    aof.close();
    assertEquals(1, flushes.get());
  }

  @Test
  void flushesOnTheTimerOnlyWhenThereIsSomethingNew() throws Exception {
    AtomicInteger flushes = new AtomicInteger();
    CountDownLatch flushed = new CountDownLatch(1);
    FileAofLog aof =
        log(
            Duration.ofMillis(20),
            channel -> {
              flushes.incrementAndGet();
              flushed.countDown();
            });

    aof.append(OP);
    assertTrue(flushed.await(5, TimeUnit.SECONDS));
    Thread.sleep(200);
    assertEquals(1, flushes.get());
    aof.close();
  }

  @Test
  void aFailedBackgroundFlushRejectsLaterWrites() throws Exception {
    FileAofLog aof =
        log(
            Duration.ofMillis(20),
            channel -> {
              throw new IOException("disk gone");
            });
    aof.append(OP);

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    assertThrows(
        RuntimeException.class,
        () -> {
          while (System.nanoTime() < deadline) {
            aof.append(OP);
            Thread.sleep(5);
          }
        });
    aof.close();
  }
}
