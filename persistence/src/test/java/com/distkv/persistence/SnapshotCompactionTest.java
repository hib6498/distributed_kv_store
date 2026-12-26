package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.core.InMemoryKeyValueStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotCompactionTest {

  @TempDir Path tmp;

  private PersistentKeyValueStore open(long snapshotIntervalMs) throws IOException {
    return new PersistentKeyValueStore(
        new InMemoryKeyValueStore(),
        new FileAofLog(tmp.resolve("aof.log")),
        new SnapshotStore(tmp.resolve("snapshot.dat")),
        snapshotIntervalMs);
  }

  @Test
  void snapshotEmptiesTheLogAndLaterWritesSurviveARestart() throws Exception {
    PersistentKeyValueStore store = open(0);
    store.set("before", new byte[] {1}, null);
    store.triggerSnapshot();
    assertEquals(0, Files.size(tmp.resolve("aof.log")));

    store.set("after", new byte[] {2}, null);
    store.shutdown();

    PersistentKeyValueStore recovered = open(0);
    assertArrayEquals(new byte[] {1}, recovered.get("before").orElseThrow());
    assertArrayEquals(new byte[] {2}, recovered.get("after").orElseThrow());
    recovered.shutdown();
  }

  @Test
  void shuttingDownDuringSnapshotsLosesNothing() throws Exception {
    for (int round = 0; round < 10; round++) {
      PersistentKeyValueStore store = open(1);
      for (int i = 0; i < 100; i++) {
        store.set("k" + round + "-" + i, new byte[100], null);
      }
      store.shutdown();
    }
    PersistentKeyValueStore recovered = open(0);
    assertEquals(1000, recovered.size());
    recovered.shutdown();
  }
}
