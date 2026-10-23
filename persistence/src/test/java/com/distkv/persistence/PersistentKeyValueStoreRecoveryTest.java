package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.core.KeyValueStore;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PersistentKeyValueStoreRecoveryTest {

  private PersistentKeyValueStore open(Path dataDir) throws Exception {
    KeyValueStore store = new InMemoryKeyValueStore();
    FileAofLog aof = new FileAofLog(dataDir.resolve("aof.log"));
    SnapshotStore snapshots = new SnapshotStore(dataDir.resolve("snapshot.dat"));
    return new PersistentKeyValueStore(store, aof, snapshots);
  }

  @Test
  void recoversFromAofAloneWithNoSnapshot(@TempDir Path dataDir) throws Exception {
    PersistentKeyValueStore pstore = open(dataDir);
    pstore.set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    pstore.set("k2", "v2".getBytes(StandardCharsets.UTF_8), null);
    pstore.del("k1");
    pstore.shutdown();

    PersistentKeyValueStore reopened = open(dataDir);
    assertTrue(reopened.get("k1").isEmpty());
    assertEquals("v2", new String(reopened.get("k2").get(), StandardCharsets.UTF_8));
    reopened.shutdown();
  }

  @Test
  void recoversCorrectlyAfterSnapshotAndTruncate(@TempDir Path dataDir) throws Exception {
    PersistentKeyValueStore pstore = open(dataDir);
    pstore.set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    pstore.set("k2", "v2".getBytes(StandardCharsets.UTF_8), null);
    pstore.triggerSnapshot(); // snapshot write + AOF truncation happens here

    // These happen after the snapshot — they exist only in the (now-rotated) AOF.
    pstore.set("k3", "v3".getBytes(StandardCharsets.UTF_8), null);
    pstore.del("k1"); // deletes something that WAS captured in the snapshot

    pstore.shutdown();

    PersistentKeyValueStore reopened = open(dataDir);
    assertTrue(
        reopened.get("k1").isEmpty(),
        "a delete that happened after the snapshot must survive recovery");
    assertEquals("v2", new String(reopened.get("k2").get(), StandardCharsets.UTF_8));
    assertEquals("v3", new String(reopened.get("k3").get(), StandardCharsets.UTF_8));
    reopened.shutdown();
  }

  @Test
  void ttlSurvivesRecovery(@TempDir Path dataDir) throws Exception {
    PersistentKeyValueStore pstore = open(dataDir);
    pstore.set("k1", "v1".getBytes(StandardCharsets.UTF_8), 60_000L);
    pstore.shutdown();

    PersistentKeyValueStore reopened = open(dataDir);
    assertTrue(reopened.ttl("k1").isPresent());
    long remaining = reopened.ttl("k1").get();
    assertTrue(remaining > 0 && remaining <= 60_000L);
    reopened.shutdown();
  }

  @Test
  void deletingNonExistentKeyIsLoggedButHarmlessOnReplay(@TempDir Path dataDir) throws Exception {
    PersistentKeyValueStore pstore = open(dataDir);
    assertFalse(
        pstore.del("never-existed")); // still gets logged internally, per the class's design note
    pstore.set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    pstore.shutdown();

    PersistentKeyValueStore reopened = open(dataDir);
    assertEquals("v1", new String(reopened.get("k1").get(), StandardCharsets.UTF_8));
    assertEquals(1, reopened.size());
    reopened.shutdown();
  }
}
