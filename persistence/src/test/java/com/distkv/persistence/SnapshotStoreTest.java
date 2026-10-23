package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.Entry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotStoreTest {

  @Test
  void loadingWithNoSnapshotFileReturnsEmpty(@TempDir Path tmp) {
    SnapshotStore snapshots = new SnapshotStore(tmp.resolve("snapshot.dat"));
    var result = snapshots.loadSnapshot();
    assertEquals(0, result.watermarkSeq());
    assertTrue(result.entries().isEmpty());
  }

  @Test
  void roundTripsSnapshotState(@TempDir Path tmp) {
    SnapshotStore snapshots = new SnapshotStore(tmp.resolve("snapshot.dat"));
    Map<String, Entry> state =
        Map.of(
            "k1", new Entry("v1".getBytes(StandardCharsets.UTF_8), null),
            "k2", new Entry("v2".getBytes(StandardCharsets.UTF_8), 99999L));

    snapshots.writeSnapshot(state, 42L);
    var result = snapshots.loadSnapshot();

    assertEquals(42L, result.watermarkSeq());
    assertEquals(2, result.entries().size());
    assertEquals("v1", new String(result.entries().get("k1").value(), StandardCharsets.UTF_8));
    assertEquals(99999L, result.entries().get("k2").expiresAtEpochMs());
    assertNull(result.entries().get("k1").expiresAtEpochMs());
  }

  @Test
  void orphanedTmpFileFromCrashIsCleanedUpOnConstruction(@TempDir Path tmp) throws Exception {
    Path tmpFile = tmp.resolve("snapshot.dat.tmp");
    Files.writeString(tmpFile, "garbage left behind by a crashed write");

    new SnapshotStore(tmp.resolve("snapshot.dat")); // constructor should clean it up

    assertFalse(Files.exists(tmpFile));
  }

  @Test
  void writingASecondSnapshotReplacesTheFirst(@TempDir Path tmp) {
    SnapshotStore snapshots = new SnapshotStore(tmp.resolve("snapshot.dat"));
    snapshots.writeSnapshot(
        Map.of("k1", new Entry("v1".getBytes(StandardCharsets.UTF_8), null)), 10L);
    snapshots.writeSnapshot(
        Map.of("k2", new Entry("v2".getBytes(StandardCharsets.UTF_8), null)), 20L);

    var result = snapshots.loadSnapshot();
    assertEquals(20L, result.watermarkSeq());
    assertEquals(1, result.entries().size());
    assertTrue(result.entries().containsKey("k2"));
  }
}
