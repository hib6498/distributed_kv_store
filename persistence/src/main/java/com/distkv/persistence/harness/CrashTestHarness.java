package com.distkv.persistence.harness;

import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.common.metrics.Metrics;
import com.distkv.core.KeyValueStore;
import com.distkv.persistence.FsyncPolicy;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Manual crash-recovery tool — NOT a JUnit test, because JUnit can't simulate a real `kill -9`.
 *
 * <p>Usage: java -cp ... com.distkv.persistence.harness.CrashTestHarness <dataDir> [maxWrites]
 *
 * <p>Run it, kill -9 it from another terminal at an arbitrary point, then run it again with the
 * SAME dataDir. The RECOVERED line on the second run should report a count >= the highest "WROTE
 * key-N" line printed before the kill, with no gaps — i.e. every key that was printed as WROTE
 * before the kill must be present after recovery.
 *
 * <p>The KV_APPENDFSYNC environment variable selects the flush policy (default: always). Both
 * policies must pass, since killing a process does not discard what the operating system holds.
 */
public class CrashTestHarness {

  public static void main(String[] args) throws Exception {
    if (args.length < 1) {
      System.err.println("Usage: CrashTestHarness <dataDir> [maxWrites]");
      System.exit(1);
    }
    Path dataDir = Path.of(args[0]);
    Files.createDirectories(dataDir);
    int maxWrites = args.length > 1 ? Integer.parseInt(args[1]) : 100_000;

    KeyValueStore store = new InMemoryKeyValueStore();
    FileAofLog aof = new FileAofLog(
            dataDir.resolve("aof.log"),
            FsyncPolicy.parse(System.getenv().getOrDefault("KV_APPENDFSYNC", "always")),
            Metrics.disabled());
    SnapshotStore snapshots = new SnapshotStore(dataDir.resolve("snapshot.dat"));

    // Snapshot every 2s so a real snapshot+truncate cycle gets exercised
    // by a long-running test, not just AOF replay from an ever-growing file.
    PersistentKeyValueStore pstore = new PersistentKeyValueStore(store, aof, snapshots, 2_000);

    int recoveredCount = pstore.size();
    System.out.println("RECOVERED size=" + recoveredCount);
    System.out.flush();

    for (int i = recoveredCount; i < maxWrites; i++) {
      String key = "key-" + i;
      pstore.set(key, ("val-" + i).getBytes(StandardCharsets.UTF_8), null);
      System.out.println("WROTE " + key);
      System.out.flush(); // must be visible before the next write, not buffered
      Thread.sleep(20);
    }

    pstore.shutdown();
    System.out.println("DONE");
  }
}
