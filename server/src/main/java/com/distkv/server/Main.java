package com.distkv.server;

import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.core.KeyValueStore;
import com.distkv.network.KvServer;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Usage: java -cp ... com.distkv.server.Main <dataDir> <port> [snapshotIntervalMs]
 *
 * <p>A single-node process: no sharding or membership awareness yet — that's Phase 4/5. Run several
 * of these on different ports/dataDirs to get a multi-process cluster to test the client's routing
 * against.
 */
public class Main {

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("Usage: Main <dataDir> <port> [snapshotIntervalMs]");
      System.exit(1);
    }
    Path dataDir = Path.of(args[0]);
    int port = Integer.parseInt(args[1]);
    long snapshotIntervalMs = args.length > 2 ? Long.parseLong(args[2]) : 30_000L;

    Files.createDirectories(dataDir);

    KeyValueStore store = new InMemoryKeyValueStore();
    FileAofLog aof = new FileAofLog(dataDir.resolve("aof.log"));
    SnapshotStore snapshots = new SnapshotStore(dataDir.resolve("snapshot.dat"));
    PersistentKeyValueStore pstore =
        new PersistentKeyValueStore(store, aof, snapshots, snapshotIntervalMs);

    System.out.println("Recovered " + pstore.size() + " keys from " + dataDir);

    KvServer server = new KvServer(pstore, port);
    server.start();
    System.out.println("Listening on port " + server.port());

    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  System.out.println("Shutting down...");
                  server.stop();
                  pstore.shutdown();
                }));

    server.awaitTermination();
  }
}
