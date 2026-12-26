package com.distkv.server;

import com.distkv.common.metrics.Metrics;
import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.core.KeyValueStore;
import com.distkv.network.KvServer;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.FsyncPolicy;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Usage: java -cp ... com.distkv.server.Main <dataDir> <port> [snapshotIntervalMs]
 * [--appendfsync always|everysec|no] [--metrics on|off] [--metrics-warmup-seconds N]
 *
 * <p>A single-node process with no sharding or membership awareness. Run several of these on
 * different ports and data directories to get a cluster for the client to route across.
 */
public class Main {

  private static final String USAGE =
      "Usage: Main <dataDir> <port> [snapshotIntervalMs] "
          + "[--appendfsync always|everysec|no] [--metrics on|off] [--metrics-warmup-seconds N]";
  private static final long METRICS_REPORT_SECONDS = 10;

  public static void main(String[] args) throws Exception {
    List<String> positional = new ArrayList<>();
    FsyncPolicy fsyncPolicy = FsyncPolicy.ALWAYS;
    boolean metricsOn = false;
    long warmupSeconds = 0;
    for (int i = 0; i < args.length; i++) {
      switch (args[i]) {
        case "--appendfsync" -> fsyncPolicy = parsePolicy(value(args, ++i));
        case "--metrics" -> metricsOn = parseOnOff(value(args, ++i));
        case "--metrics-warmup-seconds" -> warmupSeconds = Long.parseLong(value(args, ++i));
        default -> positional.add(args[i]);
      }
    }
    if (positional.size() < 2 || positional.size() > 3) {
      exitWithUsage();
    }
    Path dataDir = Path.of(positional.get(0));
    int port = Integer.parseInt(positional.get(1));
    long snapshotIntervalMs =
        positional.size() > 2 ? Long.parseLong(positional.get(2)) : 30_000L;

    Files.createDirectories(dataDir);

    Metrics metrics =
        metricsOn ? Metrics.enabled(TimeUnit.SECONDS.toNanos(warmupSeconds)) : Metrics.disabled();
    KeyValueStore store = new InMemoryKeyValueStore();
    FileAofLog aof = new FileAofLog(dataDir.resolve("aof.log"), fsyncPolicy, metrics);
    SnapshotStore snapshots = new SnapshotStore(dataDir.resolve("snapshot.dat"));
    PersistentKeyValueStore pstore =
        new PersistentKeyValueStore(store, aof, snapshots, snapshotIntervalMs, metrics);

    System.out.println("Recovered " + pstore.size() + " keys from " + dataDir);
    System.out.println("appendfsync=" + fsyncPolicy);

    KvServer server = new KvServer(pstore, port, metrics);
    server.start();
    System.out.println("Listening on port " + server.port());

    if (metricsOn) {
      startReporting(metrics);
    }

    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  System.out.println("Shutting down...");
                  server.stop();
                  pstore.shutdown();
                  System.out.print(metrics.totalReport());
                  System.out.flush();
                }));

    server.awaitTermination();
  }

  private static void startReporting(Metrics metrics) {
    ScheduledExecutorService reporter =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "metrics-reporter");
              t.setDaemon(true);
              return t;
            });
    reporter.scheduleAtFixedRate(
        () -> System.out.print(metrics.intervalReport()),
        METRICS_REPORT_SECONDS,
        METRICS_REPORT_SECONDS,
        TimeUnit.SECONDS);
  }

  private static String value(String[] args, int i) {
    if (i >= args.length) {
      exitWithUsage();
    }
    return args[i];
  }

  private static FsyncPolicy parsePolicy(String value) {
    try {
      return FsyncPolicy.parse(value);
    } catch (IllegalArgumentException e) {
      System.err.println(e.getMessage());
      exitWithUsage();
      throw e; // unreachable: exitWithUsage does not return
    }
  }

  private static boolean parseOnOff(String value) {
    if (!value.equals("on") && !value.equals("off")) {
      exitWithUsage();
    }
    return value.equals("on");
  }

  private static void exitWithUsage() {
    System.err.println(USAGE);
    System.exit(1);
  }
}
