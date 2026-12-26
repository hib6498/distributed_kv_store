package com.distkv.bench;

import com.distkv.network.Command;
import com.distkv.network.KvClient;
import com.distkv.network.Response;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Closed-loop SET load against one server: every connection sends its next request only after the
 * previous reply, so the connection count is also the number of requests in flight.
 *
 * <p>Options: --host, --port, --connections, --warmup (seconds), --duration (seconds),
 * --value-size (bytes), --keys (size of the key space).
 */
public final class LoadGenerator {

  private final Map<String, String> options;
  private final Recorder latencies = new Recorder(3);
  private final LongAdder errors = new LongAdder();

  private LoadGenerator(Map<String, String> options) {
    this.options = options;
  }

  public static void main(String[] args) throws Exception {
    Map<String, String> options =
        new HashMap<>(
            Map.of(
                "host", "localhost",
                "port", "9001",
                "connections", "16",
                "warmup", "10",
                "duration", "30",
                "value-size", "100",
                "keys", "100000"));
    for (int i = 0; i < args.length; i += 2) {
      String name = args[i].startsWith("--") ? args[i].substring(2) : "";
      if (!options.containsKey(name) || i + 1 >= args.length) {
        System.err.println("Unknown or incomplete option: " + args[i]);
        System.exit(1);
      }
      options.put(name, args[i + 1]);
    }
    new LoadGenerator(options).run();
  }

  private int number(String name) {
    return Integer.parseInt(options.get(name));
  }

  private void run() throws Exception {
    int connections = number("connections");
    byte[] value = new byte[number("value-size")];
    ThreadLocalRandom.current().nextBytes(value);

    EventLoopGroup group = new NioEventLoopGroup();
    List<KvClient> clients = new ArrayList<>();
    try {
      for (int i = 0; i < connections; i++) {
        clients.add(connect(group));
      }

      long measureFrom = System.nanoTime() + TimeUnit.SECONDS.toNanos(number("warmup"));
      long measureUntil = measureFrom + TimeUnit.SECONDS.toNanos(number("duration"));
      List<Thread> workers = new ArrayList<>();
      for (KvClient client : clients) {
        Thread worker = new Thread(() -> drive(client, value, measureFrom, measureUntil));
        workers.add(worker);
        worker.start();
      }
      for (Thread worker : workers) {
        worker.join();
      }
    } finally {
      clients.forEach(KvClient::close);
      group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
    }
    report(connections);
  }

  private KvClient connect(EventLoopGroup group) throws IOException, InterruptedException {
    return new KvClient(
        options.get("host"), number("port"), KvClient.DEFAULT_REQUEST_TIMEOUT_MS, group);
  }

  private void drive(KvClient client, byte[] value, long measureFrom, long measureUntil) {
    int keys = number("keys");
    while (true) {
      long start = System.nanoTime();
      if (start >= measureUntil) {
        return;
      }
      String key = "key:" + ThreadLocalRandom.current().nextInt(keys);
      boolean ok;
      try {
        ok = client.send(new Command.Set(key, value, null)) instanceof Response.Ok;
      } catch (IOException e) {
        // A failed connection stays closed, so this worker stops and the error is reported.
        errors.increment();
        System.err.println("Connection lost: " + e.getMessage());
        return;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
      long end = System.nanoTime();
      if (!ok) {
        errors.increment();
      } else if (start >= measureFrom && end <= measureUntil) {
        latencies.recordValue(end - start);
      }
    }
  }

  private void report(int connections) {
    Histogram h = latencies.getIntervalHistogram();
    System.out.printf(
        "RESULT connections=%d ops_per_sec=%.0f mean_us=%.1f p50_us=%.1f p99_us=%.1f "
            + "max_us=%.1f errors=%d%n",
        connections,
        h.getTotalCount() / (double) number("duration"),
        h.getMean() / 1_000,
        h.getValueAtPercentile(50) / 1_000.0,
        h.getValueAtPercentile(99) / 1_000.0,
        h.getMaxValue() / 1_000.0,
        errors.sum());
  }
}
