package com.distkv.cli;

import com.distkv.client.ClusterClient;
import com.distkv.client.KvException;
import com.distkv.common.NodeInfo;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Interactive command line for the cluster.
 *
 * <p>Usage: cli [--nodes id=host:port,id=host:port,...]
 *
 * <p>With no --nodes (and no KV_NODES environment variable) it uses the 3-node local cluster that
 * scripts/cluster.sh starts: n1=localhost:9001,n2=localhost:9002,n3=localhost:9003
 *
 * <p>IMPORTANT: the ids (n1, n2, ...) decide where keys live, not the addresses. Every client must
 * use the same ids for the same nodes.
 *
 * <p>Prompts go to stderr and results to stdout, so piping works cleanly: printf 'set a 1\nget a\n'
 * | cli
 */
public class Cli {

  static final String DEFAULT_NODES = "n1=localhost:9001,n2=localhost:9002,n3=localhost:9003";

  public static void main(String[] args) throws IOException {
    String spec = System.getenv("KV_NODES");
    for (int i = 0; i < args.length; i++) {
      switch (args[i]) {
        case "--nodes" -> {
          if (i + 1 >= args.length) {
            System.err.println("--nodes needs a value");
            System.exit(2);
          }
          spec = args[++i];
        }
        case "--help", "-h" -> {
          System.out.println("Usage: cli [--nodes id=host:port,id=host:port,...]");
          System.out.println("Default nodes: " + DEFAULT_NODES);
          return;
        }
        default -> {
          System.err.println("Unknown argument: " + args[i]);
          System.exit(2);
        }
      }
    }
    if (spec == null || spec.isBlank()) {
      spec = DEFAULT_NODES;
    }

    List<NodeInfo> nodes;
    try {
      nodes = parseNodes(spec);
    } catch (IllegalArgumentException e) {
      System.err.println("Bad node list: " + e.getMessage());
      System.err.println("Expected: id=host:port,id=host:port,...  e.g. " + DEFAULT_NODES);
      System.exit(2);
      return;
    }
    try (ClusterClient client = new ClusterClient(nodes, 3_000)) {
      System.err.println("Connected to ring of " + nodes.size() + " node(s): " + describe(nodes));
      System.err.println("Type 'help' for commands. Connections are opened on first use.");
      BufferedReader in =
          new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
      run(client, in, System.out, System.err);
    }
  }

  static List<NodeInfo> parseNodes(String spec) {
    List<NodeInfo> nodes = new ArrayList<>();
    for (String part : spec.split(",")) {
      if (!part.isBlank()) {
        nodes.add(NodeInfo.parse(part));
      }
    }
    if (nodes.isEmpty()) {
      throw new IllegalArgumentException("No nodes given");
    }
    return nodes;
  }

  private static String describe(List<NodeInfo> nodes) {
    StringBuilder sb = new StringBuilder();
    for (NodeInfo n : nodes) {
      if (!sb.isEmpty()) {
        sb.append(", ");
      }
      sb.append(n.id()).append('=').append(n.address());
    }
    return sb.toString();
  }

  /** The read-eval-print loop. Separate from main() so it can be driven from tests. */
  static void run(ClusterClient client, BufferedReader in, PrintStream out, PrintStream prompt)
      throws IOException {
    while (true) {
      prompt.print("kv> ");
      prompt.flush();
      String line = in.readLine();
      if (line == null) {
        return; // end of input
      }
      line = line.trim();
      if (line.isEmpty()) {
        continue;
      }
      String lower = line.toLowerCase(Locale.ROOT);
      if (lower.equals("quit") || lower.equals("exit")) {
        return;
      }
      try {
        execute(client, line, out);
      } catch (IllegalArgumentException | KvException | IOException e) {
        out.println("ERR " + e.getMessage());
      }
    }
  }

  private static void execute(ClusterClient c, String line, PrintStream out) throws IOException {
    String[] parts = line.split("\\s+", 2);
    String cmd = parts[0].toLowerCase(Locale.ROOT);
    String rest = parts.length > 1 ? parts[1].trim() : "";

    switch (cmd) {
      case "help" -> help(out);
      case "nodes" -> {
        for (NodeInfo n : c.members()) {
          out.println(n.id() + "  " + n.address());
        }
      }
      case "where" -> {
        String key = requireArgs(rest, 1, "where <key>")[0];
        NodeInfo n = c.owner(key);
        out.println(key + " -> " + n.id() + " (" + n.address() + ")");
      }
      case "set" -> {
        String[] a = requireArgs(rest, 2, "set <key> <value>");
        c.set(a[0], utf8(a[1]));
        out.println("OK");
      }
      case "setex" -> {
        String[] a = requireArgs(rest, 3, "setex <key> <seconds> <value>");
        c.set(a[0], utf8(a[2]), seconds(a[1]));
        out.println("OK");
      }
      case "get" -> {
        String key = requireArgs(rest, 1, "get <key>")[0];
        Optional<byte[]> v = c.get(key);
        out.println(
            v.map(b -> "\"" + new String(b, StandardCharsets.UTF_8) + "\"").orElse("(nil)"));
      }
      case "del" -> {
        String key = requireArgs(rest, 1, "del <key>")[0];
        out.println("(integer) " + (c.del(key) ? 1 : 0));
      }
      case "expire" -> {
        String[] a = requireArgs(rest, 2, "expire <key> <seconds>");
        out.println("(integer) " + (c.expire(a[0], seconds(a[1])) ? 1 : 0));
      }
      case "ttl" -> {
        String key = requireArgs(rest, 1, "ttl <key>")[0];
        Optional<Long> ttl = c.ttl(key);
        out.println(ttl.map(ms -> ms + " ms").orElse("(nil)  [no such key, or no expiry]"));
      }
      case "fill" -> fill(c, rest, out);
      case "check" -> check(c, rest, out);
      default -> out.println("ERR unknown command '" + cmd + "'. Type 'help'.");
    }
  }

  /** Writes n keys and reports how many landed on each node. */
  private static void fill(ClusterClient c, String rest, PrintStream out) throws IOException {
    String[] a = rest.isEmpty() ? new String[0] : rest.split("\\s+");
    if (a.length < 1) {
      throw new IllegalArgumentException("usage: fill <count> [prefix]");
    }
    int n = count(a[0]);
    String prefix = a.length > 1 ? a[1] : "key";
    Map<String, Integer> perNode = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      String key = prefix + ":" + i;
      c.set(key, utf8("value-" + i));
      perNode.merge(c.owner(key).id(), 1, Integer::sum);
    }
    out.println(
        "Wrote " + n + " keys (" + prefix + ":0 .. " + prefix + ":" + (n - 1) + "). Distribution:");
    for (Map.Entry<String, Integer> e : perNode.entrySet()) {
      double pct = 100.0 * e.getValue() / n;
      out.printf(
          "  %-6s %6d  %5.1f%%  %s%n",
          e.getKey(), e.getValue(), pct, "#".repeat((int) Math.round(pct / 2)));
    }
  }

  /** Reads back keys written by fill and reports found / missing / unreachable. */
  private static void check(ClusterClient c, String rest, PrintStream out) {
    String[] a = rest.isEmpty() ? new String[0] : rest.split("\\s+");
    if (a.length < 1) {
      throw new IllegalArgumentException("usage: check <count> [prefix]");
    }
    int n = count(a[0]);
    String prefix = a.length > 1 ? a[1] : "key";
    int found = 0;
    int missing = 0;
    int wrong = 0;
    Map<String, Integer> unreachable = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      String key = prefix + ":" + i;
      try {
        Optional<byte[]> v = c.get(key);
        if (v.isEmpty()) {
          missing++;
        } else if (new String(v.get(), StandardCharsets.UTF_8).equals("value-" + i)) {
          found++;
        } else {
          wrong++;
        }
      } catch (IOException e) {
        unreachable.merge(c.owner(key).id(), 1, Integer::sum);
      }
    }
    int unreachableTotal = unreachable.values().stream().mapToInt(Integer::intValue).sum();
    out.println(
        "Checked "
            + n
            + " keys: "
            + found
            + " found, "
            + missing
            + " missing, "
            + wrong
            + " wrong value, "
            + unreachableTotal
            + " unreachable");
    for (Map.Entry<String, Integer> e : unreachable.entrySet()) {
      out.println("  unreachable on " + e.getKey() + ": " + e.getValue() + " keys (node down?)");
    }
  }

  private static void help(PrintStream out) {
    out.println("Commands (case-insensitive):");
    out.println("  set <key> <value>              store a value (the value may contain spaces)");
    out.println("  setex <key> <seconds> <value>  store a value that expires");
    out.println("  get <key>                      read a value");
    out.println("  del <key>                      delete a key");
    out.println("  expire <key> <seconds>         set/replace a key's expiry");
    out.println("  ttl <key>                      milliseconds left before expiry");
    out.println("  where <key>                    which node owns this key (no network call)");
    out.println("  nodes                          list the nodes in the ring");
    out.println(
        "  fill <count> [prefix]          write many keys and show how they spread across nodes");
    out.println(
        "  check <count> [prefix]         read them back; shows what is unreachable if a node is down");
    out.println("  quit | exit");
  }

  // ------------------------------------------------------------ helpers

  /** Splits into exactly 'needed' pieces (the last piece keeps the rest of the line). */
  private static String[] requireArgs(String rest, int needed, String usage) {
    if (rest.isEmpty()) {
      throw new IllegalArgumentException("usage: " + usage);
    }
    String[] a = rest.split("\\s+", needed);
    if (a.length < needed) {
      throw new IllegalArgumentException("usage: " + usage);
    }
    return a;
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static long seconds(String s) {
    try {
      long v = Long.parseLong(s);
      if (v <= 0) {
        throw new IllegalArgumentException("seconds must be a positive whole number");
      }
      return v * 1000L;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "seconds must be a positive whole number, got '" + s + "'");
    }
  }

  private static int count(String s) {
    try {
      int v = Integer.parseInt(s);
      if (v <= 0) {
        throw new IllegalArgumentException("count must be a positive whole number");
      }
      return v;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("count must be a positive whole number, got '" + s + "'");
    }
  }
}
