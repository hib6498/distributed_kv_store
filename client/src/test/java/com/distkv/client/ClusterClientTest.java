package com.distkv.client;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.NodeInfo;
import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.network.Command;
import com.distkv.network.KvClient;
import com.distkv.network.KvServer;
import com.distkv.network.Response;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Starts real servers (real Netty, real AOF files in a temp dir) inside the test JVM and drives
 * them through a ClusterClient.
 */
class ClusterClientTest {

  private final List<TestNode> started = new ArrayList<>();
  @TempDir Path tmp;

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private TestNode startNode(String dirName) throws Exception {
    TestNode node = new TestNode(tmp.resolve(dirName));
    started.add(node);
    return node;
  }

  @AfterEach
  void tearDown() {
    for (TestNode node : started) {
      node.stop();
    }
  }

  @Test
  void everyKeyLivesOnExactlyTheNodeTheRingPredicts() throws Exception {
    TestNode a = startNode("a");
    TestNode b = startNode("b");
    TestNode c = startNode("c");
    List<NodeInfo> infos = List.of(a.info("n1"), b.info("n2"), c.info("n3"));

    try (ClusterClient cluster = new ClusterClient(infos)) {
      for (int i = 0; i < 200; i++) {
        cluster.set("key-" + i, bytes("v" + i));
      }

      // Ask every node DIRECTLY (bypassing routing) for every key.
      Map<NodeInfo, KvClient> direct = new HashMap<>();
      try {
        for (NodeInfo n : infos) {
          direct.put(n, new KvClient(n.host(), n.port()));
        }
        Map<String, Integer> keysPerNode = new HashMap<>();
        for (int i = 0; i < 200; i++) {
          String key = "key-" + i;
          NodeInfo owner = cluster.owner(key);
          for (NodeInfo n : infos) {
            Response r = direct.get(n).send(new Command.Get(key));
            if (n.equals(owner)) {
              assertInstanceOf(Response.Value.class, r, key + " missing from its owner " + n.id());
              assertArrayEquals(bytes("v" + i), ((Response.Value) r).data());
              keysPerNode.merge(n.id(), 1, Integer::sum);
            } else {
              assertInstanceOf(Response.NotFound.class, r, key + " should NOT be on " + n.id());
            }
          }
        }
        assertEquals(
            3, keysPerNode.size(), "all three nodes should hold some keys: " + keysPerNode);
      } finally {
        direct.values().forEach(KvClient::close);
      }
    }
  }

  @Test
  void dataSurvivesRestartBecausePlacementDependsOnIdsNotPorts() throws Exception {
    TestNode a = startNode("a");
    TestNode b = startNode("b");
    TestNode c = startNode("c");
    try (ClusterClient cluster =
        new ClusterClient(List.of(a.info("n1"), b.info("n2"), c.info("n3")))) {
      for (int i = 0; i < 100; i++) {
        cluster.set("key-" + i, bytes("v" + i));
      }
    }
    a.stop();
    b.stop();
    c.stop();

    // Same data directories (so each node recovers from its own AOF),
    // but every node comes back on a DIFFERENT port.
    TestNode a2 = startNode("a");
    TestNode b2 = startNode("b");
    TestNode c2 = startNode("c");
    try (ClusterClient cluster =
        new ClusterClient(List.of(a2.info("n1"), b2.info("n2"), c2.info("n3")))) {
      for (int i = 0; i < 100; i++) {
        assertArrayEquals(
            bytes("v" + i),
            cluster
                .get("key-" + i)
                .orElseThrow(() -> new AssertionError("key lost across restart")));
      }
    }
  }

  @Test
  void aDeadNodeOnlyBreaksItsOwnKeys() throws Exception {
    TestNode a = startNode("a");
    TestNode b = startNode("b");
    TestNode c = startNode("c");
    List<NodeInfo> infos = List.of(a.info("n1"), b.info("n2"), c.info("n3"));

    try (ClusterClient cluster = new ClusterClient(infos, 2_000)) {
      String onN2 = null;
      String elsewhere = null;
      for (int i = 0; i < 1_000 && (onN2 == null || elsewhere == null); i++) {
        String key = "probe-" + i;
        if (cluster.owner(key).id().equals("n2")) {
          if (onN2 == null) {
            onN2 = key;
          }
        } else if (elsewhere == null) {
          elsewhere = key;
        }
      }
      final String deadKey = onN2;
      final String liveKey = elsewhere;
      assertNotNull(deadKey);
      assertNotNull(liveKey);

      cluster.set(deadKey, bytes("x"));
      cluster.set(liveKey, bytes("y"));

      b.stop(); // n2 goes away

      assertThrows(IOException.class, () -> cluster.get(deadKey));
      assertArrayEquals(bytes("y"), cluster.get(liveKey).orElseThrow());
    }
  }

  @Test
  void ttlWorksThroughTheCluster() throws Exception {
    TestNode a = startNode("a");
    TestNode b = startNode("b");
    try (ClusterClient cluster = new ClusterClient(List.of(a.info("n1"), b.info("n2")))) {
      cluster.set("session", bytes("token"), 300L);
      assertTrue(cluster.ttl("session").isPresent());
      assertTrue(cluster.ttl("session").get() <= 300L);

      Thread.sleep(500);

      assertTrue(cluster.get("session").isEmpty(), "key should have expired");
      assertTrue(cluster.ttl("session").isEmpty());
    }
  }

  @Test
  void delAndExpireReportWhetherTheKeyExisted() throws Exception {
    TestNode a = startNode("a");
    try (ClusterClient cluster = new ClusterClient(List.of(a.info("n1")))) {
      assertFalse(cluster.expire("nope", 1_000));
      assertFalse(cluster.del("nope"));

      cluster.set("k", bytes("v"));
      assertTrue(cluster.expire("k", 60_000));
      assertTrue(cluster.ttl("k").isPresent());
      assertTrue(cluster.del("k"));
      assertFalse(cluster.del("k"));
    }
  }

  @Test
  void updateMembersChangesWhereKeysAreRouted() throws Exception {
    TestNode a = startNode("a");
    TestNode b = startNode("b");
    try (ClusterClient cluster = new ClusterClient(List.of(a.info("n1"), b.info("n2")))) {
      cluster.updateMembers(List.of(a.info("n1")));
      for (int i = 0; i < 50; i++) {
        assertEquals("n1", cluster.owner("key-" + i).id());
      }
      cluster.set("only-on-a", bytes("v"));
      assertArrayEquals(bytes("v"), cluster.get("only-on-a").orElseThrow());
    }
  }

  @Test
  void constructionIsLazyAndUnreachableNodesSurfaceAsIOException() throws Exception {
    int freePort;
    try (ServerSocket s = new ServerSocket(0)) {
      freePort = s.getLocalPort();
    }
    try (ClusterClient cluster =
        new ClusterClient(List.of(new NodeInfo("ghost", "127.0.0.1", freePort)))) {
      assertThrows(IOException.class, () -> cluster.get("k")); // nothing is listening
    }
  }

  @Test
  void rejectsNonPositiveTtlAndEmptyMemberList() {
    assertThrows(IllegalArgumentException.class, () -> new ClusterClient(List.of()));
    try (ClusterClient cluster = new ClusterClient(List.of(new NodeInfo("n1", "127.0.0.1", 1)))) {
      assertThrows(IllegalArgumentException.class, () -> cluster.set("k", bytes("v"), 0L));
      assertThrows(IllegalArgumentException.class, () -> cluster.set("k", bytes("v"), -5L));
      assertThrows(IllegalArgumentException.class, () -> cluster.expire("k", 0));
    }
  }

  /** One in-process node: its own data directory and its own ephemeral port. */
  private static final class TestNode {
    final PersistentKeyValueStore store;
    final KvServer server;
    private boolean stopped;

    TestNode(Path dir) throws Exception {
      Files.createDirectories(dir);
      store =
          new PersistentKeyValueStore(
              new InMemoryKeyValueStore(),
              new FileAofLog(dir.resolve("aof.log")),
              new SnapshotStore(dir.resolve("snapshot.dat")));
      server = new KvServer(store, 0);
      server.start();
    }

    NodeInfo info(String id) {
      return new NodeInfo(id, "127.0.0.1", server.port());
    }

    synchronized void stop() {
      if (!stopped) {
        stopped = true;
        server.stop();
        store.shutdown();
      }
    }
  }
}
