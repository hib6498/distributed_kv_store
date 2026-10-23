package com.distkv.client;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.NodeInfo;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {

  private static final int KEYS = 30_000;

  private static List<NodeInfo> nodes(int n) {
    List<NodeInfo> list = new ArrayList<>();
    for (int i = 1; i <= n; i++) {
      list.add(new NodeInfo("n" + i, "localhost", 9000 + i));
    }
    return list;
  }

  @Test
  void emptyRingThrowsClearError() {
    ConsistentHashRing ring = new ConsistentHashRing();
    assertThrows(IllegalStateException.class, () -> ring.nodeForKey("anything"));
  }

  @Test
  void sameKeyAlwaysGoesToSameNode() {
    ConsistentHashRing ring = new ConsistentHashRing(nodes(3));
    NodeInfo first = ring.nodeForKey("user:42");
    for (int i = 0; i < 100; i++) {
      assertEquals(first, ring.nodeForKey("user:42"));
    }
  }

  @Test
  void singleNodeOwnsEverything() {
    ConsistentHashRing ring = new ConsistentHashRing(nodes(1));
    for (int i = 0; i < 100; i++) {
      assertEquals("n1", ring.nodeForKey("key:" + i).id());
    }
  }

  @Test
  void duplicateNodeIdsAreRejected() {
    List<NodeInfo> dup =
        List.of(new NodeInfo("n1", "localhost", 9001), new NodeInfo("n1", "localhost", 9002));
    assertThrows(IllegalArgumentException.class, () -> new ConsistentHashRing(dup));
  }

  @Test
  void ownershipDoesNotDependOnTheOrderNodesAreListed() {
    List<NodeInfo> forward = nodes(5);
    List<NodeInfo> reversed = new ArrayList<>(forward);
    Collections.reverse(reversed);
    ConsistentHashRing a = new ConsistentHashRing(forward);
    ConsistentHashRing b = new ConsistentHashRing(reversed);
    for (int i = 0; i < KEYS; i++) {
      String key = "key:" + i;
      assertEquals(
          a.nodeForKey(key),
          b.nodeForKey(key),
          "clients with different list order disagreed on " + key);
    }
  }

  @Test
  void ownershipDependsOnNodeIdNotOnAddress() {
    // This is what lets a node restart on a different port and keep its keys.
    ConsistentHashRing a =
        new ConsistentHashRing(
            List.of(new NodeInfo("n1", "host-a", 1), new NodeInfo("n2", "host-b", 2)));
    ConsistentHashRing b =
        new ConsistentHashRing(
            List.of(new NodeInfo("n1", "other-host", 7000), new NodeInfo("n2", "elsewhere", 7001)));
    for (int i = 0; i < 2_000; i++) {
      String key = "key:" + i;
      assertEquals(a.nodeForKey(key).id(), b.nodeForKey(key).id());
    }
  }

  @Test
  void keysSpreadReasonablyEvenlyOverThreeNodes() {
    // Measured on this exact ring: worst node is 4.1% off the mean. 15% leaves headroom.
    ConsistentHashRing ring = new ConsistentHashRing(nodes(3));
    Map<String, Integer> counts = new HashMap<>();
    for (int i = 0; i < KEYS; i++) {
      counts.merge(ring.nodeForKey("key:" + i).id(), 1, Integer::sum);
    }
    assertEquals(3, counts.size(), "every node should own some keys");
    double mean = KEYS / 3.0;
    for (Map.Entry<String, Integer> e : counts.entrySet()) {
      double deviation = Math.abs(e.getValue() - mean) / mean;
      assertTrue(
          deviation < 0.15,
          e.getKey()
              + " owns "
              + e.getValue()
              + " keys, "
              + (int) (deviation * 100)
              + "% off the mean");
    }
  }

  @Test
  void addingANodeOnlyMovesKeysToTheNewNode() {
    ConsistentHashRing three = new ConsistentHashRing(nodes(3));
    ConsistentHashRing four = new ConsistentHashRing(nodes(4));
    int moved = 0;
    for (int i = 0; i < KEYS; i++) {
      String key = "key:" + i;
      NodeInfo before = three.nodeForKey(key);
      NodeInfo after = four.nodeForKey(key);
      if (!before.equals(after)) {
        moved++;
        assertEquals("n4", after.id(), "key " + key + " moved between two OLD nodes");
      }
    }
    // Theory says about 1/4 (25%); measured 24.4%.
    double fraction = moved / (double) KEYS;
    assertTrue(fraction > 0.15 && fraction < 0.35, "moved " + (int) (fraction * 100) + "% of keys");
  }

  @Test
  void removingANodeOnlyMovesThatNodesKeys() {
    ConsistentHashRing four = new ConsistentHashRing(nodes(4));
    ConsistentHashRing three = new ConsistentHashRing(nodes(3)); // n4 removed
    for (int i = 0; i < KEYS; i++) {
      String key = "key:" + i;
      NodeInfo before = four.nodeForKey(key);
      if (!before.id().equals("n4")) {
        assertEquals(
            before,
            three.nodeForKey(key),
            "key " + key + " moved although its node was not removed");
      }
    }
  }

  @Test
  void updateMembersReplacesTheWholeList() {
    ConsistentHashRing ring = new ConsistentHashRing(nodes(3));
    ring.updateMembers(nodes(1));
    assertEquals(1, ring.members().size());
    for (int i = 0; i < 100; i++) {
      assertEquals("n1", ring.nodeForKey("key:" + i).id());
    }
  }

  @Test
  void membersAreReportedSortedById() {
    List<NodeInfo> shuffled = nodes(4);
    Collections.reverse(shuffled);
    ConsistentHashRing ring = new ConsistentHashRing(shuffled);
    assertEquals(
        List.of("n1", "n2", "n3", "n4"), ring.members().stream().map(NodeInfo::id).toList());
  }
}
