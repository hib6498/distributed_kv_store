package com.distkv.client;

import com.distkv.common.NodeInfo;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Consistent hash ring with virtual nodes.
 *
 * <p>Each physical node is placed on the ring at {@code virtualNodes} positions, derived from
 * "nodeId#i". A key belongs to the first position at or after the key's own hash, wrapping around
 * at the end. The point of doing it this way (rather than hash % nodeCount) is that changing
 * membership only moves the keys adjacent to the changed node's positions: adding a 4th node to a
 * 3-node cluster moves roughly 1/4 of keys, all of them TO the new node, instead of reshuffling
 * nearly everything.
 *
 * <p>Determinism matters more than usual here: every client must compute the same owner for the
 * same key, or writes and reads land on different nodes. So (a) positions come only from node ids,
 * never from list order, and (b) hash-position collisions are resolved by node id order, not
 * insertion order.
 *
 * <p>Reads are lock-free: membership updates build a brand-new ring and swap it in through a single
 * volatile write.
 */
public final class ConsistentHashRing implements ShardRouter {

  public static final int DEFAULT_VIRTUAL_NODES = 150;
  // MD5 is used purely for its distribution properties, not for security.
  // MessageDigest isn't thread-safe, so keep one per thread.
  private static final ThreadLocal<MessageDigest> MD5 =
      ThreadLocal.withInitial(
          () -> {
            try {
              return MessageDigest.getInstance("MD5");
            } catch (NoSuchAlgorithmException e) {
              throw new IllegalStateException("MD5 not available", e);
            }
          });
  private final int virtualNodes;
  private volatile RingState state = new RingState(new TreeMap<>(), List.of());
  public ConsistentHashRing() {
    this(DEFAULT_VIRTUAL_NODES);
  }

  public ConsistentHashRing(int virtualNodes) {
    if (virtualNodes <= 0) {
      throw new IllegalArgumentException("virtualNodes must be positive");
    }
    this.virtualNodes = virtualNodes;
  }

  public ConsistentHashRing(List<NodeInfo> nodes) {
    this(DEFAULT_VIRTUAL_NODES);
    updateMembers(nodes);
  }

  static long hash(String s) {
    MessageDigest md = MD5.get();
    md.reset();
    byte[] digest = md.digest(s.getBytes(StandardCharsets.UTF_8));
    long h = 0;
    for (int i = 0; i < 8; i++) {
      h = (h << 8) | (digest[i] & 0xFF);
    }
    return h;
  }

  @Override
  public NodeInfo nodeForKey(String key) {
    TreeMap<Long, NodeInfo> ring = state.ring();
    if (ring.isEmpty()) {
      throw new IllegalStateException("No nodes in the ring");
    }
    Map.Entry<Long, NodeInfo> entry = ring.ceilingEntry(hash(key));
    if (entry == null) {
      entry = ring.firstEntry(); // wrap around
    }
    return entry.getValue();
  }

  @Override
  public void updateMembers(List<NodeInfo> nodes) {
    Set<String> seen = new HashSet<>();
    for (NodeInfo node : nodes) {
      if (!seen.add(node.id())) {
        throw new IllegalArgumentException("Duplicate node id: " + node.id());
      }
    }

    List<NodeInfo> sorted = new ArrayList<>(nodes);
    sorted.sort(Comparator.comparing(NodeInfo::id));

    TreeMap<Long, NodeInfo> next = new TreeMap<>();
    for (NodeInfo node : sorted) {
      for (int i = 0; i < virtualNodes; i++) {
        // putIfAbsent + sorted iteration = collisions always resolve
        // the same way regardless of the order nodes were passed in.
        next.putIfAbsent(hash(node.id() + "#" + i), node);
      }
    }
    state = new RingState(next, List.copyOf(sorted));
  }

  /** Current members, sorted by id. */
  public List<NodeInfo> members() {
    return state.members();
  }

  private record RingState(TreeMap<Long, NodeInfo> ring, List<NodeInfo> members) {}
}
