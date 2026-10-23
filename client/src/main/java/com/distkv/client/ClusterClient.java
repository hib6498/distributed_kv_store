package com.distkv.client;

import com.distkv.common.NodeInfo;
import com.distkv.network.Command;
import com.distkv.network.KvClient;
import com.distkv.network.Response;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Talks to a whole cluster. For every operation it hashes the key on a {@link ConsistentHashRing},
 * picks the owning node, and sends the command straight to that node. There is no proxy: every
 * client does this itself, which is why all clients must be given the same node ids.
 *
 * <p>Connections are opened lazily (first use of a node) and cached. A cached connection that has
 * died, for example because the node was restarted, is replaced on the next call, so callers never
 * need to reconnect by hand.
 *
 * <p>Thread-safe. Calls to the same node are serialized by the underlying KvClient (one outstanding
 * request per connection); calls to different nodes run in parallel.
 *
 * <p>Failure behaviour: if the owning node is unreachable the call throws IOException. Other nodes
 * keep working, so the cluster degrades by shard instead of failing as a whole. (There is no
 * replica to fail over to yet.)
 */
public class ClusterClient implements AutoCloseable {

  private final ConsistentHashRing ring;
  private final long requestTimeoutMs;
  private final ConcurrentHashMap<NodeInfo, KvClient> connections = new ConcurrentHashMap<>();
  private volatile boolean closed;

  public ClusterClient(List<NodeInfo> nodes) {
    this(nodes, KvClient.DEFAULT_REQUEST_TIMEOUT_MS);
  }

  public ClusterClient(List<NodeInfo> nodes, long requestTimeoutMs) {
    if (nodes.isEmpty()) {
      throw new IllegalArgumentException("At least one node is required");
    }
    this.ring = new ConsistentHashRing(nodes);
    this.requestTimeoutMs = requestTimeoutMs;
  }

  // ------------------------------------------------------------ routing

  private static KvException unexpected(Response r) {
    if (r instanceof Response.Error(String message)) {
      return new KvException("Server error: " + message);
    }
    return new KvException("Unexpected reply from server: " + r.getClass().getSimpleName());
  }

  /** Which node owns this key. Pure computation, no network. */
  public NodeInfo owner(String key) {
    return ring.nodeForKey(key);
  }

  public List<NodeInfo> members() {
    return ring.members();
  }

  // ------------------------------------------------------------ commands

  /**
   * Replaces the member list (Phase 5: called with the Raft-agreed list). Connections to nodes that
   * are no longer members are closed. Keys already stored on the old owners are NOT moved: there is
   * no rebalancing yet.
   */
  public void updateMembers(List<NodeInfo> nodes) {
    if (nodes.isEmpty()) {
      throw new IllegalArgumentException("At least one node is required");
    }
    ring.updateMembers(nodes);
    Set<NodeInfo> current = Set.copyOf(nodes);
    for (NodeInfo node : List.copyOf(connections.keySet())) {
      if (!current.contains(node)) {
        KvClient old = connections.remove(node);
        if (old != null) {
          old.close();
        }
      }
    }
  }

  public void set(String key, byte[] value) throws IOException {
    set(key, value, null);
  }

  /**
   * @param ttlMs time to live in milliseconds, or null for no expiry
   */
  public void set(String key, byte[] value, Long ttlMs) throws IOException {
    if (ttlMs != null && ttlMs <= 0) {
      throw new IllegalArgumentException("ttlMs must be positive, or null for no expiry");
    }
    Response r = call(key, new Command.Set(key, value, ttlMs));
    if (!(r instanceof Response.Ok)) {
      throw unexpected(r);
    }
  }

  public Optional<byte[]> get(String key) throws IOException {
    Response r = call(key, new Command.Get(key));
    if (r instanceof Response.Value(byte[] data)) {
      return Optional.of(data);
    }
    if (r instanceof Response.NotFound) {
      return Optional.empty();
    }
    throw unexpected(r);
  }

  /**
   * @return true if the key existed
   */
  public boolean del(String key) throws IOException {
    Response r = call(key, new Command.Del(key));
    if (r instanceof Response.Bool b) {
      return b.value();
    }
    throw unexpected(r);
  }

  /**
   * @return true if the key existed and its expiry was updated
   */
  public boolean expire(String key, long ttlMs) throws IOException {
    if (ttlMs <= 0) {
      throw new IllegalArgumentException("ttlMs must be positive");
    }
    Response r = call(key, new Command.Expire(key, ttlMs));
    if (r instanceof Response.Bool(boolean value)) {
      return value;
    }
    throw unexpected(r);
  }

  /**
   * @return milliseconds remaining, or empty if the key is missing or has no expiry
   */
  public Optional<Long> ttl(String key) throws IOException {
    Response r = call(key, new Command.Ttl(key));
    if (r instanceof Response.TtlValue(long remainingMs)) {
      return Optional.of(remainingMs);
    }
    if (r instanceof Response.NotFound) {
      return Optional.empty();
    }
    throw unexpected(r);
  }

  // ------------------------------------------------------------ internals

  @Override
  public void close() {
    closed = true;
    for (KvClient c : connections.values()) {
      c.close();
    }
    connections.clear();
  }

  private Response call(String key, Command cmd) throws IOException {
    if (closed) {
      throw new IOException("ClusterClient is closed");
    }
    NodeInfo node = ring.nodeForKey(key);
    KvClient conn = connection(node);
    try {
      return conn.send(cmd);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Interrupted while talking to " + node.id());
    } catch (IOException e) {
      throw new IOException(
          "Node " + node.id() + " (" + node.address() + ") failed: " + e.getMessage(), e);
    }
  }

  /** Cached live connection, or a fresh one if there is none or the old one died. */
  private KvClient connection(NodeInfo node) throws IOException {
    try {
      return connections.compute(
          node,
          (n, existing) -> {
            if (existing != null && existing.isActive()) {
              return existing;
            }
            if (existing != null) {
              existing.close();
            }
            try {
              return new KvClient(n.host(), n.port(), requestTimeoutMs);
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new UncheckedIOException(
                  new InterruptedIOException("Interrupted while connecting to " + n.id()));
            }
          });
    } catch (UncheckedIOException e) {
      throw new IOException(
          "Node "
              + node.id()
              + " ("
              + node.address()
              + ") unreachable: "
              + e.getCause().getMessage(),
          e.getCause());
    }
  }
}
