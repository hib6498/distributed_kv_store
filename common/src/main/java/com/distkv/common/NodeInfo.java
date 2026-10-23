package com.distkv.common;

import java.util.Objects;

/**
 * Identity + address of one cluster node.
 *
 * <p>The {@code id} is what determines a node's positions on the consistent hash ring, NOT its
 * host/port. Every client and server in a cluster must agree on ids, or they'll compute different
 * key placements. (In Phase 5 the consensus layer becomes the single source of truth for this
 * list.)
 */
public record
NodeInfo(String id, String host, int port) {

  public NodeInfo {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(host, "host");
    if (id.isBlank()) {
      throw new IllegalArgumentException("Node id must not be blank");
    }
    if (port < 0 || port > 65535) {
      throw new IllegalArgumentException("Invalid port: " + port);
    }
  }

  /** Parses "host:port" (id defaults to "host:port") or "id=host:port". */
  public static NodeInfo parse(String spec) {
    String id = null;
    String addr = spec.trim();
    int eq = addr.indexOf('=');
    if (eq >= 0) {
      id = addr.substring(0, eq);
      addr = addr.substring(eq + 1);
    }
    int colon = addr.lastIndexOf(':');
    if (colon <= 0 || colon == addr.length() - 1) {
      throw new IllegalArgumentException("Expected [id=]host:port but got: " + spec);
    }
    String host = addr.substring(0, colon);
    int port = Integer.parseInt(addr.substring(colon + 1));
    return new NodeInfo(id == null ? host + ":" + port : id, host, port);
  }

  public String address() {
    return host + ":" + port;
  }
}
