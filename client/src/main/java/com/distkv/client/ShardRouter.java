package com.distkv.client;

import com.distkv.common.NodeInfo;
import java.util.List;

public interface ShardRouter {

  /** The node that owns this key. Throws IllegalStateException if there are no members. */
  NodeInfo nodeForKey(String key);

  /** Replaces the full member list. In Phase 5 this is driven by committed consensus state. */
  void updateMembers(List<NodeInfo> nodes);
}
