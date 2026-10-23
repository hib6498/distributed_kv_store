package com.distkv.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class NodeInfoTest {

  @Test
  void parsesIdHostPort() {
    NodeInfo n = NodeInfo.parse("n1=localhost:9001");
    assertEquals("n1", n.id());
    assertEquals("localhost", n.host());
    assertEquals(9001, n.port());
  }

  @Test
  void idDefaultsToHostColonPort() {
    NodeInfo n = NodeInfo.parse("10.0.0.5:7000");
    assertEquals("10.0.0.5:7000", n.id());
  }

  @Test
  void trimsWhitespace() {
    assertEquals("n1", NodeInfo.parse("  n1=localhost:9001  ").id());
  }

  @Test
  void rejectsMalformedInput() {
    assertThrows(IllegalArgumentException.class, () -> NodeInfo.parse("localhost"));
    assertThrows(IllegalArgumentException.class, () -> NodeInfo.parse("localhost:"));
    assertThrows(IllegalArgumentException.class, () -> NodeInfo.parse(":9001"));
    assertThrows(IllegalArgumentException.class, () -> NodeInfo.parse("n1=localhost:notaport"));
  }

  @Test
  void rejectsBadPortAndBlankId() {
    assertThrows(IllegalArgumentException.class, () -> new NodeInfo("n1", "localhost", 70000));
    assertThrows(IllegalArgumentException.class, () -> new NodeInfo(" ", "localhost", 9001));
  }
}
