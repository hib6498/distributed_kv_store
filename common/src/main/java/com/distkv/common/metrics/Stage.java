package com.distkv.common.metrics;

/** A timed step of request handling, declared in the order a write passes through them. */
public enum Stage {
  DESERIALIZE("deserialize"),
  HANDLER_QUEUE("handler queue"),
  LOCK_WAIT("lock wait"),
  ENCODE("record encode"),
  FILE_WRITE("file write"),
  COMMIT_WAIT("commit wait (fsync)"),
  MEMORY_UPDATE("memory update"),
  SERIALIZE("serialize"),
  SOCKET_WRITE("socket write"),
  SERVER_TOTAL("server total"),
  SNAPSHOT("snapshot");

  private final String label;

  Stage(String label) {
    this.label = label;
  }

  public String label() {
    return label;
  }
}
