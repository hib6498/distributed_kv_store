package com.distkv.common.metrics;

/** A timed step of request handling, declared in the order a write passes through them. */
public enum Stage {
  DESERIALIZE("deserialize"),
  HANDLER_QUEUE("handler queue"),
  LOCK_WAIT("lock wait"),
  ENCODE("record encode"),
  FILE_WRITE("file write"),
  COMMIT_WAIT("commit wait"),
  MEMORY_UPDATE("memory update"),
  REPLY_WAIT("reply order wait"),
  SERIALIZE("serialize"),
  SOCKET_WRITE("socket write"),
  SERVER_TOTAL("server total"),
  SNAPSHOT("snapshot"),
  FSYNC("fsync"),
  BATCH_SIZE("records per fsync", false);

  private final String label;

  private final boolean timed;

  Stage(String label) {
    this(label, true);
  }

  Stage(String label, boolean timed) {
    this.label = label;
    this.timed = timed;
  }

  /** False for stages that record a count, not a duration. */
  public boolean timed() {
    return timed;
  }

  public String label() {
    return label;
  }
}
