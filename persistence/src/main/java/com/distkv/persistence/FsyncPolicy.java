package com.distkv.persistence;

import java.util.Locale;

/** When the append-only log is forced to disk, relative to acknowledging a write. */
public enum FsyncPolicy {
  /** A write is acknowledged only after an fsync covers it. */
  ALWAYS,

  /**
   * A write is acknowledged once the operating system has it, and the log is fsynced once a second.
   * It survives a crash of this process; a power or OS failure can lose the latest writes.
   */
  EVERYSEC,

  /**
   * A write is acknowledged once the operating system has it, which also decides when it reaches the
   * disk. Appends are not fsynced while the server runs, so the amount a power or OS failure can
   * lose depends on the system's writeback settings.
   */
  NO;

  public static FsyncPolicy parse(String value) {
    for (FsyncPolicy policy : values()) {
      if (policy.toString().equals(value)) {
        return policy;
      }
    }
    throw new IllegalArgumentException("Unknown appendfsync value: " + value);
  }

  @Override
  public String toString() {
    return name().toLowerCase(Locale.ROOT);
  }
}
