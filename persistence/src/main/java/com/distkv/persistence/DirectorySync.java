package com.distkv.persistence;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Makes file creations and renames durable by fsyncing the directory that holds them. */
final class DirectorySync {

  private static final boolean SUPPORTED =
      !System.getProperty("os.name").startsWith("Windows");

  private DirectorySync() {}

  static void syncParentOf(Path file) throws IOException {
    // Java cannot open a directory as a channel on Windows.
    if (!SUPPORTED) {
      return;
    }
    Path parent = file.toAbsolutePath().getParent();
    try (FileChannel directory = FileChannel.open(parent, StandardOpenOption.READ)) {
      directory.force(true);
    }
  }
}
