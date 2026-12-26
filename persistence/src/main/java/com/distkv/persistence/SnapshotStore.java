package com.distkv.persistence;

import com.distkv.common.Entry;
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;

/**
 * Writes/loads full state snapshots.
 *
 * <p>Crash safety comes from writing to a temp file first, fsyncing it, and only then atomically
 * renaming it over the real snapshot path. If we crash mid-write, the temp file is left orphaned
 * (cleaned up on next construction) and the previous snapshot — if any — is untouched. A reader
 * never sees a half-written snapshot file.
 */
public class SnapshotStore {

  private static final long NO_TTL_SENTINEL = Long.MIN_VALUE;
  private static final int WRITE_BUFFER_BYTES = 64 * 1024;

  private final Path snapshotPath;
  private final Path tmpPath;

  public SnapshotStore(Path snapshotPath) {
    this.snapshotPath = snapshotPath;
    this.tmpPath = snapshotPath.resolveSibling(snapshotPath.getFileName().toString() + ".tmp");
    try {
      Files.deleteIfExists(tmpPath); // orphaned from a crash between write and rename
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
    out.writeInt(b.length);
    out.write(b);
  }

  private static byte[] readBytes(RandomAccessFile in) throws IOException {
    int len = in.readInt();
    byte[] b = new byte[len];
    in.readFully(b);
    return b;
  }

  public void writeSnapshot(Map<String, Entry> state, long watermarkSeq) {
    // Buffered, since each field written straight to the file would cost its own system calls.
    try (FileOutputStream file = new FileOutputStream(tmpPath.toFile());
        DataOutputStream out =
            new DataOutputStream(new BufferedOutputStream(file, WRITE_BUFFER_BYTES))) {
      out.writeLong(watermarkSeq);
      out.writeInt(state.size());
      for (Map.Entry<String, Entry> e : state.entrySet()) {
        writeBytes(out, e.getKey().getBytes(StandardCharsets.UTF_8));
        writeBytes(out, e.getValue().value());
        Long expiresAt = e.getValue().expiresAtEpochMs();
        out.writeLong(expiresAt == null ? NO_TTL_SENTINEL : expiresAt);
      }
      out.flush();
      file.getFD().sync();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    try {
      Files.move(
          tmpPath,
          snapshotPath,
          StandardCopyOption.REPLACE_EXISTING,
          StandardCopyOption.ATOMIC_MOVE);
      // The log is truncated after this returns, so the rename must not be undone by a power cut.
      DirectorySync.syncParentOf(snapshotPath);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public SnapshotResult loadSnapshot() {
    if (!Files.exists(snapshotPath)) {
      return new SnapshotResult(0, Map.of());
    }
    try (RandomAccessFile in = new RandomAccessFile(snapshotPath.toFile(), "r")) {
      long watermarkSeq = in.readLong();
      int count = in.readInt();
      Map<String, Entry> entries = new HashMap<>(Math.max(16, count * 2));
      for (int i = 0; i < count; i++) {
        String key = new String(readBytes(in), StandardCharsets.UTF_8);
        byte[] value = readBytes(in);
        long expiresAt = in.readLong();
        entries.put(key, new Entry(value, expiresAt == NO_TTL_SENTINEL ? null : expiresAt));
      }
      return new SnapshotResult(watermarkSeq, entries);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public record SnapshotResult(long watermarkSeq, Map<String, Entry> entries) {}
}
