package com.distkv.persistence;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.Op;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileAofLogTest {

  @Test
  void appendAndReplayRoundTrip(@TempDir Path tmp) throws Exception {
    FileAofLog aof = new FileAofLog(tmp.resolve("aof.log"));
    try {
      aof.append(new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));
      aof.append(new Op.Set("k2", "v2".getBytes(StandardCharsets.UTF_8), 5000L));
      aof.append(new Op.Del("k1"));

      List<Op> replayed = new ArrayList<>();
      aof.replay((seq, op) -> replayed.add(op));

      assertEquals(3, replayed.size());
      assertInstanceOf(Op.Set.class, replayed.get(0));
      assertInstanceOf(Op.Del.class, replayed.get(2));
    } finally {
      aof.close();
    }
  }

  @Test
  void seqNumbersAreMonotonicAndPreservedAcrossReopen(@TempDir Path tmp) throws Exception {
    Path aofPath = tmp.resolve("aof.log");
    FileAofLog aof = new FileAofLog(aofPath);
    long seq1 = aof.append(new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));
    long seq2 = aof.append(new Op.Set("k2", "v2".getBytes(StandardCharsets.UTF_8), null));
    aof.close();

    assertTrue(seq2 > seq1);

    // Reopening must continue the sequence, not reset it — otherwise a
    // fresh sequence colliding with an old watermark would break
    // recovery filtering in PersistentKeyValueStore.
    FileAofLog reopened = new FileAofLog(aofPath);
    long seq3 = reopened.append(new Op.Set("k3", "v3".getBytes(StandardCharsets.UTF_8), null));
    assertTrue(seq3 > seq2);
    reopened.close();
  }

  @Test
  void truncateUpToDropsOldRecordsButKeepsNewer(@TempDir Path tmp) throws Exception {
    FileAofLog aof = new FileAofLog(tmp.resolve("aof.log"));
    aof.append(new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));
    long seq2 = aof.append(new Op.Set("k2", "v2".getBytes(StandardCharsets.UTF_8), null));
    long seq3 = aof.append(new Op.Set("k3", "v3".getBytes(StandardCharsets.UTF_8), null));

    aof.truncateUpTo(seq2);

    List<Long> remainingSeqs = new ArrayList<>();
    aof.replay((seq, op) -> remainingSeqs.add(seq));

    assertEquals(List.of(seq3), remainingSeqs);
    aof.close();
  }

  @Test
  void repairsCorruptTrailingRecordOnOpen(@TempDir Path tmp) throws Exception {
    Path aofPath = tmp.resolve("aof.log");
    FileAofLog aof = new FileAofLog(aofPath);
    aof.append(new Op.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));
    aof.close();

    long goodLength = Files.size(aofPath);

    // Simulate a crash mid-write: a length prefix claiming a big record
    // follows, but only a few bytes actually got written before the kill.
    try (RandomAccessFile raw = new RandomAccessFile(aofPath.toFile(), "rw")) {
      raw.seek(goodLength);
      raw.writeInt(500);
      raw.write(new byte[] {1, 2, 3});
    }
    assertTrue(Files.size(aofPath) > goodLength);

    FileAofLog reopened = new FileAofLog(aofPath);
    assertEquals(
        goodLength,
        Files.size(aofPath),
        "corrupt trailing bytes should be truncated away automatically on open");

    List<Op> replayed = new ArrayList<>();
    reopened.replay((seq, op) -> replayed.add(op));
    assertEquals(1, replayed.size(), "the one good record before the corruption should survive");
    reopened.close();
  }
}
