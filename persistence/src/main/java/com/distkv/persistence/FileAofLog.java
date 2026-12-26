package com.distkv.persistence;

import com.distkv.common.Op;
import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * File-backed append-only log.
 *
 * <p>Three crash scenarios this class specifically handles:
 *
 * <p>1. Crash mid-append (torn write): on every startup, {@link #repairAndInit} scans the file and
 * physically truncates it at the first invalid record, so a half-written record never sits in the
 * middle of the file confusing later appends or replays.
 *
 * <p>2. Crash mid-truncateUpTo (mid-snapshot-compaction): the compacted file is built at a temp
 * path and atomically renamed over the real AOF only after it's fully written and fsynced. If we
 * crash before the rename, the original (uncompacted) AOF is untouched and still fully valid — we
 * just haven't saved the disk space yet.
 *
 * <p>3. Crash after append() returns (i.e. after fsync): by definition already durable — this is
 * the case the fsync-before-return contract exists for.
 */
public class FileAofLog implements PersistenceLog {

  private final Path path;
  private final AtomicLong seqCounter = new AtomicLong(0);
  private final Object lock = new Object();
  private final Metrics metrics;
  private RandomAccessFile raf;

  public FileAofLog(Path path) throws IOException {
    this(path, Metrics.disabled());
  }

  public FileAofLog(Path path, Metrics metrics) throws IOException {
    this.metrics = metrics;
    this.path = path;
    if (!Files.exists(path)) {
      Files.createFile(path);
    }
    repairAndInit();
    this.raf = new RandomAccessFile(path.toFile(), "rw");
    this.raf.seek(this.raf.length());
  }

  private void repairAndInit() throws IOException {
    long maxSeq = 0;
    long goodLength;
    try (RandomAccessFile in = new RandomAccessFile(path.toFile(), "r")) {
      long lastGoodEnd = 0;
      while (true) {
        var recordOpt = AofRecordCodec.readFrame(in);
        if (recordOpt.isEmpty()) {
          break;
        }
        maxSeq = Math.max(maxSeq, recordOpt.get().seq());
        lastGoodEnd = in.getFilePointer();
      }
      goodLength = lastGoodEnd;
    }
    seqCounter.set(maxSeq);
    try (RandomAccessFile truncator = new RandomAccessFile(path.toFile(), "rw")) {
      if (truncator.length() != goodLength) {
        truncator.setLength(goodLength); // drops any torn/corrupt trailing bytes
      }
    }
  }

  @Override
  public long append(Op op) {
    synchronized (lock) {
      try {
        long seq = seqCounter.incrementAndGet();
        long start = metrics.now();
        byte[] frame = AofRecordCodec.encodeFrame(seq, op);
        long encoded = metrics.now();
        metrics.recordBetween(Stage.ENCODE, start, encoded);
        raf.write(frame);
        long written = metrics.now();
        metrics.recordBetween(Stage.FILE_WRITE, encoded, written);
        raf.getFD().sync(); // durability boundary — must happen before this returns
        metrics.record(Stage.COMMIT_WAIT, written);
        return seq;
      } catch (IOException e) {
        throw new UncheckedIOException(e);// durability boundary — must happen before this returns
      }
    }
  }

  @Override
  public void replay(BiConsumer<Long, Op> handler) {
    synchronized (lock) {
      try (RandomAccessFile in = new RandomAccessFile(path.toFile(), "r")) {
        while (true) {
          var recordOpt = AofRecordCodec.readFrame(in);
          if (recordOpt.isEmpty()) {
            break;
          }
          handler.accept(recordOpt.get().seq(), recordOpt.get().op());
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public void truncateUpTo(long watermarkSeq) {
    synchronized (lock) {
      try {
        List<AofRecordCodec.DecodedRecord> keep = new ArrayList<>();
        try (RandomAccessFile in = new RandomAccessFile(path.toFile(), "r")) {
          while (true) {
            var recordOpt = AofRecordCodec.readFrame(in);
            if (recordOpt.isEmpty()) {
              break;
            }
            if (recordOpt.get().seq() > watermarkSeq) {
              keep.add(recordOpt.get());
            }
          }
        }

        Path tmp = path.resolveSibling(path.getFileName().toString() + ".compact.tmp");
        try (RandomAccessFile out = new RandomAccessFile(tmp.toFile(), "rw")) {
          out.setLength(0);
          for (var record : keep) {
            out.write(AofRecordCodec.encodeFrame(record.seq(), record.op()));
          }
          out.getFD().sync();
        }

        raf.close();
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        raf = new RandomAccessFile(path.toFile(), "rw");
        raf.seek(raf.length());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public long currentSeq() {
    return seqCounter.get();
  }

  @Override
  public void close() {
    synchronized (lock) {
      try {
        raf.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public void ensureSeqAtLeast(long minSeq) {
    seqCounter.accumulateAndGet(minSeq, Math::max);
  }
}
