package com.distkv.persistence;

import com.distkv.common.Op;
import com.distkv.common.metrics.Metrics;
import com.distkv.common.metrics.Stage;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * File-backed append-only log with group commit: appends go straight to the operating system, and a
 * single flusher thread fsyncs them. Every commit that is waiting when a flush starts is satisfied
 * by that one flush, and writes arriving meanwhile form the next batch.
 *
 * <p>Crash scenarios handled:
 *
 * <p>1. Crash mid-append (torn write): on every startup, {@link #repairAndInit} scans the file and
 * physically truncates it at the first invalid record, so a half-written record never sits in the
 * middle of the file confusing later appends or replays.
 *
 * <p>2. Crash mid-truncateUpTo (mid-snapshot-compaction): the compacted file is built at a temp
 * path and atomically renamed over the real AOF only after it's fully written and fsynced. If we
 * crash before the rename, the original AOF is untouched and still fully valid.
 *
 * <p>3. Crash after a commit completes: the record is on disk.
 *
 * <p>A failed write or fsync is permanent for this instance. After a failed fsync the operating
 * system may have dropped the unwritten data, so retrying could report success for data that was
 * never stored; a restart re-reads what is really on disk.
 */
public class FileAofLog implements PersistenceLog {

  private static final int INITIAL_BUFFER_BYTES = 4 * 1024;
  // Larger frames get a one-off buffer, so a single big value does not pin that much memory.
  private static final int MAX_RETAINED_BUFFER_BYTES = 1024 * 1024;

  private final Path path;
  private final AtomicLong seqCounter = new AtomicLong(0);
  // Lock order: lock, then syncLock, then commitMonitor. The flusher never takes lock, so appends
  // continue while it is inside an fsync.
  private final Object lock = new Object();
  private final Object syncLock = new Object();
  private final Object commitMonitor = new Object();
  private final Syncer syncer;
  private final Thread flusher;
  private final NavigableMap<Long, CompletableFuture<Void>> pending = new TreeMap<>();
  private volatile long writtenSeq;
  private long durableSeq; // guarded by commitMonitor
  private volatile IOException failure;
  private boolean closed; // guarded by commitMonitor

  /** The fsync call, replaceable so that tests can delay it or make it fail. */
  interface Syncer {
    void force(FileChannel channel) throws IOException;
  }
  private final Metrics metrics;
  // Guarded by lock, as is the channel.
  private ByteBuffer buffer = ByteBuffer.allocateDirect(INITIAL_BUFFER_BYTES);
  private FileChannel channel;

  public FileAofLog(Path path) throws IOException {
    this(path, Metrics.disabled());
  }

  public FileAofLog(Path path, Metrics metrics) throws IOException {
    // Metadata such as the modification time is not needed to read the data back, so it is not
    // forced; the file length is.
    this(path, metrics, channel -> channel.force(false));
  }

  FileAofLog(Path path, Metrics metrics, Syncer syncer) throws IOException {
    this.syncer = syncer;
    this.metrics = metrics;
    this.path = path;
    if (!Files.exists(path)) {
      Files.createFile(path);
    }
    repairAndInit();
    this.channel = openForAppend();
    // Records recovered from a killed process may still be only in the OS cache.
    channel.force(false);
    DirectorySync.syncParentOf(path);
    this.writtenSeq = seqCounter.get();
    this.durableSeq = writtenSeq;
    this.flusher = new Thread(this::flushLoop, "aof-flusher");
    this.flusher.setDaemon(true);
    this.flusher.start();
  }

  /**
   * Note that a FileChannel closes itself if the thread using it is interrupted, so threads that
   * append must not be interrupted as a way of cancelling them.
   */
  private FileChannel openForAppend() throws IOException {
    return FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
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
      checkHealthy();
      try {
        long seq = seqCounter.incrementAndGet();
        long start = metrics.now();
        ByteBuffer frame = AofRecordCodec.encodeFrame(seq, op, buffer);
        if (frame.capacity() <= MAX_RETAINED_BUFFER_BYTES) {
          buffer = frame;
        }
        long encoded = metrics.now();
        metrics.recordBetween(Stage.ENCODE, start, encoded);
        while (frame.hasRemaining()) {
          channel.write(frame); // a single call may write only part of the frame
        }
        metrics.record(Stage.FILE_WRITE, encoded);
        writtenSeq = seq;
        return seq;
      } catch (IOException e) {
        // A partial frame may be in the file, and anything appended after it would be lost.
        fail(e);
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public CompletableFuture<Void> commit(long seq) {
    synchronized (commitMonitor) {
      if (seq <= durableSeq) {
        return CompletableFuture.completedFuture(null);
      }
      if (failure != null || closed) {
        return CompletableFuture.failedFuture(unavailable());
      }
      CompletableFuture<Void> future =
          pending.computeIfAbsent(seq, k -> new CompletableFuture<>());
      commitMonitor.notifyAll();
      return future;
    }
  }

  @Override
  public void checkHealthy() {
    if (failure != null) {
      throw unavailable();
    }
  }

  private UncheckedIOException unavailable() {
    IOException cause = failure != null ? failure : new IOException("log is closed");
    return new UncheckedIOException("Append-only log unavailable: " + cause.getMessage(), cause);
  }

  private void flushLoop() {
    while (true) {
      synchronized (commitMonitor) {
        while (pending.isEmpty() && !closed && failure == null) {
          try {
            commitMonitor.wait();
          } catch (InterruptedException e) {
            // Nothing interrupts this thread on purpose; shutdown goes through close().
          }
        }
        if (failure != null || (closed && pending.isEmpty())) {
          return;
        }
      }
      flush();
    }
  }

  private void flush() {
    synchronized (syncLock) {
      long target = writtenSeq;
      long start = metrics.now();
      try {
        syncer.force(channel);
      } catch (IOException e) {
        fail(e);
        return;
      }
      metrics.record(Stage.FSYNC, start);
      completeUpTo(target);
    }
  }

  private void completeUpTo(long seq) {
    List<CompletableFuture<Void>> done;
    synchronized (commitMonitor) {
      if (seq > durableSeq) {
        metrics.recordCount(Stage.BATCH_SIZE, seq - durableSeq);
        durableSeq = seq;
      }
      Map<Long, CompletableFuture<Void>> covered = pending.headMap(seq, true);
      done = new ArrayList<>(covered.values());
      covered.clear();
    }
    // Completed outside the monitor, since completion runs the callers' callbacks.
    done.forEach(f -> f.complete(null));
  }

  private void fail(IOException cause) {
    List<CompletableFuture<Void>> abandoned;
    synchronized (commitMonitor) {
      if (failure == null) {
        failure = cause;
      }
      abandoned = new ArrayList<>(pending.values());
      pending.clear();
      commitMonitor.notifyAll();
    }
    UncheckedIOException error = unavailable();
    abandoned.forEach(f -> f.completeExceptionally(error));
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
      checkHealthy();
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

        synchronized (syncLock) {
          channel.close();
          Files.move(
              tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
          DirectorySync.syncParentOf(path);
          channel = openForAppend();
          // Everything written is now durable, either in the snapshot or in the compacted file.
          completeUpTo(writtenSeq);
        }
      } catch (IOException e) {
        fail(e);
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public long currentSeq() {
    return seqCounter.get();
  }

  /** Flushes any commits still waiting, then closes the file. */
  @Override
  public void close() {
    synchronized (commitMonitor) {
      if (closed) {
        return;
      }
      closed = true;
      commitMonitor.notifyAll();
    }
    try {
      flusher.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    synchronized (lock) {
      synchronized (syncLock) {
        try {
          if (failure == null) {
            syncer.force(channel);
            completeUpTo(writtenSeq);
          }
          channel.close();
        } catch (IOException e) {
          fail(e);
          throw new UncheckedIOException(e);
        }
      }
    }
  }

  @Override
  public void ensureSeqAtLeast(long minSeq) {
    seqCounter.accumulateAndGet(minSeq, Math::max);
  }
}
