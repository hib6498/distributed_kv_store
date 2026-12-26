package com.distkv.persistence;

import com.distkv.common.Op;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

public interface PersistenceLog {

  /**
   * Writes an operation to the operating system. The record survives a crash of this process but is
   * not necessarily on disk: callers must not ack a client write until the future from {@link
   * #commit} for the returned sequence number has completed.
   *
   * @return the sequence number assigned to this record
   */
  long append(Op op);

  /**
   * @return a future that completes once the record at {@code seq} may be acknowledged under the
   *     log's flush policy, or fails if the log can no longer accept writes
   */
  CompletableFuture<Void> commit(long seq);

  /** Throws if an earlier write or flush failed, after which the log accepts nothing more. */
  void checkHealthy();

  /**
   * Replays every currently-valid record in the log, in order, passing each one's sequence number
   * and operation to the handler.
   */
  void replay(BiConsumer<Long, Op> handler);

  /**
   * Drops all records with seq <= watermarkSeq. Called after a snapshot has been durably written
   * covering everything up to that watermark.
   */
  void truncateUpTo(long watermarkSeq);

  /** Highest sequence number assigned so far (0 if the log is empty). */
  long currentSeq();

  /** Ensures the next assigned sequence number is greater than minSeq. */
  void ensureSeqAtLeast(long minSeq);

  void close();
}
