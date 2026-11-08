package com.distkv.persistence;

import com.distkv.common.Op;
import java.util.function.BiConsumer;

public interface PersistenceLog {

  /**
   * Appends and fsyncs an operation before returning. This call completing is the durability
   * boundary — callers must not ack a client write until after this returns.
   *
   * @return the sequence number assigned to this record
   */
  long append(Op op);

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
