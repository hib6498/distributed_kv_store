package com.distkv.common;

/**
 * A mutating operation against the key-value store.
 *
 * <p>This is the unit that gets appended to the AOF in Phase 2 and replayed on recovery, so keep it
 * a closed, serializable set of cases — don't add fields that aren't safe to replay idempotently.
 */
public sealed interface Op permits Op.Set, Op.Del, Op.Expire {

  record Set(String key, byte[] value, Long expiresAtEpochMs) implements Op {}

  record Del(String key) implements Op {}

  record Expire(String key, long expiresAtEpochMs) implements Op {}
}
