package com.distkv.common;

/**
 * A stored value plus its optional absolute expiry time.
 *
 * @param value raw bytes stored for this key
 * @param expiresAtEpochMs absolute epoch-millis expiry time, or null if the key has no TTL
 */
public record Entry(byte[] value, Long expiresAtEpochMs) {

  public boolean isExpiredAt(long nowEpochMs) {
    return expiresAtEpochMs != null && expiresAtEpochMs <= nowEpochMs;
  }

  public boolean hasTtl() {
    return expiresAtEpochMs != null;
  }
}
