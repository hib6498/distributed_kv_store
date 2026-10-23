package com.distkv.network;

/**
 * A request sent by a client over the wire. Distinct from {@code com.distkv.common.Op} — Op is the
 * internal unit that gets persisted; Command is what arrives on the socket before it's translated
 * into store calls (a GET, for instance, is a Command but never becomes an Op, since reads aren't
 * logged).
 */
public sealed interface Command
    permits Command.Get, Command.Set, Command.Del, Command.Expire, Command.Ttl {
  record Get(String key) implements Command {}

  record Set(String key, byte[] value, Long ttlMs) implements Command {}

  record Del(String key) implements Command {}

  record Expire(String key, long ttlMs) implements Command {}

  record Ttl(String key) implements Command {}
}
