package com.distkv.network;

/** A decoded command together with the timestamps needed to time the rest of its handling. */
record TimedCommand(Command command, long receivedNanos, long decodedNanos) {}
