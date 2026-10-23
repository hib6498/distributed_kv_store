package com.distkv.network;

public sealed interface Response
    permits Response.Value,
        Response.Bool,
        Response.TtlValue,
        Response.Ok,
        Response.NotFound,
        Response.Error {
  record Value(byte[] data) implements Response {} // GET hit

  record Bool(boolean value) implements Response {} // DEL / EXPIRE result

  record TtlValue(long remainingMs) implements Response {} // TTL hit

  record Ok() implements Response {} // SET success

  record NotFound() implements Response {} // GET / TTL miss

  record Error(String message) implements Response {}
}
