package com.distkv.client;

/** The server answered, but with an error or with a reply that makes no sense for the request. */
public class KvException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public KvException(String message) {
    super(message);
  }
}
