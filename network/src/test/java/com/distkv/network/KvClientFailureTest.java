package com.distkv.network;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests for the Phase 4 fixes to KvClient: no stale replies, fail fast, clear errors. */
class KvClientFailureTest {

  @Test
  void connectingToNothingIsAnIOException() throws Exception {
    int freePort;
    try (ServerSocket s = new ServerSocket(0)) {
      freePort = s.getLocalPort();
    }
    assertThrows(IOException.class, () -> new KvClient("127.0.0.1", freePort));
  }

  @Test
  void requestFailsFastWhenTheServerGoesAway(@TempDir Path tmp) throws Exception {
    PersistentKeyValueStore store =
        new PersistentKeyValueStore(
            new InMemoryKeyValueStore(),
            new FileAofLog(tmp.resolve("aof.log")),
            new SnapshotStore(tmp.resolve("snapshot.dat")));
    KvServer server = new KvServer(store, 0);
    server.start();
    // Default 5s timeout: if failure only happened via timeout, the time assertion below would
    // catch it.
    try (KvClient client = new KvClient("127.0.0.1", server.port())) {
      assertInstanceOf(Response.NotFound.class, client.send(new Command.Get("k")));

      server.stop();
      store.shutdown();

      long start = System.nanoTime();
      assertThrows(IOException.class, () -> client.send(new Command.Get("k")));
      long elapsedMs = (System.nanoTime() - start) / 1_000_000;
      assertTrue(
          elapsedMs < 2_000,
          "should fail immediately, not wait for the timeout (took " + elapsedMs + " ms)");
    }
  }

  @Test
  void aTimedOutRequestClosesTheConnectionSoNoStaleReplyCanBeMisread() throws Exception {
    // A "server" that accepts connections and never answers.
    try (ServerSocket silent = new ServerSocket(0)) {
      Thread acceptor =
          new Thread(
              () -> {
                // Held in a variable: an unreachable socket may be closed by garbage collection.
                try (var accepted = silent.accept()) {
                  Thread.sleep(10_000);
                } catch (Exception ignored) {
                  // test is over
                }
              });
      acceptor.setDaemon(true);
      acceptor.start();

      try (KvClient client = new KvClient("127.0.0.1", silent.getLocalPort(), 300)) {
        assertThrows(SocketTimeoutException.class, () -> client.send(new Command.Get("k")));

        // The close is asynchronous; give it a moment.
        long deadline = System.currentTimeMillis() + 2_000;
        while (client.isActive() && System.currentTimeMillis() < deadline) {
          Thread.sleep(10);
        }
        assertFalse(client.isActive(), "connection must be closed after a timeout");
        assertThrows(IOException.class, () -> client.send(new Command.Get("k")));
      }
    }
  }
}
