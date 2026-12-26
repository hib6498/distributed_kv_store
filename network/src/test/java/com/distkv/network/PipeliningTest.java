package com.distkv.network;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.common.metrics.Metrics;
import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.FsyncPolicy;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PipeliningTest {

  @TempDir Path tmp;

  @Test
  void repliesArriveInRequestOrderWhenWritesAndReadsArePipelined() throws Exception {
    // Replies are queued under some policies and sent at once under others.
    for (FsyncPolicy policy : FsyncPolicy.values()) {
      pipeline(policy);
    }
  }

  private void pipeline(FsyncPolicy policy) throws Exception {
    PersistentKeyValueStore store =
        new PersistentKeyValueStore(
            new InMemoryKeyValueStore(),
            new FileAofLog(tmp.resolve(policy + ".log"), policy, Metrics.disabled()),
            new SnapshotStore(tmp.resolve(policy + ".dat")));
    KvServer server = new KvServer(store, 0);
    server.start();
    try (Socket socket = new Socket("localhost", server.port())) {
      socket.setSoTimeout(10_000);
      int rounds = 200;
      ByteArrayOutputStream requests = new ByteArrayOutputStream();
      DataOutputStream out = new DataOutputStream(requests);
      for (int i = 0; i < rounds; i++) {
        send(out, new Command.Set("k" + i, new byte[] {(byte) i}, null));
        send(out, new Command.Get("k" + i));
        send(out, new Command.Del("k" + i));
        send(out, new Command.Get("k" + i));
      }
      socket.getOutputStream().write(requests.toByteArray());

      DataInputStream in = new DataInputStream(socket.getInputStream());
      for (int i = 0; i < rounds; i++) {
        assertInstanceOf(Response.Ok.class, receive(in));
        Response.Value value = assertInstanceOf(Response.Value.class, receive(in));
        assertArrayEquals(new byte[] {(byte) i}, value.data());
        assertInstanceOf(Response.Bool.class, receive(in));
        assertInstanceOf(Response.NotFound.class, receive(in));
      }
    } finally {
      server.stop();
      store.shutdown();
    }
  }

  private static void send(DataOutputStream out, Command command) throws Exception {
    byte[] payload = CommandCodec.encodeCommand(command);
    out.writeInt(payload.length);
    out.write(payload);
  }

  private static Response receive(DataInputStream in) throws Exception {
    byte[] payload = new byte[in.readInt()];
    in.readFully(payload);
    return CommandCodec.decodeResponse(payload);
  }
}
