package com.distkv.network;

import static org.junit.jupiter.api.Assertions.*;

import com.distkv.core.InMemoryKeyValueStore;
import com.distkv.core.KeyValueStore;
import com.distkv.persistence.FileAofLog;
import com.distkv.persistence.PersistentKeyValueStore;
import com.distkv.persistence.SnapshotStore;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KvServerIntegrationTest {

  private KvServer server;
  private PersistentKeyValueStore pstore;
  private KvClient client;

  @BeforeEach
  void setUp(@TempDir Path tmp) throws Exception {
    KeyValueStore store = new InMemoryKeyValueStore();
    FileAofLog aof = new FileAofLog(tmp.resolve("aof.log"));
    SnapshotStore snapshots = new SnapshotStore(tmp.resolve("snapshot.dat"));
    pstore = new PersistentKeyValueStore(store, aof, snapshots);

    server = new KvServer(pstore, 0); // ephemeral port
    server.start();

    client = new KvClient("127.0.0.1", server.port());
  }

  @AfterEach
  void tearDown() {
    client.close();
    server.stop();
    pstore.shutdown();
  }

  @Test
  void setThenGetRoundTrips() throws Exception {
    Response setResp =
        client.send(new Command.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));
    assertInstanceOf(Response.Ok.class, setResp);

    Response getResp = client.send(new Command.Get("k1"));
    assertInstanceOf(Response.Value.class, getResp);
    assertEquals("v1", new String(((Response.Value) getResp).data(), StandardCharsets.UTF_8));
  }

  @Test
  void getMissingKeyReturnsNotFound() throws Exception {
    assertInstanceOf(Response.NotFound.class, client.send(new Command.Get("nope")));
  }

  @Test
  void delReturnsWhetherKeyExisted() throws Exception {
    client.send(new Command.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));

    assertEquals(new Response.Bool(true), client.send(new Command.Del("k1")));
    assertEquals(new Response.Bool(false), client.send(new Command.Del("k1")));
  }

  @Test
  void expireAndTtlRoundTrip() throws Exception {
    client.send(new Command.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null));

    assertEquals(new Response.Bool(true), client.send(new Command.Expire("k1", 10_000L)));

    Response ttlResp = client.send(new Command.Ttl("k1"));
    assertInstanceOf(Response.TtlValue.class, ttlResp);
    long remaining = ((Response.TtlValue) ttlResp).remainingMs();
    assertTrue(remaining > 0 && remaining <= 10_000L);
  }

  @Test
  void ttlOnMissingKeyReturnsNotFound() throws Exception {
    assertInstanceOf(Response.NotFound.class, client.send(new Command.Ttl("nope")));
  }

  @Test
  void largeValueRoundTrips() throws Exception {
    // The protocol is length-prefixed rather than delimiter-based
    // specifically so values can contain arbitrary bytes — confirm a
    // reasonably large payload survives intact.
    byte[] bigValue = new byte[100_000];
    Arrays.fill(bigValue, (byte) 'x');
    client.send(new Command.Set("big", bigValue, null));
    Response resp = client.send(new Command.Get("big"));
    assertArrayEquals(bigValue, ((Response.Value) resp).data());
  }

  @Test
  void multipleSequentialCommandsOnOneConnectionAllGetCorrectResponses() throws Exception {
    // Guards against any response getting matched to the wrong request
    // on a single connection now, before Phase 4 adds multiple connections.
    client.send(new Command.Set("a", "1".getBytes(StandardCharsets.UTF_8), null));
    client.send(new Command.Set("b", "2".getBytes(StandardCharsets.UTF_8), null));
    client.send(new Command.Set("c", "3".getBytes(StandardCharsets.UTF_8), null));

    assertEquals(
        "1",
        new String(
            ((Response.Value) client.send(new Command.Get("a"))).data(), StandardCharsets.UTF_8));
    assertEquals(
        "2",
        new String(
            ((Response.Value) client.send(new Command.Get("b"))).data(), StandardCharsets.UTF_8));
    assertEquals(
        "3",
        new String(
            ((Response.Value) client.send(new Command.Get("c"))).data(), StandardCharsets.UTF_8));
  }
}
