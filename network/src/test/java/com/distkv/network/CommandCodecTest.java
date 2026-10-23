package com.distkv.network;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class CommandCodecTest {

  @Test
  void roundTripsGetCommand() throws IOException {
    Command cmd = new Command.Get("k1"); // no byte[] fields, record equals is safe here
    assertEquals(cmd, CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd)));
  }

  @Test
  void roundTripsSetCommandWithTtl() throws IOException {
    Command.Set cmd = new Command.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), 5000L);
    Command decoded = CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd));
    assertInstanceOf(Command.Set.class, decoded);
    Command.Set d = (Command.Set) decoded;
    assertEquals(cmd.key(), d.key());
    assertArrayEquals(cmd.value(), d.value()); // byte[] -> never use record equals directly
    assertEquals(cmd.ttlMs(), d.ttlMs());
  }

  @Test
  void roundTripsSetCommandWithNoTtl() throws IOException {
    Command.Set cmd = new Command.Set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
    Command decoded = CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd));
    assertNull(((Command.Set) decoded).ttlMs());
  }

  @Test
  void roundTripsDelCommand() throws IOException {
    Command cmd = new Command.Del("k1");
    assertEquals(cmd, CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd)));
  }

  @Test
  void roundTripsExpireCommand() throws IOException {
    Command cmd = new Command.Expire("k1", 9999L);
    assertEquals(cmd, CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd)));
  }

  @Test
  void roundTripsTtlCommand() throws IOException {
    Command cmd = new Command.Ttl("k1");
    assertEquals(cmd, CommandCodec.decodeCommand(CommandCodec.encodeCommand(cmd)));
  }

  @Test
  void roundTripsValueResponse() throws IOException {
    Response.Value resp = new Response.Value("hello".getBytes(StandardCharsets.UTF_8));
    Response decoded = CommandCodec.decodeResponse(CommandCodec.encodeResponse(resp));
    assertArrayEquals(resp.data(), ((Response.Value) decoded).data());
  }

  @Test
  void roundTripsBoolResponse() throws IOException {
    Response resp = new Response.Bool(true);
    assertEquals(resp, CommandCodec.decodeResponse(CommandCodec.encodeResponse(resp)));
  }

  @Test
  void roundTripsTtlResponse() throws IOException {
    Response resp = new Response.TtlValue(4321L);
    assertEquals(resp, CommandCodec.decodeResponse(CommandCodec.encodeResponse(resp)));
  }

  @Test
  void roundTripsOkNotFoundAndError() throws IOException {
    assertInstanceOf(
        Response.Ok.class,
        CommandCodec.decodeResponse(CommandCodec.encodeResponse(new Response.Ok())));
    assertInstanceOf(
        Response.NotFound.class,
        CommandCodec.decodeResponse(CommandCodec.encodeResponse(new Response.NotFound())));
    Response.Error err = new Response.Error("boom");
    assertEquals(err, CommandCodec.decodeResponse(CommandCodec.encodeResponse(err)));
  }
}
