import assert from "node:assert/strict";
import test from "node:test";
import {
  RaepClient,
  RaepClientError,
  closeCookieSession,
  eventStream,
  resolveEndpoints,
} from "../src/index.ts";
import type { DomainAdapter, RaepConnection, ReceivedDelivery } from "../src/index.ts";

function fakeConnection(
  domain: { name: string; version: string },
  items: readonly string[],
): RaepConnection<string> & { closed: number; confirmed: string[] } {
  let index = 0;
  let nextExpected = 0;
  const confirmed: string[] = [];
  const conn = {
    domain,
    closed: 0,
    confirmed,
    async nextDelivery(): Promise<ReceivedDelivery<string> | null> {
      if (index >= items.length) {
        return null;
      }
      const next = items[index] ?? null;
      const ackToken = String(index + 1);
      index += 1;
      return next === null ? null : { event: next, ackToken };
    },
    async confirmProcessed(ackToken: string): Promise<void> {
      if (ackToken !== String(nextExpected + 1)) {
        throw new RaepClientError("protocol", "out-of-order confirmation");
      }
      nextExpected += 1;
      confirmed.push(ackToken);
    },
    async nextEvent(): Promise<string | null> {
      const delivery = await conn.nextDelivery();
      return delivery === null ? null : delivery.event;
    },
    events(): AsyncIterable<string> {
      return eventStream(() => conn.nextEvent());
    },
    async close(): Promise<void> {
      conn.closed += 1;
    },
    async [Symbol.asyncDispose](): Promise<void> {
      await conn.close();
    },
  };
  return conn;
}

test("resolveEndpoints rejects credentials, query strings, fragments, and bad schemes", () => {
  assert.deepEqual(resolveEndpoints("https://daemon.example/"), {
    httpBaseUrl: "https://daemon.example",
    wsUrl: "wss://daemon.example/raep/v3/ws",
  });
  assert.deepEqual(resolveEndpoints("ws://127.0.0.1:8080/raep/v3/ws"), {
    httpBaseUrl: "http://127.0.0.1:8080",
    wsUrl: "ws://127.0.0.1:8080/raep/v3/ws",
  });
  for (const bad of [
    "https://user:pass@daemon.example",
    "https://daemon.example?token=secret",
    "https://daemon.example#frag",
    "ftp://daemon.example",
    "not-a-url",
  ]) {
    assert.throws(
      () => resolveEndpoints(bad),
      (err: unknown) => err instanceof RaepClientError && err.kind === "configuration",
    );
  }
});

test("RaepClient.connect mints cookie session, validates domain, and iterates events", async () => {
  const seen: Array<{ url: string; method: string; auth: string | null; credentials: string | undefined }> = [];
  const fetchImpl: typeof globalThis.fetch = async (input, init) => {
    const headers = new Headers(init?.headers);
    seen.push({
      url: String(input),
      method: init?.method ?? "GET",
      auth: headers.get("authorization"),
      credentials: init?.credentials,
    });
    if (init?.method === "POST") {
      return new Response(JSON.stringify({ expires_at_millis: 123456 }), {
        status: 201,
        headers: {
          "set-cookie": "raep_session=tok123; HttpOnly; SameSite=Strict; Path=/raep/v3",
        },
      });
    }
    return new Response(null, { status: 204 });
  };

  const identity = { name: "example.domain", version: "1" };
  let seenWsHeaders: Readonly<Record<string, string>> | undefined;
  const adapter: DomainAdapter<RaepConnection<string> & { closed: number }> = {
    identity,
    async connect(opts) {
      assert.equal(opts.httpBaseUrl, "https://daemon.example");
      assert.equal(opts.wsUrl, "wss://daemon.example/raep/v3/ws");
      seenWsHeaders = opts.wsHeaders;
      return fakeConnection(identity, ["e1", "e2"]);
    },
  };

  const client = await RaepClient.connect({
    endpoint: "https://daemon.example",
    token: "short-lived",
    origin: "https://app.example",
    domain: adapter,
    fetchImpl,
  });
  assert.deepEqual(seenWsHeaders, {
    cookie: "raep_session=tok123",
    origin: "https://app.example",
  });
  assert.deepEqual(seen, [
    {
      url: "https://daemon.example/raep/v3/session",
      method: "POST",
      auth: "Bearer short-lived",
      credentials: "include",
    },
  ]);

  const received: string[] = [];
  for await (const evt of client.events()) {
    received.push(evt);
  }
  assert.deepEqual(received, ["e1", "e2"]);
  await client[Symbol.asyncDispose]();
  assert.equal(client.closed, 1);

  await closeCookieSession("https://daemon.example", {
    fetchImpl,
    cookiePair: "raep_session=tok123",
    origin: "https://app.example",
  });
  assert.equal(seen[1]?.method, "DELETE");
});

test("bearer mode forwards Authorization header in Node and rejects browser runtimes", async () => {
  const identity = { name: "example.domain", version: "1" };
  let capturedHeaders: Readonly<Record<string, string>> | undefined;
  const adapter: DomainAdapter<RaepConnection<string>> = {
    identity,
    async connect(opts) {
      capturedHeaders = opts.wsHeaders;
      return fakeConnection(identity, []);
    },
  };
  const client = await RaepClient.connect({
    endpoint: "http://127.0.0.1:8080",
    token: "node-bearer-token-fixture",
    auth: "bearer",
    domain: adapter,
  });
  assert.deepEqual(capturedHeaders, { authorization: "Bearer node-bearer-token-fixture" });
  await client.close();

  const g = globalThis as { window?: unknown };
  const prev = g.window;
  g.window = {};
  try {
    await assert.rejects(
      () =>
        RaepClient.connect({
          endpoint: "https://daemon.example",
          token: "should-reject-in-browser",
          auth: "bearer",
          domain: adapter,
        }),
      (err: unknown) =>
        err instanceof RaepClientError &&
        err.kind === "configuration" &&
        !err.message.includes("should-reject-in-browser"),
    );
  } finally {
    if (prev === undefined) {
      delete g.window;
    } else {
      g.window = prev;
    }
  }
});

test("nextDelivery and confirmProcessed preserve explicit post-application FIFO order", async () => {
  const conn = fakeConnection({ name: "example.domain", version: "1" }, ["a", "b"]);
  const d1 = await conn.nextDelivery();
  const d2 = await conn.nextDelivery();
  assert.equal(d1?.event, "a");
  assert.equal(d2?.event, "b");
  assert.deepEqual(conn.confirmed, []);
  await assert.rejects(
    () => conn.confirmProcessed(d2!.ackToken!),
    (err: unknown) => err instanceof RaepClientError && err.kind === "protocol",
  );
  await conn.confirmProcessed(d1!.ackToken!);
  await conn.confirmProcessed(d2!.ackToken!);
  assert.deepEqual(conn.confirmed, ["1", "2"]);
  assert.equal(await conn.nextDelivery(), null);
});

test("RaepClient.connect closes connection and throws domain_mismatch on identity mismatch", async () => {
  const conn = fakeConnection({ name: "other.domain", version: "1" }, []);
  const adapter: DomainAdapter<RaepConnection<string>> = {
    identity: { name: "expected.domain", version: "1" },
    async connect() {
      return conn;
    },
  };
  await assert.rejects(
    () => RaepClient.connect({ endpoint: "https://daemon.example", domain: adapter }),
    (err: unknown) => err instanceof RaepClientError && err.kind === "domain_mismatch",
  );
  assert.equal(conn.closed, 1);
});

test("session mint surfaces typed HTTP errors without leaking token", async () => {
  const fetchImpl: typeof globalThis.fetch = async () =>
    new Response("denied", { status: 403 });
  const adapter: DomainAdapter<RaepConnection<string>> = {
    identity: { name: "example.domain", version: "1" },
    async connect() {
      throw new Error("must not connect");
    },
  };
  await assert.rejects(
    () =>
      RaepClient.connect({
        endpoint: "https://daemon.example",
        token: "super-secret-token",
        domain: adapter,
        fetchImpl,
      }),
    (err: unknown) =>
      err instanceof RaepClientError &&
      err.kind === "forbidden" &&
      err.status === 403 &&
      !err.message.includes("super-secret-token"),
  );
});
