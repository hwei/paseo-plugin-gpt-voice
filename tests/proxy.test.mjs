import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import https from "node:https";
import WebSocket from "ws";
import "./ts-loader.mjs";
const { createDirectGptLiveTransport, sidebandProxyAgent } = await import("../server/gpt-live.ts");

const auth = { getCredentials: async () => ({ accountId: "synthetic", accessToken: "fixture" }) };
const openOptions = (signal = new AbortController().signal) => ({
  offerSdp: "v=0",
  instructions: "demo",
  initialItems: [],
  callbacks: {},
  signal,
});

const PROXY_ENV_KEYS = ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy"];

async function withCleanProxyEnv(run) {
  const saved = new Map(PROXY_ENV_KEYS.map((key) => [key, process.env[key]]));
  for (const key of PROXY_ENV_KEYS) delete process.env[key];
  try {
    await run();
  } finally {
    for (const key of PROXY_ENV_KEYS) {
      const value = saved.get(key);
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

async function startSilentProxy() {
  const sockets = new Set();
  const lines = [];
  const server = net.createServer((socket) => {
    sockets.add(socket);
    let buffer = "";
    let firstLineRecorded = false;
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    socket.on("data", (chunk) => {
      if (firstLineRecorded) return;
      buffer += chunk.toString();
      const newlineIndex = buffer.indexOf("\n");
      if (newlineIndex !== -1) {
        lines.push(buffer.slice(0, newlineIndex).replace(/\r$/, ""));
        firstLineRecorded = true;
      }
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: server.address().port,
    lines,
    liveSocketCount: () => [...sockets].filter((socket) => !socket.destroyed).length,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

class FakeWs {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSED = 3;
  readyState = FakeWs.CONNECTING;
  listeners = new Map();
  on(event, handler) {
    this.listeners.set(event, [...(this.listeners.get(event) ?? []), handler]);
    return this;
  }
  once(event, handler) {
    return this.on(event, handler);
  }
  off(event, handler) {
    this.listeners.set(
      event,
      (this.listeners.get(event) ?? []).filter((h) => h !== handler),
    );
    return this;
  }
  emit(event, ...args) {
    for (const handler of this.listeners.get(event) ?? []) handler(...args);
  }
  open() {
    this.readyState = FakeWs.OPEN;
    this.emit("open");
  }
  send(_data, cb) {
    if (cb) cb(null);
  }
  close() {
    this.readyState = FakeWs.CLOSED;
    this.emit("close");
  }
  terminate() {
    this.close();
  }
}

async function openWithFakeWs() {
  let seenOptions;
  const instances = [];
  class TrackingWs extends FakeWs {
    constructor(_url, options) {
      super();
      seenOptions = options;
      instances.push(this);
    }
  }
  const transport = createDirectGptLiveTransport(auth, {
    WebSocketImpl: TrackingWs,
    fetchImpl: async () =>
      new Response("v=0", { status: 201, headers: { location: "/v1/live/rtc_sample" } }),
  });
  const pending = transport.open(openOptions());
  while (instances.length === 0) await new Promise((resolve) => setImmediate(resolve));
  instances[0].open();
  const session = await pending;
  return { session, seenOptions };
}

test("sidebandProxyAgent only passes proxy settings and handles HTTP_PROXY and missing scheme", () => {
  assert.equal(sidebandProxyAgent({ UNRELATED_SECRET: "do-not-pass" }), undefined);

  const httpsAgent = sidebandProxyAgent({
    https_proxy: "http://lower-https:1",
    HTTPS_PROXY: "http://upper-https:2",
    http_proxy: "http://lower-http:3",
    HTTP_PROXY: "http://upper-http:4",
    no_proxy: "internal.invalid",
    NO_PROXY: "other.invalid",
    UNRELATED_SECRET: "do-not-pass",
  });
  assert.ok(httpsAgent instanceof https.Agent);
  assert.deepEqual(httpsAgent.options.proxyEnv, {
    HTTPS_PROXY: "http://lower-https:1",
    NO_PROXY: "internal.invalid",
  });
  httpsAgent.destroy();

  const httpFallbackAgent = sidebandProxyAgent({
    HTTP_PROXY: "127.0.0.1:7897",
    NO_PROXY: "example.com",
    UNRELATED_SECRET: "do-not-pass",
  });
  assert.ok(httpFallbackAgent instanceof https.Agent);
  assert.deepEqual(httpFallbackAgent.options.proxyEnv, {
    HTTPS_PROXY: "http://127.0.0.1:7897",
    NO_PROXY: "example.com",
  });
  httpFallbackAgent.destroy();
});

test("sideband WebSocket omits agent without proxy and passes filtered proxyEnv agent with proxy", async () => {
  await withCleanProxyEnv(async () => {
    const noProxyCall = await openWithFakeWs();
    try {
      assert.equal(noProxyCall.seenOptions.agent, undefined);
    } finally {
      noProxyCall.session.close();
    }

    process.env.HTTPS_PROXY = "http://127.0.0.1:7897";
    process.env.NO_PROXY = "example.com";
    const proxiedCall = await openWithFakeWs();
    try {
      assert.ok(proxiedCall.seenOptions.agent instanceof https.Agent);
      assert.notEqual(proxiedCall.seenOptions.agent.options.proxyEnv, process.env);
      assert.deepEqual(proxiedCall.seenOptions.agent.options.proxyEnv, {
        HTTPS_PROXY: "http://127.0.0.1:7897",
        NO_PROXY: "example.com",
      });
    } finally {
      proxiedCall.session.close();
      proxiedCall.seenOptions.agent.destroy();
    }
  });
});

test("sidebandProxyAgent honors HTTPS_PROXY, HTTP_PROXY, missing scheme, and NO_PROXY for CONNECT", async () => {
  const proxy = await startSilentProxy();
  try {
    // Use a reserved .invalid hostname for the NO_PROXY case so bypassing
    // the proxy fails DNS locally instead of reaching a real server.
    const bypassAgent = sidebandProxyAgent({
      HTTPS_PROXY: `http://127.0.0.1:${proxy.port}`,
      NO_PROXY: "unproxied.invalid",
    });
    try {
      const bypassSocket = new WebSocket("wss://unproxied.invalid/v1/live/test", {
        agent: bypassAgent,
        handshakeTimeout: 1000,
      });
      bypassSocket.on("error", () => {});
      await new Promise((resolve) => bypassSocket.once("close", resolve));
      assert.equal(proxy.lines.length, 0);
    } finally {
      bypassAgent.destroy();
    }

    for (const env of [
      { HTTPS_PROXY: `http://127.0.0.1:${proxy.port}`, NO_PROXY: "example.com" },
      { HTTP_PROXY: `http://127.0.0.1:${proxy.port}` },
      { HTTP_PROXY: `127.0.0.1:${proxy.port}` },
    ]) {
      const before = proxy.lines.length;
      const agent = sidebandProxyAgent(env);
      try {
        const socket = new WebSocket("wss://api.openai.com/v1/live/test", {
          agent,
          handshakeTimeout: 300,
        });
        socket.on("error", () => {});
        await new Promise((resolve) => socket.once("close", resolve));
        assert.equal(proxy.lines.length, before + 1);
        assert.match(proxy.lines[before], /^CONNECT api\.openai\.com:443 HTTP\/1\.1$/);
      } finally {
        agent.destroy();
      }
    }
  } finally {
    await proxy.close();
  }
});

test("sideband handshake times out against a silent proxy and closes the proxy socket", async () => {
  const proxy = await startSilentProxy();
  try {
    const agent = sidebandProxyAgent({ HTTPS_PROXY: `http://127.0.0.1:${proxy.port}` });
    const socket = new WebSocket("wss://api.openai.com/v1/live/test", {
      agent,
      handshakeTimeout: 300,
    });
    const error = await new Promise((resolve) => {
      socket.once("error", resolve);
      socket.once("close", () => resolve(null));
    });
    assert.match(String(error?.message), /timed out/i);
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(proxy.liveSocketCount(), 0);
    assert.equal(
      Object.values(agent.sockets)
        .flat()
        .filter((s) => !s.destroyed).length,
      0,
    );
    agent.destroy();
  } finally {
    await proxy.close();
  }
});
