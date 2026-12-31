import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import http from "node:http";
import tls from "node:tls";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { BSON, Binary, Double, Int32, Long, Timestamp } from "bson";

const require = createRequire(import.meta.url);
const pkgRoot = path.resolve(path.dirname(new URL(import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, "$1")), "..");

const sdkLoader = require("../node-red/lib/sdk-loader.js");
const {
  MAX_SAFE_BIGINT,
  MIN_SAFE_BIGINT,
  normalizeOutput,
  sanitizeOutboundForHttp,
} = require("../node-red/lib/serialize.js");
const registerConfig = require("../node-red/lunadb-config.js");
const registerOperation = require("../node-red/lunadb-operation.js");
const registerWatch = require("../node-red/lunadb-watch.js");

function generateSelfSignedCert() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lunadb-nr-test-"));
  const keyPath = path.join(dir, "server.key");
  const certPath = path.join(dir, "server.crt");
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-nodes",
      "-keyout",
      keyPath,
      "-out",
      certPath,
      "-days",
      "1",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1",
    ],
    { stdio: "pipe" },
  );
  return {
    dir,
    key: fs.readFileSync(keyPath),
    cert: fs.readFileSync(certPath),
    certPem: fs.readFileSync(certPath, "utf8"),
    cleanup() {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

function encodeResp(status, message, data = Buffer.alloc(0)) {
  const msgBuf = Buffer.from(message, "utf8");
  const dataBuf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const out = Buffer.allocUnsafe(1 + 4 + msgBuf.length + 4 + dataBuf.length);
  let off = 0;
  out.writeUInt8(status, off++);
  out.writeUInt32LE(msgBuf.length, off);
  off += 4;
  msgBuf.copy(out, off);
  off += msgBuf.length;
  out.writeUInt32LE(dataBuf.length, off);
  off += 4;
  dataBuf.copy(out, off);
  return out;
}

function encodeWatchSubFrame(kind, payload = Buffer.alloc(0)) {
  const out = Buffer.allocUnsafe(5 + payload.length);
  out.writeUInt8(kind, 0);
  out.writeUInt32LE(payload.length, 1);
  if (payload.length > 0) payload.copy(out, 5);
  return out;
}

class SocketReader {
  constructor(socket) {
    this.socket = socket;
    this.buf = Buffer.alloc(0);
    this.waiters = [];
    this.ended = false;
    socket.on("data", (chunk) => {
      this.buf = Buffer.concat([this.buf, chunk]);
      this.flush();
    });
    const finish = () => {
      this.ended = true;
      this.flush();
    };
    socket.on("end", finish);
    socket.on("close", finish);
    socket.on("error", finish);
  }
  flush() {
    while (this.waiters.length > 0) {
      const w = this.waiters[0];
      if (this.buf.length >= w.n) {
        this.waiters.shift();
        const slice = this.buf.subarray(0, w.n);
        this.buf = this.buf.subarray(w.n);
        w.resolve(slice);
      } else if (this.ended) {
        this.waiters.shift();
        w.reject(new Error("EOF"));
      } else {
        break;
      }
    }
  }
  read(n) {
    if (this.buf.length >= n) {
      const slice = this.buf.subarray(0, n);
      this.buf = this.buf.subarray(n);
      return Promise.resolve(slice);
    }
    if (this.ended) return Promise.reject(new Error("EOF"));
    return new Promise((resolve, reject) => {
      this.waiters.push({ n, resolve, reject });
    });
  }
  async readU8() {
    return (await this.read(1))[0];
  }
  async readU32() {
    return (await this.read(4)).readUInt32LE(0);
  }
  async readStr() {
    const len = await this.readU32();
    if (len === 0) return "";
    return (await this.read(len)).toString("utf8");
  }
  async readBytes() {
    const len = await this.readU32();
    if (len === 0) return Buffer.alloc(0);
    return await this.read(len);
  }
}

async function startMockTLSServer(certs, handler) {
  const sockets = new Set();
  const server = tls.createServer({ key: certs.key, cert: certs.cert }, (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    const reader = new SocketReader(socket);
    (async () => {
      try {
        while (true) {
          const cmd = await reader.readU8();
          if (cmd === 28) {
            await reader.readBytes(); // hello payload
            socket.write(
              encodeResp(
                1,
                "OK",
                BSON.serialize({
                  protocol_version: 3,
                  server_version: "3.3.0",
                  role: "primary",
                  cluster_id: "cls-nr",
                  term: 1,
                  capabilities: ["mget", "rollups", "atomic_ops", "change_streams", "hybrid_search"],
                }),
              ),
            );
            continue;
          }
          if (cmd === 18) {
            await reader.readStr();
            await reader.readStr();
            socket.write(encodeResp(1, "OK"));
            continue;
          }
          if (cmd === 33) {
            await reader.readStr();
            socket.write(encodeResp(1, "OK"));
            continue;
          }
          const keepGoing = await handler(socket, reader, cmd);
          if (!keepGoing) break;
        }
      } catch {
        // socket closed
      }
    })();
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  return {
    host: "127.0.0.1",
    port: addr.port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

function createMockRED(sharedContext = new Map()) {
  const types = new Map();
  const typeOpts = new Map();
  const nodes = new Map();

  const RED = {
    nodes: {
      registerType(name, ctor, opts) {
        types.set(name, ctor);
        if (opts) typeOpts.set(name, opts);
      },
      getNode(id) {
        return nodes.get(id) || null;
      },
      createNode(self, config) {
        const listeners = new Map();
        self.id = config.id || `n_${Math.random().toString(36).slice(2, 9)}`;
        self.type = config.type;
        self.name = config.name || "";
        self.statuses = [];
        self.errors = [];
        self.warnings = [];
        self.sent = [];
        self.on = (ev, fn) => {
          if (!listeners.has(ev)) listeners.set(ev, []);
          listeners.get(ev).push(fn);
        };
        self.emitAsync = async (ev, ...args) => {
          const fns = listeners.get(ev) || [];
          for (const fn of fns) {
            if (ev === "close") {
              await new Promise((resolve) => {
                if (fn.length >= 2) {
                  fn(args[0], resolve);
                } else {
                  Promise.resolve(fn(args[0])).finally(resolve);
                }
              });
            } else {
              await fn(...args);
            }
          }
        };
        self.status = (s) => self.statuses.push(s);
        self.error = (err, msg) => self.errors.push({ err, msg });
        self.warn = (w) => self.warnings.push(w);
        self.send = (msg) => self.sent.push(msg);
        const nodeCtx = sharedContext.get(self.id) || new Map();
        sharedContext.set(self.id, nodeCtx);
        self._ctxStore = nodeCtx;
        self.context = () => ({
          get: (k) => nodeCtx.get(k),
          set: (k, v) => {
            if (v === undefined) nodeCtx.delete(k);
            else nodeCtx.set(k, v);
          },
        });
      },
    },
    _types: types,
    _typeOpts: typeOpts,
    _nodes: nodes,
    spawn(type, config, credentials, customContext) {
      const Ctor = types.get(type);
      assert.ok(Ctor, `Node type '${type}' not registered`);
      const inst = {};
      if (credentials) inst.credentials = credentials;
      if (customContext) {
        const origCreate = RED.nodes.createNode;
        RED.nodes.createNode = (self, cfg) => {
          origCreate(self, cfg);
          self.context = () => customContext;
        };
        try {
          Ctor.call(inst, { type, ...config });
        } finally {
          RED.nodes.createNode = origCreate;
        }
      } else {
        Ctor.call(inst, { type, ...config });
      }
      nodes.set(inst.id, inst);
      return inst;
    },
  };

  registerConfig(RED);
  registerOperation(RED);
  registerWatch(RED);
  return RED;
}

function invokeInput(node, msg) {
  return new Promise((resolve) => {
    const sent = [];
    let doneCalled = false;
    const send = (m) => sent.push(m);
    const done = (err) => {
      if (doneCalled) return;
      doneCalled = true;
      resolve({ sent, err, msg });
    };
    node.emitAsync("input", msg, send, done);
  });
}

test("CJS->ESM real module loading, HTML registerType pairs, Edge purity & package.json invariants", async () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(pkgRoot, "package.json"), "utf8"));
  assert.equal(pkg.version, "3.3.0");
  assert.equal(pkg.type, "module");
  assert.deepEqual(Object.keys(pkg.exports).sort(), [".", "./http"]);
  assert.deepEqual(pkg.dependencies, { bson: "^7.2.0" });
  assert.deepEqual(pkg.devDependencies, { "@types/node": "^24.12.0", typescript: "^5.9.3" });
  assert.equal(pkg["node-red"].version, ">=4.0.0");
  assert.deepEqual(pkg["node-red"].nodes, {
    "lunadb-config": "node-red/lunadb-config.js",
    "lunadb-operation": "node-red/lunadb-operation.js",
    "lunadb-watch": "node-red/lunadb-watch.js",
  });
  assert.ok(pkg.files.includes("node-red/**"));
  assert.ok(pkg.keywords.includes("node-red"));
  assert.equal(pkg.scripts["test:nodered"], "node --test ./test/node-red.test.js");
  assert.equal(pkg.scripts.prepublishOnly, "npm run build && npm run test:unit && npm run test:nodered");

  const nrPkg = JSON.parse(fs.readFileSync(path.join(pkgRoot, "node-red", "package.json"), "utf8"));
  assert.equal(nrPkg.type, "commonjs");

  // Confirm zero node:* imports and zero node-red references in http-client.js
  const httpSrc = fs.readFileSync(path.join(pkgRoot, "http-client.js"), "utf8");
  assert.equal(/from\s+["']node:|require\(["']node:/.test(httpSrc), false);
  assert.equal(/node-red/.test(httpSrc), false);

  // Confirm HTML files exist and register matching node types
  for (const name of ["lunadb-config", "lunadb-operation", "lunadb-watch"]) {
    const htmlPath = path.join(pkgRoot, "node-red", `${name}.html`);
    assert.ok(fs.existsSync(htmlPath), `Missing ${name}.html`);
    const html = fs.readFileSync(htmlPath, "utf8");
    assert.ok(html.includes(`registerType("${name}"`), `Missing registerType in ${name}.html`);
    assert.ok(html.includes(`data-template-name="${name}"`), `Missing template in ${name}.html`);
    assert.ok(html.includes(`data-help-name="${name}"`), `Missing help in ${name}.html`);
  }

  // Real dynamic import through CommonJS bridge
  sdkLoader._resetLoaderOverride();
  const l4Mod = await sdkLoader.loadL4Sdk();
  const httpMod = await sdkLoader.loadHttpSdk();
  assert.equal(typeof l4Mod.LunaDBClient, "function");
  assert.equal(typeof httpMod.LunaDBHttpClient, "function");
});

test("serialize.js handles BigInt, BSON wrappers, cycles, shared refs, JSON.stringify & HTTP outbound sanitization", () => {
  const shared = { nested: 42n };
  const sample = {
    small: 42n,
    maxSafe: MAX_SAFE_BIGINT,
    minSafe: MIN_SAFE_BIGINT,
    bigPos: 9007199254740993n,
    bigNeg: -9007199254740993n,
    bsonLongSmall: Long.fromString("123"),
    bsonLongBig: Long.fromString("9007199254740995"),
    bsonInt32: new Int32(7),
    bsonDouble: new Double(3.5),
    bsonTsSmall: new Timestamp({ t: 100, i: 2 }),
    bsonTsBig: new Timestamp({ t: 1798566022, i: 2 }),
    bsonBin: new Binary(Buffer.from("luna")),
    date: new Date("2026-12-29T00:00:00.000Z"),
    a: shared,
    b: shared,
  };
  sample.self = sample;

  // safe mode (default)
  const safe = normalizeOutput(sample, "safe");
  assert.equal(safe.small, 42);
  assert.equal(safe.maxSafe, Number.MAX_SAFE_INTEGER);
  assert.equal(safe.minSafe, Number.MIN_SAFE_INTEGER);
  assert.equal(safe.bigPos, "9007199254740993");
  assert.equal(safe.bigNeg, "-9007199254740993");
  assert.equal(safe.bsonLongSmall, 123);
  assert.equal(safe.bsonLongBig, "9007199254740995");
  assert.equal(safe.bsonInt32, 7);
  assert.equal(safe.bsonDouble, 3.5);
  assert.equal(safe.bsonTsSmall, 429496729602);
  assert.equal(typeof safe.bsonTsBig, "string");
  assert.equal(safe.bsonTsBig, ((1798566022n << 32n) | 2n).toString());
  assert.ok(Buffer.isBuffer(safe.bsonBin));
  assert.equal(safe.bsonBin.toString("utf8"), "luna");
  assert.deepEqual(safe.a, { nested: 42 });
  assert.deepEqual(safe.b, { nested: 42 }); // shared non-circular ref NOT flagged circular
  assert.equal(safe.self, "[Circular]");
  assert.doesNotThrow(() => JSON.stringify(safe));

  // string mode
  const strOut = normalizeOutput(
    { small: 42n, bsonLongSmall: Long.fromString("123"), bigPos: 9007199254740993n },
    "string",
  );
  assert.deepEqual(strOut, {
    small: "42",
    bsonLongSmall: "123",
    bigPos: "9007199254740993",
  });
  assert.doesNotThrow(() => JSON.stringify(strOut));

  // bigint mode
  const biOut = normalizeOutput(
    { small: 42n, bsonLongBig: Long.fromString("9007199254740995") },
    "bigint",
  );
  assert.equal(typeof biOut.small, "bigint");
  assert.equal(biOut.small, 42n);
  assert.equal(typeof biOut.bsonLongBig, "bigint");
  assert.equal(biOut.bsonLongBig, 9007199254740995n);

  // outbound HTTP sanitization removes undefined & preserves bigint for lossless JSON integer serialization
  const outHttp = sanitizeOutboundForHttp({
    id: "x",
    small: 10n,
    big: 9007199254740999n,
    undef: undefined,
    bin: Buffer.from("hi"),
  });
  assert.deepEqual(outHttp, { id: "x", small: 10n, big: 9007199254740999n, bin: "aGk=" });
  assert.equal("undef" in outHttp, false);
});

test("lunadb-config isolates credentials, reuses shared pool, and handles rapid close during in-flight connect()", async () => {
  const RED = createMockRED();
  const credDef = RED._typeOpts.get("lunadb-config").credentials;
  assert.ok(credDef.uri && credDef.username && credDef.password && credDef.token && credDef.ca);

  let connectCalls = 0;
  let closeCalls = 0;
  let resolveConnect;
  sdkLoader._setLoaderOverride({
    loadL4Sdk: async () => ({
      LunaDBClient: class MockClient {
        constructor(opts) {
          assert.equal(opts.bsonDeserializeOptions.useBigInt64, true);
        }
        connect() {
          connectCalls += 1;
          return new Promise((res) => {
            resolveConnect = res;
          });
        }
        close() {
          closeCalls += 1;
        }
      },
    }),
  });

  try {
    const cfg = RED.spawn(
      "lunadb-config",
      { id: "cfg_1", transport: "l4", host: "127.0.0.1", port: 5876 },
      { username: "app", password: "secret" },
    );

    // Concurrent acquireClient() shares one connect() promise
    const p1 = cfg.acquireClient();
    const p2 = cfg.acquireClient();
    await new Promise((r) => setImmediate(r));
    assert.equal(connectCalls, 1);

    // Rapid close while connect() is still in flight
    let closed1 = false;
    const c1 = cfg.emitAsync("close", false).then(() => {
      closed1 = true;
    });
    const c2 = cfg.emitAsync("close", false);

    // Resolve the late connect(); config MUST close the late client immediately and reject callers
    resolveConnect();
    await Promise.all([c1, c2]);
    assert.equal(closed1, true);
    await assert.rejects(p1, /closing/i);
    await assert.rejects(p2, /closing/i);
    assert.ok(closeCalls >= 1);
  } finally {
    sdkLoader._resetLoaderOverride();
  }
});

test("lunadb-operation executes full matrix on L4 TLS mock, handles BigInt, Catch errors & close abort", async () => {
  const certs = generateSelfSignedCert();
  const seen = [];
  let holdQuery = false;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    seen.push(cmd);
    if (cmd === 9) {
      // GET
      await reader.readStr();
      const key = await reader.readStr();
      socket.write(encodeResp(1, "OK", BSON.serialize({ _id: key, big: 9007199254740993n, small: 7n })));
    } else if (cmd === 40) {
      // MGET
      await reader.readStr();
      const count = await reader.readU32();
      const keys = [];
      for (let i = 0; i < count; i++) keys.push(await reader.readStr());
      socket.write(
        encodeResp(
          1,
          "OK",
          BSON.serialize({
            results: [{ _id: keys[0], doc: { _id: keys[0], ok: true } }],
            missing: keys.slice(1),
          }),
        ),
      );
    } else if (cmd === 7) {
      // SET
      await reader.readStr();
      await reader.readStr();
      const docBytes = await reader.readBytes();
      const doc = BSON.deserialize(docBytes);
      socket.write(encodeResp(1, "OK", BSON.serialize({ document: doc, commit_lsn: 12 })));
    } else if (cmd === 38) {
      // MUTATE (used by both update and mutate)
      await reader.readStr();
      const key = await reader.readStr();
      await reader.readBytes();
      socket.write(
        encodeResp(
          1,
          "OK",
          BSON.serialize({
            matched: true,
            modified: true,
            upserted: false,
            exists: true,
            key,
            commit_lsn: 15,
            document: { _id: key, count: 10 },
          }),
        ),
      );
    } else if (cmd === 10) {
      // DELETE
      await reader.readStr();
      await reader.readStr();
      socket.write(encodeResp(1, "OK", BSON.serialize({ commit_lsn: 16 })));
    } else if (cmd === 8) {
      // SET_MANY
      await reader.readStr();
      await reader.readBytes();
      socket.write(encodeResp(1, "Inserted 2", BSON.serialize({ commit_lsn: 17 })));
    } else if (cmd === 15) {
      // UPDATE_MANY
      await reader.readStr();
      await reader.readBytes();
      socket.write(encodeResp(1, "Updated", BSON.serialize({ failed_keys: ["miss"], commit_lsn: 18 })));
    } else if (cmd === 13) {
      // DELETE_MANY
      await reader.readStr();
      const n = await reader.readU32();
      for (let i = 0; i < n; i++) await reader.readStr();
      socket.write(encodeResp(1, "Deleted", BSON.serialize({ commit_lsn: 19 })));
    } else if (cmd === 12) {
      // QUERY
      await reader.readStr();
      const qb = await reader.readBytes();
      const q = BSON.deserialize(qb);
      if (holdQuery) {
        await new Promise((r) => setTimeout(r, 3000));
        return false;
      }
      if (q.filter && q.filter.fail) {
        socket.write(
          encodeResp(3, "Boom", BSON.serialize({ code: "ERR_RATE_LIMITED", retryable: true })),
        );
        return true;
      }
      socket.write(
        encodeResp(
          1,
          "OK",
          BSON.serialize({
            results: [{ _id: "q1", pref: q.read_preference || "primary", big: 9007199254740993n }],
          }),
        ),
      );
    } else if (cmd === 44) {
      // ROLLUP_QUERY
      await reader.readStr();
      await reader.readStr();
      await reader.readBytes();
      socket.write(encodeResp(1, "OK", BSON.serialize({ results: [{ region: "us", total: 55n }] })));
    } else if (cmd === 6) {
      // INDEX_LIST
      await reader.readStr();
      socket.write(encodeResp(1, "OK", BSON.serialize({ list: ["idx_a"], specs: [{ name: "idx_a" }] })));
    }
    return true;
  });

  const RED = createMockRED();
  const cfg = RED.spawn(
    "lunadb-config",
    { id: "cfg_l4", transport: "l4", host: srv.host, port: srv.port, bigIntMode: "safe" },
    { username: "app", password: "secret", ca: certs.certPem },
  );
  const opNode = RED.spawn("lunadb-operation", {
    id: "op_l4",
    server: cfg.id,
    operation: "get",
    collection: "items",
  });

  try {
    // get with BigInt > 2^53 normalized safely
    let r = await invokeInput(opNode, { key: "k1" });
    assert.equal(r.err, undefined);
    assert.deepEqual(r.sent[0].payload, { _id: "k1", big: "9007199254740993", small: 7 });
    assert.equal(r.sent[0].lunadb.found, true);

    // mget
    r = await invokeInput(opNode, { operation: "mget", keys: ["a", "b"] });
    assert.deepEqual(r.sent[0].payload, { a: { _id: "a", ok: true } });
    assert.deepEqual(r.sent[0].lunadb.missing, ["b"]);

    // set
    r = await invokeInput(opNode, { operation: "set", key: "s1", payload: { _id: "s1", v: 1 } });
    assert.equal(r.sent[0].payload._id, "s1");

    // update normalized to document T + commitLsn in meta
    r = await invokeInput(opNode, { operation: "update", key: "k1", payload: { count: 10 } });
    assert.deepEqual(r.sent[0].payload, { _id: "k1", count: 10 });
    assert.equal(r.sent[0].lunadb.commitLsn, 15);

    // mutate with condition
    r = await invokeInput(opNode, {
      operation: "mutate",
      key: "k1",
      payload: { $inc: { count: 1 } },
      mutateOptions: { condition: { count: { $lt: 20 } }, returnDocument: "after" },
    });
    assert.deepEqual(r.sent[0].payload, { _id: "k1", count: 10 });
    assert.equal(r.sent[0].lunadb.matched, true);

    // delete returns normalized ack
    r = await invokeInput(opNode, { operation: "delete", key: "k1" });
    assert.equal(r.sent[0].payload.ok, true);
    assert.equal(r.sent[0].payload.commitLsn, 16);

    // setMany / updateMany / deleteMany
    r = await invokeInput(opNode, { operation: "setMany", payload: [{ _id: "1" }, { _id: "2" }] });
    assert.equal(r.sent[0].payload.ok, true);
    r = await invokeInput(opNode, { operation: "updateMany", payload: [{ _id: "1", patch: { x: 1 } }] });
    assert.deepEqual(r.sent[0].lunadb.failedKeys, ["miss"]);
    r = await invokeInput(opNode, { operation: "deleteMany", payload: ["1", "2"] });
    assert.equal(r.sent[0].payload.ok, true);

    // query with readPreference override
    r = await invokeInput(opNode, {
      operation: "query",
      readPreference: "secondaryPreferred",
      payload: { limit: 5 },
    });
    assert.equal(r.sent[0].payload[0].pref, "secondaryPreferred");
    assert.equal(r.sent[0].payload[0].big, "9007199254740993");

    // rollupQuery
    r = await invokeInput(opNode, { operation: "rollupQuery", rollupName: "sales", payload: {} });
    assert.deepEqual(r.sent[0].payload, [{ region: "us", total: 55 }]);

    // indexList normalized shape
    r = await invokeInput(opNode, { operation: "indexList" });
    assert.deepEqual(r.sent[0].payload, { indexes: ["idx_a"], indexSpecs: [{ name: "idx_a" }] });

    // health rejected on L4
    r = await invokeInput(opNode, { operation: "health" });
    assert.ok(r.err);
    assert.equal(r.err.code, "ERR_TRANSPORT_UNSUPPORTED");

    // disallowed root admin command rejected
    r = await invokeInput(opNode, { operation: "backup" });
    assert.ok(r.err);
    assert.equal(r.err.code, "ERR_UNSUPPORTED_OPERATION");

    // server logical error propagates to done(err) + msg.lunadbError for Catch
    r = await invokeInput(opNode, { operation: "query", payload: { filter: { fail: true } } });
    assert.ok(r.err);
    assert.equal(r.msg.lunadbError.code, "ERR_RATE_LIMITED");
    assert.equal(r.msg.lunadbError.retryable, true);
    assert.equal(opNode.statuses[opNode.statuses.length - 1].fill, "red");

    // close aborts in-flight query cleanly
    holdQuery = true;
    const inflightPromise = invokeInput(opNode, { operation: "query", payload: {} });
    await new Promise((res) => setTimeout(res, 50));
    await opNode.emitAsync("close", false);
    const aborted = await inflightPromise;
    assert.ok(aborted.err);
  } finally {
    await cfg.emitAsync("close", false);
    await srv.close();
    certs.cleanup();
  }
});

test("lunadb-operation works over Edge HTTPS mock with outbound BigInt sanitization & return normalization", async () => {
  const seen = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => {
      body += c;
    });
    req.on("end", () => {
      const parsed = body ? JSON.parse(body) : {};
      seen.push({ url: req.url, method: req.method, body: parsed, headers: req.headers });
      res.setHeader("Content-Type", "application/json");
      if (req.url === "/v1/health") {
        res.end(JSON.stringify({ status: "ok", version: "3.3.0", role: "primary" }));
      } else if (req.url === "/v1/query") {
        res.end(JSON.stringify({ results: [{ _id: "h1", ok: true }] }));
      } else if (req.url.endsWith("/mget")) {
        res.end(JSON.stringify({ documents: { a: { _id: "a" } }, results: [{ _id: "a", doc: { _id: "a" } }], missing: ["b"] }));
      } else if (req.method === "PATCH") {
        res.end(JSON.stringify({ matched: true, modified: true, upserted: false, exists: true, key: "k1", commit_lsn: 9, value: { _id: "k1", big: "9007199254740993" } }));
      } else if (parsed.op === "delete") {
        res.end(JSON.stringify({ ok: true }));
      } else if (parsed.op === "set_many") {
        res.end(JSON.stringify({ ok: true, message: "ok", commit_lsn: 10 }));
      } else if (parsed.op === "index_list") {
        res.end(JSON.stringify({ indexes: ["idx_h"], index_specs: [{ name: "idx_h" }] }));
      } else {
        res.end(JSON.stringify({ ok: true, value: parsed.doc || null }));
      }
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  const RED = createMockRED();
  const cfg = RED.spawn(
    "lunadb-config",
    { id: "cfg_http", transport: "http", baseUrl, endpoint: "ep-test.local" },
    { token: "tok_test" },
  );
  const opNode = RED.spawn("lunadb-operation", {
    id: "op_http",
    server: cfg.id,
    operation: "health",
    collection: "events",
  });

  try {
    let r = await invokeInput(opNode, {});
    assert.equal(r.err, undefined);
    assert.equal(r.sent[0].payload.status, "ok");

    // BigInt in outbound payload is emitted as exact unquoted JSON integer tokens (no BSON String corruption)
    r = await invokeInput(opNode, { operation: "setMany", payload: [{ _id: "e1", big: 9007199254740993n, small: 5n }] });
    assert.equal(r.err, undefined);
    assert.equal(r.sent[0].payload.ok, true);
    const setManyCall = seen.find((s) => s.body.op === "set_many");
    assert.equal(typeof setManyCall.body.docs[0].big, "number");
    assert.equal(setManyCall.body.docs[0].small, 5);
    assert.equal(setManyCall.headers["x-lunadb-endpoint"], "ep-test.local");

    // update returns document directly (normalized same as L4)
    r = await invokeInput(opNode, { operation: "update", key: "k1", payload: { n: 2 } });
    assert.deepEqual(r.sent[0].payload, { _id: "k1", big: "9007199254740993" });

    // delete returns { ok: true } (never undefined)
    r = await invokeInput(opNode, { operation: "delete", key: "k1" });
    assert.deepEqual(r.sent[0].payload, { ok: true });

    // query with readPreference header override
    r = await invokeInput(opNode, {
      operation: "query",
      readPreference: "secondaryPreferred",
      payload: { limit: 1 },
    });
    const qCall = seen.find((s) => s.url === "/v1/query");
    assert.equal(qCall.headers["x-lunadb-read-preference"], "secondaryPreferred");

    // indexList normalized shape matches L4
    r = await invokeInput(opNode, { operation: "indexList" });
    assert.deepEqual(r.sent[0].payload, { indexes: ["idx_h"], indexSpecs: [{ name: "idx_h" }] });
  } finally {
    await cfg.emitAsync("close", false);
    await new Promise((resolve) => server.close(resolve));
  }
});

test("lunadb-watch L4 persists resume_token across close(false), clears on close(true), reconnects & handles expired token", async () => {
  const certs = generateSelfSignedCert();
  const receivedOpts = [];
  let connectionNum = 0;
  let expireMode = false;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd !== 39) return false;
    connectionNum += 1;
    const rawOpts = await reader.readBytes();
    const opts = BSON.deserialize(rawOpts);
    receivedOpts.push(opts);

    if (expireMode && opts.resume_after === "tok-expired") {
      socket.write(encodeResp(1, "OK", BSON.serialize({ resume_token: "tok-expired" })));
      setImmediate(() => {
        socket.write(
          encodeWatchSubFrame(
            3,
            BSON.serialize({
              code: "ERR_RESUME_TOKEN_EXPIRED",
              message: "expired",
              retryable: false,
            }),
          ),
        );
      });
      return false;
    }

    socket.write(encodeResp(1, "OK", BSON.serialize({ resume_token: `tok-init-${connectionNum}` })));
    setImmediate(() => {
      if (connectionNum === 1) {
        socket.write(
          encodeWatchSubFrame(
            1,
            BSON.serialize({
              id: "tok-1",
              operation_type: "insert",
              cluster_id: "cls-nr",
              term: 1,
              lsn: 10,
              timestamp: "2026-12-29T00:00:00Z",
              collection: "orders",
              document_key: "o1",
              full_document: { _id: "o1", total: 9007199254740993n },
            }),
          ),
        );
        // Simulate abrupt drop to trigger reconnect
        setTimeout(() => socket.destroy(), 30);
      } else if (connectionNum === 2) {
        socket.write(
          encodeWatchSubFrame(
            1,
            BSON.serialize({
              id: "tok-2",
              operation_type: "update",
              cluster_id: "cls-nr",
              term: 1,
              lsn: 11,
              timestamp: "2026-12-29T00:00:01Z",
              collection: "orders",
              document_key: "o1",
              full_document: { _id: "o1", total: 42n },
            }),
          ),
        );
      }
    });
    return false;
  });

  const sharedCtx = new Map();
  const RED = createMockRED(sharedCtx);
  const cfg = RED.spawn(
    "lunadb-config",
    { id: "cfg_w", transport: "l4", host: srv.host, port: srv.port, bigIntMode: "safe" },
    { username: "app", password: "secret", ca: certs.certPem },
  );

  try {
    // 1. Async context store (simulating localfilesystem)
    const backing = new Map();
    const asyncCtx = {
      get: (k, cb) => setImmediate(() => cb(null, backing.get(k))),
      set: (k, v, cb) =>
        setImmediate(() => {
          if (v === undefined) backing.delete(k);
          else backing.set(k, v);
          cb(null);
        }),
    };
    const w1 = RED.spawn(
      "lunadb-watch",
      { id: "w_1", server: cfg.id, collections: "orders", _backoffBaseMs: 15 },
      undefined,
      asyncCtx,
    );

    await new Promise((res) => setTimeout(res, 250));
    assert.ok(w1.sent.length >= 2, `expected >=2 events across reconnect, got ${w1.sent.length}`);
    assert.equal(w1.sent[0].topic, "orders/insert");
    assert.equal(w1.sent[0].payload.full_document.total, "9007199254740993");
    assert.equal(w1.sent[1].topic, "orders/update");
    assert.equal(w1.sent[1].payload.full_document.total, 42);
    assert.equal(receivedOpts[1].resume_after, "tok-1");
    assert.ok(w1.statuses.some((s) => s.fill === "yellow"));
    assert.ok(w1.statuses.some((s) => s.fill === "green"));

    // Redeploy (removed = false) MUST preserve token
    await w1.emitAsync("close", false);
    assert.equal(backing.get("lunadb_resume_state").resumeToken, "tok-2");

    // Re-create node with same store -> resumes at tok-2, then remove (removed = true) MUST clear token
    const w2 = RED.spawn(
      "lunadb-watch",
      { id: "w_1", server: cfg.id, collections: "orders", _backoffBaseMs: 15 },
      undefined,
      asyncCtx,
    );
    await new Promise((res) => setTimeout(res, 100));
    assert.equal(receivedOpts[2].resume_after, "tok-2");
    await w2.emitAsync("close", true);
    assert.equal(backing.has("lunadb_resume_state"), false);

    // 2. ERR_RESUME_TOKEN_EXPIRED with resetOnExpiredToken = false -> fail-safe red status + error
    expireMode = true;
    const expMap1 = new Map([["lunadb_resume_state", { resumeToken: "tok-expired", term: 1, lsn: 1 }]]);
    const expCtx1 = {
      get: (k) => expMap1.get(k),
      set: (k, v) => (v === undefined ? expMap1.delete(k) : expMap1.set(k, v)),
    };
    const wFail = RED.spawn(
      "lunadb-watch",
      { id: "w_exp_fail", server: cfg.id, resetOnExpiredToken: false, _backoffBaseMs: 15 },
      undefined,
      expCtx1,
    );
    await new Promise((res) => setTimeout(res, 120));
    assert.ok(wFail.errors.some((e) => e.err && e.err.code === "ERR_RESUME_TOKEN_EXPIRED"));
    assert.equal(wFail.statuses[wFail.statuses.length - 1].fill, "red");
    assert.equal(expMap1.has("lunadb_resume_state"), true);
    await wFail.emitAsync("close", false);

    // 3. ERR_RESUME_TOKEN_EXPIRED with resetOnExpiredToken = true -> clears context & restarts
    const expMap2 = new Map([["lunadb_resume_state", { resumeToken: "tok-expired", term: 1, lsn: 1 }]]);
    const expCtx2 = {
      get: (k) => expMap2.get(k),
      set: (k, v) => (v === undefined ? expMap2.delete(k) : expMap2.set(k, v)),
    };
    const wReset = RED.spawn(
      "lunadb-watch",
      { id: "w_exp_reset", server: cfg.id, resetOnExpiredToken: true, _backoffBaseMs: 15 },
      undefined,
      expCtx2,
    );
    await new Promise((res) => setTimeout(res, 150));
    assert.ok(wReset.warnings.some((w) => /expired/i.test(w)));
    assert.equal(expMap2.has("lunadb_resume_state"), false);
    assert.equal(wReset.errors.length, 0);
    await wReset.emitAsync("close", false);
  } finally {
    await cfg.emitAsync("close", false);
    await srv.close();
    certs.cleanup();
  }
});

test("lunadb-watch HTTP SSE streams events, persists resume_token, and shuts down cleanly", async () => {
  const server = http.createServer((req, res) => {
    if (req.url && req.url.startsWith("/v1/watch")) {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
      });
      res.write('event: ready\ndata: {"resume_token":"http-tok-0"}\n\n');
      res.write(
        'id: http-tok-1\nevent: change\ndata: {"id":"http-tok-1","operation_type":"insert","cluster_id":"cls-h","term":1,"lsn":5,"timestamp":"2026-12-29T00:00:00Z","collection":"telemetry","document_key":"t1","full_document":{"temp":24}}\n\n',
      );
      req.on("close", () => res.end());
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${server.address().port}`;

  const RED = createMockRED();
  const cfg = RED.spawn(
    "lunadb-config",
    { id: "cfg_wh", transport: "http", baseUrl },
    { token: "tok_http" },
  );
  const w = RED.spawn("lunadb-watch", {
    id: "w_http",
    server: cfg.id,
    collections: ["telemetry"],
    httpFormat: "sse",
    _backoffBaseMs: 20,
  });

  try {
    await new Promise((res) => setTimeout(res, 150));
    assert.equal(w.sent.length, 1);
    assert.equal(w.sent[0].topic, "telemetry/insert");
    assert.equal(w.sent[0].payload.full_document.temp, 24);
    assert.equal(w._ctxStore.get("lunadb_resume_state").resumeToken, "http-tok-1");
    assert.ok(w.statuses.some((s) => s.fill === "green"));
  } finally {
    await w.emitAsync("close", false);
    await cfg.emitAsync("close", false);
    await new Promise((resolve) => server.close(resolve));
  }
});
