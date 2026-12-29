import test from "node:test";
import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import net from "node:net";
import tls from "node:tls";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { BSON } from "bson";
import {
  LunaDBClient,
  LunaDBError,
  LunaDBConnectionError,
  LunaDBTimeoutError,
  LunaDBProtocolError,
  Long,
  STATUS_OK,
  STATUS_NOT_FOUND,
  STATUS_ERROR,
  STATUS_BAD_COMMAND,
  STATUS_UNAUTHORIZED,
  ERR_MVCC_CONFLICT,
  ERR_TIMEOUT,
  ERR_QUOTA_EXCEEDED,
  ERR_RATE_LIMITED,
  ERR_TENANT_SUSPENDED,
  ERR_ENDPOINT_WAKING,
  ERR_FENCED_PRIMARY,
  ERR_SYNC_QUORUM_UNAVAILABLE,
  ERR_BAD_COMMAND,
  ERR_NOT_FOUND,
  ERR_INVALID_UPDATE_OP,
  ERR_INVALID_UPDATE_PATH,
  ERR_TYPE_MISMATCH,
  ERR_NUMERIC_OVERFLOW,
  ERR_IMMUTABLE_FIELD,
  ERR_RESUME_TOKEN_EXPIRED,
  STATUS_BAD_REQUEST,
  DEFAULT_PORT,
  parseLunaDBURI,
  MAX_BYTES_LEN,
  MAX_DELETE_KEYS_COUNT,
} from "../lunadb-client.js";
import {
  LunaDBHttpClient,
  LunaDBHttpError,
  ERR_SYNC_QUORUM_UNAVAILABLE as HTTP_ERR_SYNC_QUORUM_UNAVAILABLE,
  ERR_BAD_COMMAND as HTTP_ERR_BAD_COMMAND,
  ERR_NOT_FOUND as HTTP_ERR_NOT_FOUND,
  ERR_KEY_EXISTS as HTTP_ERR_KEY_EXISTS,
  ERR_READ_ONLY_TX as HTTP_ERR_READ_ONLY_TX,
} from "../http-client.js";

function generateSelfSignedCert() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lunadb-node-test-"));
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
    keyPath,
    certPath,
    key: fs.readFileSync(keyPath),
    cert: fs.readFileSync(certPath),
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

/**
 * Simple framing reader helper for mock TLS server sockets.
 */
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
    socket.on("close", () => {
      this.ended = true;
      while (this.waiters.length > 0) {
        this.waiters.shift().reject(new Error("EOF"));
      }
    });
  }

  flush() {
    while (this.waiters.length > 0 && this.buf.length >= this.waiters[0].n) {
      const w = this.waiters.shift();
      const out = this.buf.subarray(0, w.n);
      this.buf = this.buf.subarray(w.n);
      w.resolve(out);
    }
  }

  readExact(n) {
    if (this.buf.length >= n) {
      const out = this.buf.subarray(0, n);
      this.buf = this.buf.subarray(n);
      return Promise.resolve(out);
    }
    if (this.ended) return Promise.reject(new Error("EOF"));
    return new Promise((resolve, reject) => {
      this.waiters.push({ n, resolve, reject });
    });
  }

  async readByte() {
    return (await this.readExact(1)).readUInt8(0);
  }

  async readString() {
    const len = (await this.readExact(4)).readUInt32LE(0);
    return (await this.readExact(len)).toString("utf8");
  }

  async readBytes() {
    const len = (await this.readExact(4)).readUInt32LE(0);
    return this.readExact(len);
  }
}

async function startMockTLSServer(certBundle, onCommand) {
  let connectionCount = 0;
  const activeSockets = new Set();

  const server = tls.createServer(
    { key: certBundle.key, cert: certBundle.cert, minVersion: "TLSv1.2" },
    (socket) => {
      connectionCount++;
      activeSockets.add(socket);
      socket.on("close", () => activeSockets.delete(socket));

      const reader = new SocketReader(socket);
      (async () => {
        try {
          while (!socket.destroyed) {
            const cmd = await reader.readByte();
            // Handle Protocol v2 CmdHello (28) cleanly unless the test explicitly overrides it.
            if (cmd === 28 && !onCommand._rawHello) {
              await reader.readBytes();
              socket.write(
                encodeResp(
                  STATUS_OK,
                  "OK: LunaDB v3.2.0 ready",
                  Buffer.from(
                    BSON.serialize({
                      protocol_version: 3,
                      server_version: "3.2.0",
                      role: "primary",
                      cluster_id: "mock-cluster",
                      term: 1,
                      capabilities: [
                        "structured_errors",
                        "index_v2",
                        "schema",
                        "tx_options",
                        "auth_token",
                        "cursor",
                        "quota_errors",
                        "timelines",
                      ],
                    }),
                  ),
                ),
              );
              continue;
            }
            const keepOpen = await onCommand(socket, reader, cmd);
            if (keepOpen === false) {
              socket.end();
              return;
            }
          }
        } catch {
          // client disconnected
        }
      })();
    },
  );

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();

  return {
    host: "127.0.0.1",
    port: address.port,
    get connectionCount() {
      return connectionCount;
    },
    async close() {
      for (const s of activeSockets) s.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

async function handleAuth(socket, reader, user = "admin", pass = "adminpass") {
  const u = await reader.readString();
  const p = await reader.readString();
  if (u === user && p === pass) {
    socket.write(encodeResp(STATUS_OK, `OK: Authenticated as '${u}'.`));
    return true;
  }
  socket.write(encodeResp(STATUS_UNAUTHORIZED, "Authentication failed."));
  return false;
}

const certs = generateSelfSignedCert();
test.after(() => certs.cleanup());

test("NODE-P0-01 & NODE-P0-04: Pool saturation wakes waiters on transport drop and keeps healthy socket on logical error", async () => {
  let listCalls = 0;
  let setCalls = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 7) {
      await reader.readString();
      await reader.readString();
      await reader.readBytes();
      setCalls++;
      if (setCalls === 1) {
        // Logical error: duplicate key -> socket MUST stay alive!
        socket.write(encodeResp(STATUS_ERROR, "ERROR: Key already exists"));
        return true;
      }
      // Second call: abrupt socket drop while waiter is queued!
      socket.destroy();
      return false;
    }
    if (cmd === 3) {
      listCalls++;
      const data = BSON.serialize({ list: ["orders"] });
      socket.write(encodeResp(STATUS_OK, "OK", data));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
    acquireTimeoutMs: 2000,
  });

  try {
    await client.connect();
    assert.equal(client.isAuthenticatedSession, true);
    assert.equal(client.authenticatedUser, "admin");
    assert.equal(srv.connectionCount, 1);

    // 1. Logical server error must throw LunaDBError and REUSE the same healthy TLS socket!
    await assert.rejects(
      () => client.collectionItemSet("orders", { a: 1 }, "dup"),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_ERROR,
    );
    const list1 = await client.collectionList();
    assert.deepEqual(list1, ["orders"]);
    assert.equal(
      srv.connectionCount,
      1,
      "Healthy TLS socket must not be destroyed on logical server error",
    );

    // 2. PoolSize=1 saturation: req1 drops socket while req2 is waiting -> req2 MUST wake up & heal!
    const p1 = client.collectionItemSet("orders", { a: 2 }, "drop");
    const p2 = client.collectionList();
    await assert.rejects(p1, (err) => err instanceof LunaDBConnectionError);
    const list2 = await p2;
    assert.deepEqual(list2, ["orders"]);
    assert.equal(listCalls, 2);
    assert.equal(srv.connectionCount, 2);
  } finally {
    client.close();
    await srv.close();
  }
});

test("NODE-P0-02 & NODE-P0-06: Tx keeps transaction open on logical error for explicit rollback, and cleans up on transport drop", async () => {
  let rollbacks = 0;
  let commits = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-node-1")));
      return true;
    }
    if (cmd === 9) {
      await reader.readString();
      const key = await reader.readString();
      if (key === "missing") {
        socket.write(encodeResp(STATUS_NOT_FOUND, "NOT FOUND"));
      } else {
        socket.write(
          encodeResp(STATUS_OK, "OK", BSON.serialize({ _id: key, ryw: true })),
        );
      }
      return true;
    }
    if (cmd === 38) {
      await reader.readString();
      await reader.readString();
      await reader.readBytes();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(BSON.serialize({ matched: false, modified: false, upserted: false, exists: false })),
        ),
      );
      return true;
    }
    if (cmd === 27) {
      rollbacks++;
      socket.write(encodeResp(STATUS_OK, "OK: rolled back"));
      return true;
    }
    if (cmd === 26) {
      commits++;
      if (commits === 1) {
        socket.destroy(); // drop mid-commit!
        return false;
      }
      socket.write(encodeResp(STATUS_OK, "OK: committed"));
      return true;
    }
    if (cmd === 3) {
      socket.write(encodeResp(STATUS_OK, "OK", BSON.serialize({ list: ["ok"] })));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
    acquireTimeoutMs: 2000,
  });

  try {
    await client.connect();

    // 1. Logical error inside Tx -> Tx stays open, rollback reaches server cleanly!
    const tx = await client.begin();
    assert.equal(tx.id, "tx-node-1");

    const missingGet = await tx.collectionItemGet("items", "missing");
    assert.equal(missingGet.found, false);

    const hitGet = await tx.collectionItemGet("items", "k1");
    assert.equal(hitGet.found, true);
    assert.equal(hitGet.value.ryw, true);

    await assert.rejects(
      () => tx.collectionItemUpdate("items", "missing", { a: 1 }),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_NOT_FOUND,
    );

    const rb = await tx.rollback();
    assert.equal(rb.message, "OK: rolled back");
    assert.equal(rollbacks, 1);

    // 2. Transport drop during commit -> releases slot cleanly and wakes waiter!
    const tx2 = await client.begin();
    const pendingList = client.collectionList();
    await assert.rejects(() => tx2.commit(), LunaDBConnectionError);
    const listAfterDrop = await pendingList;
    assert.deepEqual(listAfterDrop, ["ok"]);
  } finally {
    client.close();
    await srv.close();
  }
});

test("NODE-P0-03: STATUS_NOT_FOUND throws LunaDBError on mutations/queries without killing pooled sockets", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 2 || cmd === 6) {
      await reader.readString();
      socket.write(encodeResp(STATUS_NOT_FOUND, "NOT FOUND: collection"));
      return true;
    }
    if (cmd === 12) {
      await reader.readString();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_NOT_FOUND, "NOT FOUND: collection"));
      return true;
    }
    if (cmd === 38) {
      await reader.readString();
      await reader.readString();
      await reader.readBytes();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(BSON.serialize({ matched: false, modified: false, upserted: false, exists: false })),
        ),
      );
      return true;
    }
    if (cmd === 9) {
      await reader.readString();
      await reader.readString();
      socket.write(encodeResp(STATUS_NOT_FOUND, "NOT FOUND"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    await assert.rejects(
      () => client.collectionDelete("ghost"),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_NOT_FOUND,
    );
    await assert.rejects(
      () => client.collectionIndexList("ghost"),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_NOT_FOUND,
    );
    await assert.rejects(
      () => client.collectionQuery("ghost", {}),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_NOT_FOUND,
    );
    await assert.rejects(
      () => client.collectionItemUpdate("col", "ghost", { a: 1 }),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_NOT_FOUND,
    );

    // Only collectionItemGet allows NOT_FOUND -> { found: false }
    const res = await client.collectionItemGet("col", "ghost");
    assert.deepEqual(res, { found: false, message: "NOT FOUND", value: null });
    assert.equal(srv.connectionCount, 1, "Socket must stay healthy throughout");
  } finally {
    client.close();
    await srv.close();
  }
});

test("NODE-P1-01: Concurrent Promise.all on the same Tx executes strictly FIFO without crossing responses", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-fifo")));
      return true;
    }
    if (cmd === 7) {
      await reader.readString();
      const key = await reader.readString();
      await reader.readBytes();
      await new Promise((r) => setTimeout(r, 10));
      socket.write(
        encodeResp(STATUS_OK, `OK:${key}`, BSON.serialize({ _id: key })),
      );
      return true;
    }
    if (cmd === 26) {
      socket.write(encodeResp(STATUS_OK, "OK: committed"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const tx = await client.begin();
    const results = await Promise.all([
      tx.collectionItemSet("col", { i: 1 }, "k1"),
      tx.collectionItemSet("col", { i: 2 }, "k2"),
      tx.collectionItemSet("col", { i: 3 }, "k3"),
      tx.collectionItemSet("col", { i: 4 }, "k4"),
    ]);
    assert.deepEqual(
      results.map((r) => r.data._id),
      ["k1", "k2", "k3", "k4"],
    );
    await tx.commit();
  } finally {
    client.close();
    await srv.close();
  }
});

test("NODE-P1-02: Fragmented 1-byte TCP reads, anti-OOM bounds, and client-side frame limits", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 3) {
      // Send a valid response fragmented into 1-byte chunks!
      const frame = encodeResp(
        STATUS_OK,
        "OK: fragmented",
        BSON.serialize({ list: ["frag_a", "frag_b"] }),
      );
      for (let i = 0; i < frame.length; i++) {
        socket.write(frame.subarray(i, i + 1));
      }
      return true;
    }
    if (cmd === 23) {
      // Malicious oversized msgLen = 0xFFFFFFFF header -> client must abort immediately with LunaDBProtocolError
      const bad = Buffer.alloc(9);
      bad.writeUInt8(STATUS_OK, 0);
      bad.writeUInt32LE(0xffffffff, 1);
      bad.writeUInt32LE(0, 5);
      socket.write(bad);
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const list = await client.collectionList();
    assert.deepEqual(list, ["frag_a", "frag_b"]);

    // Anti-OOM rejection on malicious response header
    await assert.rejects(() => client.backup(), LunaDBProtocolError);

    // Client-side validation limits before touching wire (must reject Promise, never throw synchronously)
    const hugeKeys = new Array(MAX_DELETE_KEYS_COUNT + 1).fill("k");
    await assert.rejects(
      () => client.collectionItemDeleteMany("col", hugeKeys),
      LunaDBProtocolError,
    );
    await assert.rejects(
      () => client.userCreate("bob", "x".repeat(73), { orders: "read" }),
      LunaDBProtocolError,
    );
    assert.throws(
      () => new LunaDBClient({ host: "127.0.0.1", port: 5876, poolSize: 0 }),
      RangeError,
    );
  } finally {
    client.close();
    await srv.close();
  }
});

test("NODE-P1-04: BSON fidelity (int64 > 2^53 Long default vs BigInt opt-in, ignoreUndefined, null results -> [])", async () => {
  const bigVal = 9007199254740993n; // 2^53 + 1
  let receivedQueryDoc = null;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 12) {
      await reader.readString();
      const qBytes = await reader.readBytes();
      receivedQueryDoc = BSON.deserialize(qBytes);
      if (receivedQueryDoc.distinct === "empty") {
        socket.write(encodeResp(STATUS_OK, "OK", BSON.serialize({ results: null })));
      } else {
        socket.write(
          encodeResp(
            STATUS_OK,
            "OK",
            BSON.serialize({
              results: [{ _id: "1", small: 42n, big: bigVal }],
            }),
          ),
        );
      }
      return true;
    }
    return false;
  });

  const defaultClient = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  const bigIntClient = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
    bsonDeserializeOptions: { useBigInt64: true },
  });

  try {
    await defaultClient.connect();
    await bigIntClient.connect();

    // ignoreUndefined omits undefined keys from serialized Query
    const rowsDefault = await defaultClient.collectionQuery("orders", {
      filter: undefined,
      offset: undefined,
      explain: false,
    });
    assert.equal("filter" in receivedQueryDoc, false);
    assert.equal("offset" in receivedQueryDoc, false);
    assert.equal(rowsDefault[0].small, 42);
    assert.ok(rowsDefault[0].big instanceof Long);
    assert.equal(rowsDefault[0].big.toString(), "9007199254740993");

    // null results normalized to []
    const emptyDistinct = await defaultClient.collectionQuery("orders", {
      distinct: "empty",
    });
    assert.deepEqual(emptyDistinct, []);

    // Opt-in useBigInt64: true returns native bigint
    const rowsBigInt = await bigIntClient.collectionQuery("orders", {});
    assert.equal(typeof rowsBigInt[0].big, "bigint");
    assert.equal(rowsBigInt[0].big, bigVal);
  } finally {
    defaultClient.close();
    bigIntClient.close();
    await srv.close();
  }
});

test("NODE-P1-05 & NODE-P1-06 & Session Invalidation: Timeouts, AbortSignal, invalid CA, close under load, and all admin opcodes", async () => {
  const seenCmds = [];
  let listHit = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    seenCmds.push(cmd);
    if (cmd === 18) return handleAuth(socket, reader, "root", "rootpass");
    if (cmd === 3) {
      listHit++;
      if (listHit === 1) {
        socket.write(
          encodeResp(STATUS_UNAUTHORIZED, "UNAUTHORIZED: Session invalidated."),
        );
        return false; // server closes immediately
      }
      if (listHit === 2) {
        // Slow response to test AbortSignal / timeout
        await new Promise((r) => setTimeout(r, 400));
      }
      socket.write(encodeResp(STATUS_OK, "OK", BSON.serialize({ list: ["ok"] })));
      return true;
    }
    if (cmd === 11) {
      await reader.readString();
      socket.write(
        encodeResp(STATUS_OK, "OK", BSON.serialize({ results: [{ _id: "1" }] })),
      );
      return true;
    }
    if (cmd === 15) {
      await reader.readString();
      await reader.readBytes();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK: 1 updated. 1 failed.",
          BSON.serialize({ failed_keys: ["missing"] }),
        ),
      );
      return true;
    }
    if (cmd === 19 || cmd === 22 || cmd === 24) {
      await reader.readString();
      if (cmd === 19) await reader.readString();
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    if (cmd === 20 || cmd === 21) {
      await reader.readString();
      if (cmd === 20) await reader.readString();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    if (cmd === 23) {
      socket.write(encodeResp(STATUS_OK, "OK: Saved as 'bk.db'"));
      return true;
    }
    return false;
  });

  // Invalid PEM rejected fail-closed
  const badCaClient = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "root",
    password: "rootpass",
    ca: "NOT-A-PEM",
  });
  await assert.rejects(() => badCaClient.connect(), LunaDBConnectionError);

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "root",
    password: "rootpass",
    ca: certs.cert,
    poolSize: 2,
  });

  try {
    await client.connect();

    // 1. Session invalidation marks unauthenticated and discards dead socket
    await assert.rejects(
      () => client.collectionList(),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_UNAUTHORIZED,
    );
    assert.equal(client.isAuthenticatedSession, false);

    // 2. Timeout interrupts slow request cleanly
    await assert.rejects(
      () => client.collectionList({ timeoutMs: 50 }),
      LunaDBTimeoutError,
    );

    // 3. AbortSignal aborts cleanly before wire
    const ac = new AbortController();
    ac.abort(new Error("user cancelled"));
    await assert.rejects(
      () => client.collectionList({ signal: ac.signal }),
      (err) => err.message === "user cancelled",
    );

    // 4. All newly added commands + collectionItemUpdateMany with failedKeys
    const items = await client.collectionItemList("orders");
    assert.equal(items.length, 1);

    const updMany = await client.collectionItemUpdateMany("orders", [
      { _id: "1", patch: { a: 2 } },
      { _id: "missing", patch: { a: 2 } },
    ]);
    assert.deepEqual(updMany.failedKeys, ["missing"]);

    await client.userCreate("u1", "Pass123!", { orders: "read" });
    await client.userUpdate("u1", { orders: "write" });
    await client.changeUserPassword("u1", "Pass456!");
    await client.userDelete("u1");
    await client.backup();
    await client.restore("bk.db");

    for (const op of [11, 15, 19, 20, 21, 22, 23, 24]) {
      assert.ok(seenCmds.includes(op), `Expected opcode ${op} on wire`);
    }

    // 5. close() rejects future operations cleanly
    client.close();
    assert.equal(client.isAuthenticatedSession, false);
    await assert.rejects(() => client.collectionList(), LunaDBConnectionError);
  } finally {
    client.close();
    await srv.close();
  }
});

test("Regression: Queued AbortSignal listener in pumpNext() does not leak after normal response", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-sig")));
      return true;
    }
    if (cmd === 7) {
      await reader.readString();
      const key = await reader.readString();
      await reader.readBytes();
      await new Promise((r) => setTimeout(r, 15));
      socket.write(encodeResp(STATUS_OK, "OK", BSON.serialize({ _id: key })));
      return true;
    }
    if (cmd === 26) {
      socket.write(encodeResp(STATUS_OK, "OK: committed"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const ac = new AbortController();
    const tx = await client.begin({ signal: ac.signal });

    // k2 and k3 wait in sendQueue while k1 is active, then transition via pumpNext().
    const results = await Promise.all([
      tx.collectionItemSet("col", { n: 1 }, "k1", { signal: ac.signal }),
      tx.collectionItemSet("col", { n: 2 }, "k2", { signal: ac.signal }),
      tx.collectionItemSet("col", { n: 3 }, "k3", { signal: ac.signal }),
    ]);
    assert.deepEqual(
      results.map((r) => r.data._id),
      ["k1", "k2", "k3"],
    );

    await tx.commit({ signal: ac.signal });
    assert.equal(
      getEventListeners(ac.signal, "abort").length,
      0,
      "All abort listeners (active and queued) must be cleaned up after completion",
    );
  } finally {
    client.close();
    await srv.close();
  }
});

test("Regression: client.close(), opts.timeoutMs, and opts.signal immediately abort slow TLS handshake and AUTH", async () => {
  // 1. Raw TCP server that accepts sockets and stalls TLS handshake forever.
  const sockets = new Set();
  let tcpAcceptedResolve;
  const tcpAccepted = new Promise((r) => {
    tcpAcceptedResolve = r;
  });
  let peerClosedResolve;
  const peerClosed = new Promise((r) => {
    peerClosedResolve = r;
  });

  const tcpSrv = net.createServer((sock) => {
    sockets.add(sock);
    tcpAcceptedResolve();
    sock.on("close", () => {
      sockets.delete(sock);
      peerClosedResolve();
    });
  });
  await new Promise((r) => tcpSrv.listen(0, "127.0.0.1", r));
  const tcpPort = tcpSrv.address().port;

  // 2. Mock TLS server that stalls AUTH indefinitely.
  let authArrivedResolve;
  const authArrived = new Promise((r) => {
    authArrivedResolve = r;
  });
  const authStallSrv = await startMockTLSServer(
    certs,
    async (socket, reader, cmd) => {
      if (cmd === 18) {
        await reader.readString();
        await reader.readString();
        authArrivedResolve();
        await new Promise((r) => socket.once("close", r));
        return false;
      }
      return false;
    },
  );

  try {
    // 1a. client.close() during stalled TLS handshake must abort promptly and destroy socket.
    const c1 = new LunaDBClient({
      host: "127.0.0.1",
      port: tcpPort,
      username: "admin",
      password: "adminpass",
      ca: certs.cert,
      connectTimeoutMs: 10_000,
    });
    const t0 = Date.now();
    const p1 = c1.connect();
    await tcpAccepted;
    c1.close();
    await assert.rejects(
      p1,
      (err) => err instanceof LunaDBConnectionError && err.message.includes("closed"),
    );
    assert.ok(Date.now() - t0 < 500, "close() must abort stalled TLS handshake immediately");
    await peerClosed;

    // 1b. connect({ timeoutMs }) overrides longer connectTimeoutMs during dial.
    const cTimeout = new LunaDBClient({
      host: "127.0.0.1",
      port: tcpPort,
      username: "admin",
      password: "adminpass",
      ca: certs.cert,
      connectTimeoutMs: 10_000,
    });
    const t1 = Date.now();
    await assert.rejects(
      () => cTimeout.connect({ timeoutMs: 80 }),
      LunaDBTimeoutError,
    );
    assert.ok(Date.now() - t1 < 500, "connect({ timeoutMs }) must bound slow dial");
    cTimeout.close();

    // 1c. connect({ signal }) aborts slow dial and cleans up listener.
    const ac = new AbortController();
    const cSig = new LunaDBClient({
      host: "127.0.0.1",
      port: tcpPort,
      username: "admin",
      password: "adminpass",
      ca: certs.cert,
      connectTimeoutMs: 10_000,
    });
    setTimeout(() => ac.abort(new Error("dial cancelled")), 40);
    await assert.rejects(
      () => cSig.connect({ signal: ac.signal }),
      (err) => err.message === "dial cancelled",
    );
    assert.equal(getEventListeners(ac.signal, "abort").length, 0);
    cSig.close();

    // 2. client.close() during stalled AUTH must abort promptly.
    const c2 = new LunaDBClient({
      host: authStallSrv.host,
      port: authStallSrv.port,
      username: "admin",
      password: "adminpass",
      ca: certs.cert,
      connectTimeoutMs: 10_000,
    });
    const t2 = Date.now();
    const p2 = c2.connect();
    await authArrived;
    c2.close();
    await assert.rejects(
      p2,
      (err) => err instanceof LunaDBConnectionError && err.message.includes("closed"),
    );
    assert.ok(Date.now() - t2 < 500, "close() must abort stalled AUTH immediately");
  } finally {
    for (const s of sockets) s.destroy();
    await new Promise((r) => tcpSrv.close(r));
    await authStallSrv.close();
  }
});

test("Regression: Promise.all in Tx with Session invalidated rejects queued op2 without writing op2 to closing socket", async () => {
  const receivedSetKeys = [];

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-inval")));
      return true;
    }
    if (cmd === 7) {
      await reader.readString();
      const key = await reader.readString();
      await reader.readBytes();
      receivedSetKeys.push(key);
      // Delay briefly so op2 is definitely queued in sendQueue before op1 replies.
      await new Promise((r) => setTimeout(r, 25));
      socket.write(
        encodeResp(STATUS_UNAUTHORIZED, "UNAUTHORIZED: Session invalidated."),
      );
      return false; // Server closes socket immediately after Session invalidated.
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const tx = await client.begin();

    const [r1, r2] = await Promise.allSettled([
      tx.collectionItemSet("col", { v: 1 }, "op1"),
      tx.collectionItemSet("col", { v: 2 }, "op2"),
    ]);

    assert.equal(r1.status, "rejected");
    assert.ok(
      r1.reason instanceof LunaDBError &&
        r1.reason.statusCode === STATUS_UNAUTHORIZED,
    );
    assert.equal(r2.status, "rejected");
    assert.ok(
      r2.reason instanceof LunaDBError &&
        r2.reason.statusCode === STATUS_UNAUTHORIZED,
      `Expected op2 to reject with LunaDBError UNAUTHORIZED, got ${r2.reason}`,
    );
    assert.deepEqual(
      receivedSetKeys,
      ["op1"],
      "op2 must NOT be written onto a socket the server is closing",
    );
    assert.equal(client.isAuthenticatedSession, false);
  } finally {
    client.close();
    await srv.close();
  }
});

test("Regression: LunaDBClient validation errors return rejected Promises instead of synchronous throws", async () => {
  const client = new LunaDBClient({
    host: "127.0.0.1",
    port: 5876,
    username: "admin",
    password: "adminpass",
  });

  try {
    // None of these invocations may throw synchronously; each must return a rejected Promise.
    const pKeys = client.collectionItemDeleteMany(
      "col",
      new Array(MAX_DELETE_KEYS_COUNT + 1).fill("k"),
    );
    assert.ok(pKeys instanceof Promise);
    await assert.rejects(pKeys, LunaDBProtocolError);

    const pUserLong = client.userCreate("u".repeat(1025), "validpass", {
      orders: "read",
    });
    assert.ok(pUserLong instanceof Promise);
    await assert.rejects(pUserLong, LunaDBProtocolError);

    const pPassLong = client.changeUserPassword("bob", "p".repeat(73));
    assert.ok(pPassLong instanceof Promise);
    await assert.rejects(pPassLong, LunaDBProtocolError);

    const pTargetLong = client.changeUserPassword("t".repeat(1025), "validpass");
    assert.ok(pTargetLong instanceof Promise);
    await assert.rejects(pTargetLong, LunaDBProtocolError);

    const pColOversized = client.collectionCreate("c".repeat(33 * 1024 * 1024));
    assert.ok(pColOversized instanceof Promise);
    await assert.rejects(pColOversized, LunaDBProtocolError);
  } finally {
    client.close();
  }
});

test("Protocol v3: CmdHello negotiation, structured errors, and runInTx MVCC retry", async () => {
  const certBundle = generateSelfSignedCert();
  let commitAttempts = 0;

  const srv = await startMockTLSServer(certBundle, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-1")));
      return true;
    }
    if (cmd === 26) {
      commitAttempts++;
      if (commitAttempts < 3) {
        socket.write(
          encodeResp(
            STATUS_ERROR,
            "ERROR: mvcc write-write conflict",
            Buffer.from(
              BSON.serialize({
                code: ERR_MVCC_CONFLICT,
                message: "mvcc write-write conflict",
                retryable: true,
              }),
            ),
          ),
        );
        return true;
      }
      socket.write(encodeResp(STATUS_OK, "OK: committed"));
      return true;
    }
    if (cmd === 27) {
      socket.write(encodeResp(STATUS_OK, "OK: rolled back"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certBundle.cert,
    poolSize: 2,
  });

  try {
    await client.connect();
    assert.equal(client.serverInfo?.protocol_version, 3);
    assert.equal(client.serverInfo?.server_version, "3.2.0");
    assert.equal(client.serverInfo?.term, 1);

    const val = await client.runInTx(async () => "committed-on-3rd", {
      maxRetries: 5,
      baseBackoffMs: 2,
    });
    assert.equal(val, "committed-on-3rd");
    assert.equal(commitAttempts, 3);
  } finally {
    client.close();
    await srv.close();
    certBundle.cleanup();
  }
});

test("Protocol v3: CmdHello is mandatory (server rejecting CmdHello fails fast)", async () => {
  const certBundle = generateSelfSignedCert();
  const handler = async (socket, reader, cmd) => {
    if (cmd === 28) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_BAD_COMMAND, "BAD COMMAND: Unknown command type 28"));
      return false;
    }
    if (cmd === 18) return handleAuth(socket, reader);
    return false;
  };
  handler._rawHello = true;

  const srv = await startMockTLSServer(certBundle, handler);
  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certBundle.cert,
    poolSize: 1,
  });

  try {
    await assert.rejects(
      () => client.connect(),
      (err) => err instanceof LunaDBError && err.statusCode === STATUS_BAD_COMMAND,
    );
    assert.equal(srv.connectionCount, 1, "Must fail immediately without legacy v1 fallback redial");
  } finally {
    client.close();
    await srv.close();
    certBundle.cleanup();
  }
});

test("v3 URI parser, credential redaction, and fromURI", () => {
  const parsed = parseLunaDBURI(
    "lunadb://alice:S3cr3t%21Pass@ep-abc123.us-east-1.lunadb.cloud:15876/analytics?poolSize=16&maxIdleTime=45s&connectTimeout=4s&requestTimeout=15s&acquireTimeout=3s&servername=ep-abc123.lunadb.cloud&ca=/tmp/ca.pem&insecureSkipVerify=true&wakeRetryAttempts=4",
  );
  assert.equal(parsed.host, "ep-abc123.us-east-1.lunadb.cloud");
  assert.equal(parsed.port, 15876);
  assert.equal(parsed.database, "analytics");
  assert.equal(parsed.username, "alice");
  assert.equal(parsed.password, "S3cr3t!Pass");
  assert.equal(parsed.poolSize, 16);
  assert.equal(parsed.maxIdleTimeMs, 45_000);
  assert.equal(parsed.connectTimeoutMs, 4_000);
  assert.equal(parsed.requestTimeoutMs, 15_000);
  assert.equal(parsed.acquireTimeoutMs, 3_000);
  assert.equal(parsed.servername, "ep-abc123.lunadb.cloud");
  assert.equal(parsed.serverCertPath, "/tmp/ca.pem");
  assert.equal(parsed.rejectUnauthorized, false);
  assert.equal(parsed.wakeRetryAttempts, 4);

  const rp1 = parseLunaDBURI("lunadb://alice:pass@ep-ro.lunadb.cloud:15876/default?readPreference=secondaryPreferred");
  assert.equal(rp1.readPreference, "secondaryPreferred");
  const rp2 = parseLunaDBURI("lunadb://alice:pass@ep-ro.lunadb.cloud:15876/default?read_preference=secondary_preferred");
  assert.equal(rp2.readPreference, "secondaryPreferred");
  const rp3 = parseLunaDBURI("lunadb://alice:pass@ep-rw.lunadb.cloud:15876/default?readPreference=primary");
  assert.equal(rp3.readPreference, "primary");
  assert.throws(() => parseLunaDBURI("lunadb://alice:pass@ep.lunadb.cloud:15876/default?readPreference=bogus"), TypeError);

  const ipv6Opts = parseLunaDBURI("lunadbs://[::1]/tenant_a?token=v2.tok.sig");
  assert.equal(ipv6Opts.host, "::1");
  assert.equal(ipv6Opts.port, DEFAULT_PORT);
  assert.equal(ipv6Opts.database, "tenant_a");
  assert.equal(ipv6Opts.token, "v2.tok.sig");

  const c1 = new LunaDBClient("lunadb://admin:pass@127.0.0.1:5876/prod");
  assert.equal(c1.database, "prod");
  c1.close();

  const c2 = LunaDBClient.fromURI("lunadb://admin:pass@127.0.0.1:5876/dev", { poolSize: 4 });
  assert.equal(c2.database, "dev");
  c2.close();

  // Bad URIs must redact secrets
  for (const bad of [
    "http://admin:UltraSecretPass99@127.0.0.1:5876",
    "lunadb://admin:UltraSecretPass99@:5876?token=UltraSecretTok88",
    "lunadb://admin:UltraSecretPass99@127.0.0.1:99999?token=UltraSecretTok88",
  ]) {
    assert.throws(
      () => parseLunaDBURI(bad),
      (err) =>
        !String(err.message).includes("UltraSecretPass99") &&
        !String(err.message).includes("UltraSecretTok88"),
    );
  }
});

test("v2.1 maxIdleTimeMs eviction, dead-socket read recovery, and zero mutation retry", async () => {
  let dropNextGet = false;
  let setHits = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 9) {
      await reader.readString();
      const key = await reader.readString();
      if (dropNextGet) {
        dropNextGet = false;
        socket.destroy();
        return false;
      }
      socket.write(encodeResp(STATUS_OK, "OK", BSON.serialize({ _id: key })));
      return true;
    }
    if (cmd === 7) {
      await reader.readString();
      await reader.readString();
      await reader.readBytes();
      setHits++;
      socket.destroy();
      return false;
    }
    return false;
  });

  const client = LunaDBClient.fromURI(
    `lunadb://admin:adminpass@${srv.host}:${srv.port}/app_db?maxIdleTime=60ms&poolSize=2`,
    { ca: certs.cert },
  );

  try {
    await client.connect();
    assert.equal(srv.connectionCount, 1);

    // 1. Dead reused idle socket on idempotent Get heals transparently!
    dropNextGet = true;
    const got1 = await client.collectionItemGet("items", "k1");
    assert.equal(got1.found, true);
    assert.equal(got1.value._id, "k1");
    assert.equal(srv.connectionCount, 2);

    // 2. Wait past maxIdleTimeMs (60ms) -> evicts idle socket #2 and dials #3!
    await new Promise((r) => setTimeout(r, 90));
    const got2 = await client.collectionItemGet("items", "k2");
    assert.equal(got2.found, true);
    assert.equal(srv.connectionCount, 3);

    // 3. Reused idle socket dropping on non-idempotent Set MUST NOT retry!
    await assert.rejects(
      () => client.collectionItemSet("items", { v: 1 }, "mut1"),
      LunaDBConnectionError,
    );
    assert.equal(setHits, 1, "Non-idempotent Set must never be retried after hitting wire");
  } finally {
    client.close();
    await srv.close();
  }
});

test("v2.1 ERR_ENDPOINT_WAKING bounded retries (TCP & Edge HTTP) and 5 Open Core error predicates", async () => {
  let helloHits = 0;
  const handler = async (socket, reader, cmd) => {
    if (cmd === 28) {
      const helloBytes = await reader.readBytes();
      const helloDoc = BSON.deserialize(helloBytes);
      assert.equal(helloDoc.database, "serverless_db");
      helloHits++;
      if (helloHits <= 2) {
        socket.write(
          encodeResp(
            STATUS_ERROR,
            "ERROR: endpoint waking",
            Buffer.from(
              BSON.serialize({
                code: ERR_ENDPOINT_WAKING,
                message: "waking up",
                retryable: true,
              }),
            ),
          ),
        );
        return false;
      }
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              protocol_version: 3,
              server_version: "3.2.0",
              role: "primary",
              cluster_id: "woke",
              term: 4,
              capabilities: ["quota_errors", "timelines"],
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 1) {
      const col = await reader.readString();
      const codeMap = {
        quota: ERR_QUOTA_EXCEEDED,
        rate: ERR_RATE_LIMITED,
        susp: ERR_TENANT_SUSPENDED,
        fenced: ERR_FENCED_PRIMARY,
      };
      const code = codeMap[col] || ERR_QUOTA_EXCEEDED;
      socket.write(
        encodeResp(
          STATUS_ERROR,
          `ERROR: ${code}`,
          Buffer.from(BSON.serialize({ code, message: code, retryable: code === ERR_RATE_LIMITED })),
        ),
      );
      return true;
    }
    return false;
  };
  handler._rawHello = true;

  const srv = await startMockTLSServer(certs, handler);
  const client = LunaDBClient.fromURI(
    `lunadb://admin:adminpass@${srv.host}:${srv.port}/serverless_db?wakeRetryAttempts=3`,
    { ca: certs.cert },
  );

  try {
    await client.connect();
    assert.equal(helloHits, 3);
    assert.equal(client.serverInfo?.term, 4);

    await assert.rejects(
      () => client.collectionCreate("quota"),
      (err) => err instanceof LunaDBError && err.isQuotaExceeded(),
    );
    await assert.rejects(
      () => client.collectionCreate("rate"),
      (err) => err instanceof LunaDBError && err.isRateLimited(),
    );
    await assert.rejects(
      () => client.collectionCreate("susp"),
      (err) => err instanceof LunaDBError && err.isTenantSuspended(),
    );
    await assert.rejects(
      () => client.collectionCreate("fenced"),
      (err) => err instanceof LunaDBError && err.isFencedPrimary(),
    );
  } finally {
    client.close();
    await srv.close();
  }

  // Edge HTTP client maxWakeRetries + predicates
  let httpHits = 0;
  const httpClient = new LunaDBHttpClient({
    baseUrl: "https://ep-waking.lunadb.cloud",
    token: "v2.edge.tok",
    maxWakeRetries: 2,
    fetch: async () => {
      httpHits++;
      if (httpHits <= 2) {
        return new Response(
          JSON.stringify({ ok: false, code: ERR_ENDPOINT_WAKING, error: "waking", retryable: true }),
          { status: 503, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({ ok: true, collections: ["ready_col"] }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });
  const cols = await httpClient.collectionList();
  assert.deepEqual(cols, ["ready_col"]);
  assert.equal(httpHits, 3);
});

test("Edge HTTP/2 sub-export (lunadb-client/http): pure fetch client with zero node:* imports", async () => {
  const src = fs.readFileSync(new URL("../http-client.ts", import.meta.url), "utf8");
  assert.ok(!/from\s+["']node:/.test(src), "http-client.ts must not import any node:* built-ins");

  const calls = [];
  const mockFetch = async (url, init) => {
    calls.push({ url, method: init.method, headers: init.headers, body: init.body });
    if (url.endsWith("/v1/auth/token")) {
      return new Response(
        JSON.stringify({ ok: true, token: "v2.mock.sig", username: "admin", expires_at: "2099-01-01T00:00:00Z" }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    if (url.endsWith("/v1/query")) {
      return new Response(
        JSON.stringify({ ok: true, results: [{ _id: "1", v: 42 }], next_cursor: "cur-2" }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    return new Response(
      JSON.stringify({ ok: false, code: "ERR_UNIQUE_VIOLATION", error: "duplicate", retryable: false }),
      { status: 409, headers: { "Content-Type": "application/json" } },
    );
  };

  const httpClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443/",
    username: "admin",
    password: "secret",
    fetch: mockFetch,
  });

  const tok = await httpClient.authenticate(120);
  assert.equal(tok.token, "v2.mock.sig");
  assert.equal(httpClient.token, "v2.mock.sig");

  const page = await httpClient.collectionQueryPage("items", { limit: 1 });
  assert.equal(page.results.length, 1);
  assert.equal(page.nextCursor, "cur-2");
  assert.equal(calls[1].headers.Authorization, "Bearer v2.mock.sig");

  await assert.rejects(
    () => httpClient.collectionItemSet("items", { email: "dup@test" }, "k1"),
    (err) => err instanceof LunaDBHttpError && err.httpStatus === 409 && err.code === "ERR_UNIQUE_VIOLATION",
  );
});

test("Wave 3 (P1-11): dialFreshConnection keeps poolSize reservation across ERR_ENDPOINT_WAKING backoff", async () => {
  let concurrentHandshakes = 0;
  let maxObservedConcurrentHandshakes = 0;
  let totalHelloAttempts = 0;

  const handler = async (socket, reader, cmd) => {
    if (cmd === 28) {
      concurrentHandshakes++;
      if (concurrentHandshakes > maxObservedConcurrentHandshakes) {
        maxObservedConcurrentHandshakes = concurrentHandshakes;
      }
      try {
        await reader.readBytes();
        await new Promise((r) => setTimeout(r, 15));
        totalHelloAttempts++;
        if (totalHelloAttempts <= 4) {
          socket.write(
            encodeResp(
              STATUS_ERROR,
              "ERROR: waking",
              Buffer.from(
                BSON.serialize({
                  code: ERR_ENDPOINT_WAKING,
                  message: "waking up",
                  retryable: true,
                }),
              ),
            ),
          );
          return false;
        }
        socket.write(
          encodeResp(
            STATUS_OK,
            "OK",
            Buffer.from(
              BSON.serialize({
                protocol_version: 3,
                server_version: "3.2.0",
                role: "primary",
                cluster_id: "cls-cap",
                term: 1,
                capabilities: ["quota_errors", "timelines"],
              }),
            ),
          ),
        );
        return true;
      } finally {
        concurrentHandshakes--;
      }
    }
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 3) {
      socket.write(
        encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ list: ["c1"] }))),
      );
      return true;
    }
    return false;
  };
  handler._rawHello = true;

  const srv = await startMockTLSServer(certs, handler);
  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 2,
    wakeRetryAttempts: 4,
  });

  try {
    const burst = await Promise.all(
      Array.from({ length: 8 }, () => client.collectionList()),
    );
    assert.equal(burst.length, 8);
    assert.ok(
      maxObservedConcurrentHandshakes <= 2,
      `Expected concurrent dials <= poolSize (2), observed ${maxObservedConcurrentHandshakes}`,
    );
  } finally {
    client.close();
    await srv.close();
  }
});

test("Wave 3 (P1-11): begin() recovers from dead reused idle socket and HA errors evict stale idle pool", async () => {
  let dropFirstBegin = true;
  let triggerFenced = false;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 3) {
      if (triggerFenced) {
        socket.write(
          encodeResp(
            STATUS_ERROR,
            "ERROR: fenced",
            Buffer.from(
              BSON.serialize({
                code: ERR_FENCED_PRIMARY,
                message: "primary lease expired",
                retryable: true,
              }),
            ),
          ),
        );
        return true;
      }
      await new Promise((r) => setTimeout(r, 15));
      socket.write(
        encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ list: ["u"] }))),
      );
      return true;
    }
    if (cmd === 32) {
      await reader.readBytes();
      if (dropFirstBegin) {
        dropFirstBegin = false;
        socket.destroy();
        return false;
      }
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-healed")));
      return true;
    }
    if (cmd === 27) {
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 3,
  });

  try {
    // Populate 3 idle connections
    await Promise.all([
      client.collectionList(),
      client.collectionList(),
      client.collectionList(),
    ]);
    assert.equal(srv.connectionCount, 3);

    // 1. begin() hits a dead reused idle socket -> evicts older idle siblings + succeeds on 1 retry
    const tx = await client.begin();
    assert.equal(tx.id, "tx-healed");
    await tx.rollback();
    assert.equal(srv.connectionCount, 4);

    // Repopulate 2 idle sockets, then emit ERR_FENCED_PRIMARY -> must discard active + evict idle peers
    await Promise.all([client.collectionList(), client.collectionList()]);
    const beforeFenceConns = srv.connectionCount;
    triggerFenced = true;
    await assert.rejects(
      () => client.collectionList(),
      (err) => err instanceof LunaDBError && err.isFencedPrimary(),
    );
    triggerFenced = false;

    // Next call must dial a brand new connection because all stale idle peers were evicted
    await client.collectionList();
    assert.ok(
      srv.connectionCount > beforeFenceConns,
      "Expected fresh dial after ERR_FENCED_PRIMARY evicted idle pool",
    );
  } finally {
    client.close();
    await srv.close();
  }
});

test("Wave 3 (P3-03): LunaDBHttpClient auto-reauthenticates once on 401 ERR_AUTH_INVALID and normalizes collectionAnalyze()", async () => {
  let authCalls = 0;
  let sawExpiredBearer = false;

  const httpClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    username: "appuser",
    password: "TestPassword#2026",
    token: "v2.expired.token",
    fetch: async (url, init) => {
      if (url.endsWith("/v1/auth/token")) {
        authCalls++;
        return new Response(
          JSON.stringify({
            ok: true,
            token: "v2.refreshed.token",
            username: "appuser",
            expires_at: "2099-01-01T00:00:00Z",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (init.headers.Authorization === "Bearer v2.expired.token") {
        sawExpiredBearer = true;
        return new Response(
          JSON.stringify({
            ok: false,
            code: "ERR_AUTH_INVALID",
            error: "token expired",
            retryable: false,
          }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      }
      assert.equal(init.headers.Authorization, "Bearer v2.refreshed.token");
      return new Response(
        JSON.stringify({
          ok: true,
          collection: "orders",
          analyzed_indexes: 3,
          estimated_doc_count: 250,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });

  const analyzed = await httpClient.collectionAnalyze("orders");
  assert.equal(sawExpiredBearer, true);
  assert.equal(authCalls, 1);
  assert.equal(httpClient.token, "v2.refreshed.token");
  assert.deepEqual(analyzed, {
    collection: "orders",
    analyzedIndexes: 3,
    estimatedDocCount: 250,
  });
});

test("R2-03: Pipelined Tx operations abort sendQueue immediately with structured error on ERR_FENCED_PRIMARY and ERR_TENANT_SUSPENDED without pumping queued frames", async () => {
  for (const targetCode of [ERR_FENCED_PRIMARY, ERR_TENANT_SUSPENDED]) {
    const seenSetKeys = [];

    const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
      if (cmd === 18) return handleAuth(socket, reader);
      if (cmd === 32) {
        await reader.readBytes();
        socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-pipe")));
        return true;
      }
      if (cmd === 7) {
        await reader.readString(); // collection
        const key = await reader.readString();
        await reader.readBytes(); // BSON doc
        seenSetKeys.push(key);
        socket.write(
          encodeResp(
            STATUS_ERROR,
            `ERROR: ${targetCode}`,
            Buffer.from(
              BSON.serialize({
                code: targetCode,
                message: `rejected with ${targetCode}`,
                retryable: true,
              }),
            ),
          ),
        );
        // Keep server side briefly open so any buggy pumpNext() write would arrive and be recorded.
        await new Promise((r) => setTimeout(r, 80));
        return false;
      }
      return false;
    });

    const client = new LunaDBClient({
      host: srv.host,
      port: srv.port,
      username: "admin",
      password: "adminpass",
      ca: certs.cert,
      poolSize: 1,
    });

    try {
      await client.connect();
      const tx = await client.begin();

      const [r1, r2] = await Promise.allSettled([
        tx.collectionItemSet("orders", { seq: 1 }, "k1"),
        tx.collectionItemSet("orders", { seq: 2 }, "k2"),
      ]);

      // Give network loop time to ensure no second frame was flushed onto the socket.
      await new Promise((r) => setTimeout(r, 50));

      assert.deepEqual(
        seenSetKeys,
        ["k1"],
        `Expected pumpNext() not to dispatch k2 after ${targetCode}, got ${JSON.stringify(seenSetKeys)}`,
      );
      assert.equal(r1.status, "rejected");
      assert.ok(
        r1.reason instanceof LunaDBError && r1.reason.code === targetCode,
        `Expected r1 rejected with structured ${targetCode}, got ${r1.reason}`,
      );
      assert.equal(r2.status, "rejected");
      assert.ok(
        r2.reason instanceof LunaDBError && r2.reason.code === targetCode,
        `Expected queued r2 rejected with structured ${targetCode}, got ${r2.reason}`,
      );
    } finally {
      client.close();
      await srv.close();
    }
  }
});

test("Phase A: L4 collectionItemMutate, Tx.collectionItemMutate, HTTP PATCH collectionItemMutate & zero node:* imports in http-client.js", async () => {
  // 1. Verify pure-ESM http-client.js has strictly ZERO node:* imports for Edge/Workers compatibility
  const httpClientSource = fs.readFileSync(
    new URL("../http-client.js", import.meta.url),
    "utf8",
  );
  assert.equal(
    /from\s+["']node:|require\(["']node:/.test(httpClientSource),
    false,
    "http-client.js must remain 100% pure Web/Edge ESM with zero node:* imports",
  );

  // 2. L4 collectionItemMutate + Tx.collectionItemMutate + structured atomic errors
  let seenWire = null;
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-atomic-1")));
      return true;
    }
    if (cmd === 26) {
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK: Committed",
          Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(912) })),
        ),
      );
      return true;
    }
    if (cmd === 38) {
      const col = await reader.readString();
      const key = await reader.readString();
      const rawReq = await reader.readBytes();
      const reqDoc = BSON.deserialize(rawReq);
      seenWire = { col, key, reqDoc };

      if (key === "bad-type") {
        socket.write(
          encodeResp(
            STATUS_BAD_REQUEST,
            "BAD_REQUEST: ERR_TYPE_MISMATCH",
            Buffer.from(
              BSON.serialize({
                code: ERR_TYPE_MISMATCH,
                message: "$inc target field is not numeric",
                retryable: false,
              }),
            ),
          ),
        );
        return true;
      }

      socket.write(
        encodeResp(
          STATUS_OK,
          "OK: Mutated [lsn=640]",
          Buffer.from(
            BSON.serialize({
              matched: true,
              modified: true,
              upserted: false,
              exists: true,
              key,
              commit_lsn: Long.fromNumber(640),
              document: { _id: key, stats: { likes: 101 }, tags: ["viral"] },
            }),
          ),
        ),
      );
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const res = await client.collectionItemMutate(
      "posts",
      "p-100",
      { $inc: { "stats.likes": 1 }, $addToSet: { tags: "viral" } },
      { condition: { archived: false }, upsert: true, returnDocument: "after" },
    );
    assert.equal(seenWire.col, "posts");
    assert.equal(seenWire.key, "p-100");
    assert.equal(seenWire.reqDoc.upsert, true);
    assert.equal(seenWire.reqDoc.return_document, "after");
    assert.equal(res.matched, true);
    assert.equal(res.modified, true);
    assert.equal(res.commitLsn, 640);
    assert.deepEqual(res.value, {
      _id: "p-100",
      stats: { likes: 101 },
      tags: ["viral"],
    });

    await assert.rejects(
      () => client.collectionItemMutate("posts", "bad-type", { $inc: { title: 1 } }),
      (err) => err instanceof LunaDBError && err.code === ERR_TYPE_MISMATCH,
    );

    const tx = await client.begin();
    const txRes = await tx.collectionItemMutate("posts", "p-tx", {
      $push: { comments: { $each: ["c1", "c2"], $slice: -2 } },
    });
    assert.equal(txRes.modified, true);
    const commitRes = await tx.commit();
    assert.equal(commitRes.commitLsn, 912);
  } finally {
    client.close();
    await srv.close();
  }

  // 3. Pure-ESM LunaDBHttpClient.collectionItemMutate over PATCH /v1/collections/...
  let seenHttp = null;
  const httpClient = new LunaDBHttpClient({
    baseUrl: "https://ep-atomic.lunadb.local:8443",
    token: "v2.valid.token",
    fetch: async (url, init) => {
      seenHttp = { url, method: init.method, body: JSON.parse(init.body) };
      if (url.endsWith("/bad-op")) {
        return new Response(
          JSON.stringify({
            ok: false,
            code: ERR_INVALID_UPDATE_OP,
            error: "unsupported operator $rename",
          }),
          { status: 400, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({
          ok: true,
          matched: true,
          modified: true,
          upserted: true,
          exists: true,
          key: "p-http-1",
          commit_lsn: 2048,
          value: { _id: "p-http-1", views: 5 },
        }),
        {
          status: 200,
          headers: {
            "Content-Type": "application/json",
            "X-LunaDB-LSN": "2048",
          },
        },
      );
    },
  });

  const httpRes = await httpClient.collectionItemMutate(
    "posts",
    "p-http-1",
    { $inc: { views: 5 } },
    { upsert: true, returnDocument: "after" },
  );
  assert.equal(seenHttp.method, "PATCH");
  assert.equal(
    seenHttp.url,
    "https://ep-atomic.lunadb.local:8443/v1/collections/posts/documents/p-http-1",
  );
  assert.equal(seenHttp.body.upsert, true);
  assert.equal(httpRes.upserted, true);
  assert.equal(httpRes.commitLsn, 2048);
  assert.deepEqual(httpRes.value, { _id: "p-http-1", views: 5 });

  await assert.rejects(
    () =>
      httpClient.collectionItemMutate("posts", "bad-op", {
        $rename: { a: "b" },
      }),
    (err) =>
      err instanceof LunaDBHttpError && err.code === ERR_INVALID_UPDATE_OP,
  );
  assert.ok(ERR_INVALID_UPDATE_PATH && ERR_NUMERIC_OVERFLOW && ERR_IMMUTABLE_FIELD);
});

test("Phase B: L4 & pure-ESM Edge HTTP/2 Change Streams (WHATWG ReadableStream, for-await, AbortController & Last-Event-ID auto-reconnect)", async () => {
  // 1. Re-verify http-client.js has strictly ZERO node:* imports after adding Web Streams watch()
  const httpClientSource = fs.readFileSync(
    new URL("../http-client.js", import.meta.url),
    "utf8",
  );
  assert.equal(
    /from\s+["']node:|require\(["']node:/.test(httpClientSource),
    false,
    "http-client.js must remain 100% pure Web/Edge ESM with zero node:* imports",
  );

  const encodeWatchSubFrame = (kind, doc) => {
    const payload = Buffer.from(BSON.serialize(doc));
    const buf = Buffer.allocUnsafe(5 + payload.length);
    buf.writeUInt8(kind, 0);
    buf.writeUInt32LE(payload.length, 1);
    payload.copy(buf, 5);
    return buf;
  };

  // 2. L4 client.watch() with coalesced StatusOk + Heartbeat + ChangeEvent + simulated failover auto-reconnect!
  let watchDialCount = 0;
  let seenResumeAfters = [];
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 39) {
      watchDialCount++;
      const rawOpts = await reader.readBytes();
      const opts = BSON.deserialize(rawOpts);
      seenResumeAfters.push(opts.resume_after || "");

      if (watchDialCount === 1) {
        // Coalesce handshake + heartbeat + event #1 + retryable ERR_FENCED_PRIMARY end frame in ONE single TCP write!
        const ack = encodeResp(
          STATUS_OK,
          "OK: Change stream active",
          Buffer.from(
            BSON.serialize({
              resume_token: "v1:mockcluster0:0000000000000001:0000000000000001:ffff",
              term: 1,
              lsn: 1,
            }),
          ),
        );
        const hb = encodeWatchSubFrame(2, {
          resume_token: "v1:mockcluster0:0000000000000001:0000000000000002:ffff",
          term: 1,
          lsn: 2,
        });
        const ev1 = encodeWatchSubFrame(1, {
          id: "v1:mockcluster0:0000000000000001:0000000000000003:0000",
          operation_type: "insert",
          cluster_id: "mock-cluster",
          term: 1,
          lsn: 3,
          timestamp: "2026-12-14T01:00:00.000Z",
          collection: "posts",
          document_key: "p-1",
          full_document: { _id: "p-1", likes: 1 },
        });
        const fencedEnd = encodeWatchSubFrame(3, {
          code: ERR_FENCED_PRIMARY,
          message: "primary lease expired",
          retryable: true,
          details: {
            resume_token: "v1:mockcluster0:0000000000000001:0000000000000003:0000",
          },
        });
        socket.write(Buffer.concat([ack, hb, ev1, fencedEnd]));
        return false;
      }

      // Reconnected attempt #2 on new term=2 primary: verify resume_after was sent!
      const ack2 = encodeResp(
        STATUS_OK,
        "OK: Change stream active",
        Buffer.from(
          BSON.serialize({
            resume_token: opts.resume_after,
            term: 2,
            lsn: 3,
          }),
        ),
      );
      const ev2 = encodeWatchSubFrame(1, {
        id: "v1:mockcluster0:0000000000000002:0000000000000004:0000",
        operation_type: "update",
        cluster_id: "mock-cluster",
        term: 2,
        lsn: 4,
        timestamp: "2026-12-14T01:00:01.000Z",
        collection: "posts",
        document_key: "p-1",
        update_description: {
          updated_fields: { likes: 2 },
          removed_fields: [],
        },
      });
      const doneEnd = encodeWatchSubFrame(3, {
        code: "WATCH_AWAIT_COMPLETED",
        message: "done",
        retryable: true,
      });
      socket.write(Buffer.concat([ack2, ev2, doneEnd]));
      return false;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1, // PoolSize=1 proves watch() never starves the pool!
  });

  try {
    await client.connect();
    const cs = client.watch({
      collections: ["posts"],
      autoReconnect: true,
      maxReconnectAttempts: 3,
    });
    assert.ok(cs.stream instanceof ReadableStream);

    const collected = [];
    for await (const ev of cs) {
      collected.push(ev);
    }
    assert.equal(collected.length, 2);
    assert.equal(collected[0].operation_type, "insert");
    assert.equal(collected[1].operation_type, "update");
    assert.equal(collected[1].term, 2);
    assert.deepEqual(seenResumeAfters, [
      "",
      "v1:mockcluster0:0000000000000001:0000000000000003:0000",
    ]);
    assert.equal(
      cs.lastResumeToken,
      "v1:mockcluster0:0000000000000002:0000000000000004:0000",
    );
  } finally {
    client.close();
    await srv.close();
  }

  // 3. Pure-ESM LunaDBHttpClient.watch() over SSE with ReadableStream.getReader(), Last-Event-ID auto-reconnect & AbortController
  let sseFetches = [];
  const encoder = new TextEncoder();
  const edgeClient = new LunaDBHttpClient({
    baseUrl: "https://ep-watch.lunadb.local:8443",
    token: "v2.edge.token",
    fetch: async (url, init) => {
      sseFetches.push({
        url,
        lastEventId: init.headers["Last-Event-ID"] || "",
      });
      if (sseFetches.length === 1) {
        const body = new ReadableStream({
          start(c) {
            c.enqueue(
              encoder.encode(
                'id: v1:edgecluster0:0000000000000001:000000000000000a:0000\nevent: change\ndata: {"id":"v1:edgecluster0:0000000000000001:000000000000000a:0000","operation_type":"insert","cluster_id":"edge","term":1,"lsn":10,"timestamp":"2026-12-14T00:00:00.000Z","collection":"feed","document_key":"f1"}\n\n',
              ),
            );
            c.enqueue(
              encoder.encode(
                'event: end\ndata: {"code":"ERR_FENCED_PRIMARY","error":"failover","retryable":true,"details":{"resume_token":"v1:edgecluster0:0000000000000001:000000000000000a:0000"}}\n\n',
              ),
            );
            c.close();
          },
        });
        return new Response(body, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      const body2 = new ReadableStream({
        start(c) {
          c.enqueue(
            encoder.encode(
              'id: v1:edgecluster0:0000000000000002:000000000000000b:0000\nevent: change\ndata: {"id":"v1:edgecluster0:0000000000000002:000000000000000b:0000","operation_type":"delete","cluster_id":"edge","term":2,"lsn":11,"timestamp":"2026-12-14T00:00:01.000Z","collection":"feed","document_key":"f1"}\n\n',
            ),
          );
        },
      });
      return new Response(body2, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    },
  });

  const ac = new AbortController();
  const edgeWatch = edgeClient.watch({
    collections: ["feed"],
    format: "sse",
    autoReconnect: true,
    signal: ac.signal,
  });
  const reader = edgeWatch.stream.getReader();
  const first = await reader.read();
  assert.equal(first.done, false);
  assert.equal(first.value.document_key, "f1");
  assert.equal(first.value.operation_type, "insert");

  const second = await reader.read();
  assert.equal(second.done, false);
  assert.equal(second.value.operation_type, "delete");
  assert.equal(second.value.term, 2);
  assert.equal(
    sseFetches[1].lastEventId,
    "v1:edgecluster0:0000000000000001:000000000000000a:0000",
  );

  ac.abort();
  await assert.rejects(() => reader.read());
  reader.releaseLock();
  assert.ok(ERR_RESUME_TOKEN_EXPIRED);
});

test("Phase C (v2.2): L4 & Edge HTTP/2 Full-Text BM25 + Vector HNSW index creation and hybrid query payloads", async () => {
  let receivedHelloCaps = [];
  let receivedIdxSpec = null;
  let receivedQuery = null;

  const handler = async (socket, reader, cmd) => {
    if (cmd === 28) {
      const helloBytes = await reader.readBytes();
      const parsed = BSON.deserialize(helloBytes);
      receivedHelloCaps = parsed.capabilities || [];
      socket.write(
        encodeResp(
          STATUS_OK,
          "HELLO_OK",
          Buffer.from(
            BSON.serialize({
              protocol_version: 3,
              server_version: "3.2.0",
              role: "primary",
              cluster_id: "c1",
              term: 1,
              capabilities: receivedHelloCaps,
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 29) {
      await reader.readString();
      receivedIdxSpec = BSON.deserialize(await reader.readBytes());
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(BSON.serialize({ ...receivedIdxSpec, id: 2, state: "ready" })),
        ),
      );
      return true;
    }
    if (cmd === 12) {
      await reader.readString();
      receivedQuery = BSON.deserialize(await reader.readBytes());
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              results: [{ _id: "doc-1", _score: 2.5, _distance: 0.04 }],
            }),
          ),
        ),
      );
      return true;
    }
    return false;
  };
  handler._rawHello = true;

  const srv = await startMockTLSServer(certs, handler);
  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
  });

  try {
    const created = await client.collectionIndexCreateEx("articles", {
      name: "idx_vec",
      type: "vector",
      fields: [{ field: "embedding" }],
      vector: { dimensions: 4, metric: "cosine", quantization: "int8" },
    });
    assert.ok(receivedHelloCaps.includes("hybrid_search"));
    assert.equal(receivedIdxSpec.type, "vector");
    assert.equal(receivedIdxSpec.vector.dimensions, 4);
    assert.equal(created.data.state, "ready");

    const rows = await client.collectionQuery("articles", {
      search: { query: "español distribuido", operator: "and" },
      vector_search: { field: "embedding", vector: [0.9, 0.1, 0.0, 0.0], k: 5 },
      filter: { field: "active", op: "=", value: true },
    });
    assert.equal(rows.length, 1);
    assert.equal(rows[0]._id, "doc-1");
    assert.equal(receivedQuery.search.query, "español distribuido");
    assert.equal(receivedQuery.vector_search.k, 5);
  } finally {
    client.close();
    await srv.close();
  }
});

test("Phase H (v3.0): Causal sessionLsn tracking, default primary v2.1 compat, and secondaryPreferred + X-LunaDB-Min-LSN", async () => {
  const seenHeaders = [];
  const edge = new LunaDBHttpClient({
    baseUrl: "https://ep-causal.lunadb.local:8443",
    token: "v2.causal.tok",
    fetch: async (_url, init) => {
      seenHeaders.push({ ...(init.headers || {}) });
      const body = init.body ? JSON.parse(init.body) : {};
      if (body.op === "set") {
        return new Response(
          JSON.stringify({ ok: true, key: "k1", commit_lsn: 314, value: { _id: "k1", n: 1 } }),
          {
            status: 200,
            headers: { "Content-Type": "application/json", "X-LunaDB-LSN": "314" },
          },
        );
      }
      if (body.op === "get") {
        return new Response(
          JSON.stringify({ ok: true, found: true, value: { _id: "k1", n: 1 } }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({ ok: true, results: [{ _id: "k1", n: 1 }] }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });

  await edge.collectionItemSet("items", { n: 1 }, "k1");
  assert.equal(edge.sessionLsn(), 314);

  // Default readPreference ("primary") omits X-LunaDB-Read-Preference for 100% v2.1 compatibility
  await edge.collectionItemGet("items", "k1");
  assert.equal(seenHeaders[1]["X-LunaDB-Read-Preference"], undefined);
  assert.equal(seenHeaders[1]["X-LunaDB-Min-LSN"], undefined);

  // Per-call secondaryPreferred sends X-LunaDB-Read-Preference + causal X-LunaDB-Min-LSN=314
  await edge.collectionQuery("items", { limit: 5 }, { readPreference: "secondaryPreferred" });
  assert.equal(seenHeaders[2]["X-LunaDB-Read-Preference"], "secondaryPreferred");
  assert.equal(seenHeaders[2]["X-LunaDB-Min-LSN"], "314");

  // Monotonic observeLsn + client-wide setReadPreference
  edge.observeLsn(200);
  assert.equal(edge.sessionLsn(), 314);
  edge.observeLsn(512);
  edge.setReadPreference("secondaryPreferred");
  await edge.collectionItemGet("items", "k1");
  assert.equal(seenHeaders[3]["X-LunaDB-Read-Preference"], "secondaryPreferred");
  assert.equal(seenHeaders[3]["X-LunaDB-Min-LSN"], "512");
});

test("Defense in depth: failed Tx.rollback (ERR_RATE_LIMITED or socket drop) evicts dirty socket from pool", async () => {
  let connOrdinal = 0;
  let poisonedBegins = 0;
  const connStates = new WeakMap();

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    let st = connStates.get(socket);
    if (!st) {
      connOrdinal++;
      st = { id: connOrdinal, inTx: false };
      connStates.set(socket, st);
    }
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 32) {
      await reader.readBytes();
      // CMD_BEGIN_EX
      if (st.inTx) {
        poisonedBegins++;
        socket.write(encodeResp(STATUS_ERROR, "ERROR: A transaction is already in progress."));
        return true;
      }
      st.inTx = true;
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(`tx-${st.id}`)));
      return true;
    }
    if (cmd === 27) {
      // CMD_ROLLBACK
      if (st.id === 1) {
        // Simulate server returning ERR_RATE_LIMITED on ROLLBACK while leaving TX open on conn #1!
        const errPayload = BSON.serialize({
          code: ERR_RATE_LIMITED,
          retryable: true,
          message: "operation rate limit exceeded",
        });
        socket.write(encodeResp(STATUS_ERROR, "ERROR: operation rate limit exceeded", errPayload));
        return true;
      }
      if (st.id === 2) {
        // Simulate transport drop during ROLLBACK on conn #2!
        socket.destroy();
        return false;
      }
      st.inTx = false;
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    if (cmd === 26) {
      // CMD_COMMIT
      st.inTx = false;
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
    requestTimeoutMs: 2000,
  });

  try {
    await client.connect();
    assert.equal(srv.connectionCount, 1);

    // 1. Callback fails -> ROLLBACK returns ERR_RATE_LIMITED -> dirty conn #1 MUST be discarded!
    await assert.rejects(
      () =>
        client.runInTx(async () => {
          throw new Error("boom-1");
        }),
      /boom-1/,
    );

    // 2. Next runInTx must dial fresh conn #2; callback fails -> ROLLBACK drops socket -> conn #2 discarded!
    await assert.rejects(
      () =>
        client.runInTx(async () => {
          throw new Error("boom-2");
        }),
      /boom-2/,
    );

    // 3. Next runInTx must dial fresh conn #3 and commit cleanly with 0 poisoned BEGIN errors!
    const okVal = await client.runInTx(async () => "clean-commit");
    assert.equal(okVal, "clean-commit");
    assert.equal(poisonedBegins, 0, "Dirty socket must never be reused for a new BEGIN");
    assert.equal(srv.connectionCount, 3, "Expected 3 connections (conn #1 and #2 evicted after failed rollback)");
  } finally {
    client.close();
    await srv.close();
  }
});

test("Phase 0 v3: collectionItemSet unwraps document envelope + observes commit_lsn, and Tx.collectionQuery runs on pinned TX", async () => {
  const certs = generateSelfSignedCert();
  let sawTxQuery = false;
  let lastQueryMinLsn = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 7) {
      await reader.readString();
      const key = await reader.readString();
      await reader.readBytes();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              document: { _id: key, name: "Ada" },
              commit_lsn: Long.fromNumber(404),
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-q-v3")));
      return true;
    }
    if (cmd === 12) {
      const col = await reader.readString();
      const q = BSON.deserialize(await reader.readBytes());
      if (col === "users") {
        sawTxQuery = true;
      }
      if (q.min_lsn !== undefined) {
        lastQueryMinLsn = Number(q.min_lsn);
      }
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              results: [{ _id: "u1", name: "Ada" }],
              next_cursor: "c2",
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 26) {
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(405) })),
        ),
      );
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 2,
    readPreference: "secondaryPreferred",
  });

  try {
    await client.connect();
    const saved = await client.collectionItemSet("users", { name: "Ada" }, "u1");
    assert.deepEqual(saved, { _id: "u1", name: "Ada" });
    assert.equal(client.sessionLsn(), 404);

    await client.collectionQuery("users", {});
    assert.equal(lastQueryMinLsn, 404);

    sawTxQuery = false;
    const tx = await client.begin();
    const page = await tx.collectionQueryPage("users", { limit: 10 });
    assert.equal(sawTxQuery, true);
    assert.equal(page.nextCursor, "c2");
    assert.deepEqual(page.results, [{ _id: "u1", name: "Ada" }]);
    const cr = await tx.commit();
    assert.equal(cr.commitLsn, 405);
    assert.equal(client.sessionLsn(), 405);
  } finally {
    client.close();
    await srv.close();
    certs.cleanup();
  }
});

test("Phase 1: L4 collectionItemGetMany, Tx.collectionItemGetMany, and HTTP/2 collectionItemGetMany", async () => {
  const certs = generateSelfSignedCert();
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 40) {
      await reader.readString();
      const cnt = (await reader.readExact(4)).readUInt32LE(0);
      for (let i = 0; i < cnt; i++) {
        await reader.readString();
      }
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              results: [{ _id: "k1", doc: { _id: "k1", v: 10 } }],
              missing: ["k2"],
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 32) {
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from("tx-mget-1")));
      return true;
    }
    if (cmd === 26) {
      socket.write(encodeResp(STATUS_OK, "OK"));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 2,
  });

  try {
    await client.connect();
    const res = await client.collectionItemGetMany("items", ["k1", "k2"]);
    assert.equal(res.results.length, 1);
    assert.equal(res.documents.k1.v, 10);
    assert.deepEqual(res.missing, ["k2"]);

    const tx = await client.begin();
    const txRes = await tx.collectionItemGetMany("items", ["k1", "k2"]);
    assert.equal(txRes.results.length, 1);
    assert.deepEqual(txRes.missing, ["k2"]);
    await tx.commit();
  } finally {
    client.close();
    await srv.close();
    certs.cleanup();
  }

  let seenPath = "";
  const edge = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.fake.tok",
    fetch: async (url) => {
      seenPath = new URL(url).pathname;
      return new Response(
        JSON.stringify({
          ok: true,
          documents: { k1: { _id: "k1", v: 42 } },
          results: [{ _id: "k1", doc: { _id: "k1", v: 42 } }],
          missing: ["k2"],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });
  const eRes = await edge.collectionItemGetMany("items", ["k1", "k2"]);
  assert.equal(seenPath, "/v1/collections/items/mget");
  assert.equal(eRes.documents.k1.v, 42);
  assert.deepEqual(eRes.missing, ["k2"]);
});

test("Phase 4: nested 2-level LookupClause with filter, projection, order_by, and limit over L4 and ./http", async () => {
  const certs = generateSelfSignedCert();
  let capturedL4Query = null;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 12) {
      await reader.readString();
      const rawQuery = await reader.readBytes();
      capturedL4Query = BSON.deserialize(rawQuery);
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ results: [{ _id: "u1" }] }))));
      return true;
    }
    return false;
  });

  const nestedLookups = [
    {
      from: "orders",
      localField: "_id",
      foreignField: "user_id",
      as: "orders",
      filter: { field: "status", op: "=", value: "paid" },
      projection: ["_id", "total"],
      order_by: [{ field: "total", direction: "desc" }],
      limit: 2,
      lookups: [
        {
          from: "order_items",
          localField: "_id",
          foreignField: "order_id",
          as: "items",
          projection: ["sku"],
        },
      ],
    },
  ];

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    await client.collectionQuery("users", { lookups: nestedLookups });
    assert.equal(capturedL4Query.lookups[0].from, "orders");
    assert.equal(capturedL4Query.lookups[0].limit, 2);
    assert.deepEqual(capturedL4Query.lookups[0].projection, ["_id", "total"]);
    assert.deepEqual(capturedL4Query.lookups[0].lookups[0].from, "order_items");
  } finally {
    client.close();
    await srv.close();
    certs.cleanup();
  }

  let capturedHttpBody = null;
  const edge = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.fake.tok",
    fetch: async (_url, init) => {
      capturedHttpBody = JSON.parse(String(init.body));
      return new Response(JSON.stringify({ ok: true, results: [{ _id: "u1" }] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    },
  });
  await edge.collectionQuery("users", { lookups: nestedLookups });
  assert.equal(capturedHttpBody.query.lookups[0].from, "orders");
  assert.equal(capturedHttpBody.query.lookups[0].lookups[0].as, "items");
});

test("Phase 5B: Rollups L4 (opcodes 41-44) and pure-ESM HTTP REST CRUD/query with causal headers", async () => {
  const certs = generateSelfSignedCert();
  let capturedSpec = null;
  let capturedQuery = null;
  let deleted = null;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 41) {
      const col = await reader.readString();
      const specBuf = await reader.readBytes();
      capturedSpec = { col, spec: BSON.deserialize(specBuf) };
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ ...capturedSpec.spec, id: 5, state: "ready" }))));
      return true;
    }
    if (cmd === 42) {
      await reader.readString();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ rollups: [{ id: 5, name: "rev_by_day", state: "ready", metrics: [{ alias: "cnt", func: "count", field: "*" }] }] }))));
      return true;
    }
    if (cmd === 44) {
      const col = await reader.readString();
      const name = await reader.readString();
      const qBuf = await reader.readBytes();
      capturedQuery = { col, name, req: BSON.deserialize(qBuf) };
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ results: [{ day: "2026-12-27", cnt: 9 }] }))));
      return true;
    }
    if (cmd === 43) {
      const col = await reader.readString();
      const name = await reader.readString();
      deleted = { col, name };
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.alloc(0)));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });
  try {
    await client.connect();
    const created = await client.rollupCreate("sales", {
      name: "rev_by_day",
      group_by: ["day"],
      metrics: [{ alias: "cnt", func: "count", field: "*" }],
    });
    assert.equal(created.id, 5);
    assert.equal(created.state, "ready");
    assert.equal(capturedSpec.col, "sales");

    const list = await client.rollupList("sales");
    assert.equal(list.length, 1);
    assert.equal(list[0].name, "rev_by_day");

    const rows = await client.rollupQuery("sales", "rev_by_day", {
      having: { cnt: { $gte: 1 } },
      limit: 5,
    });
    assert.equal(rows.length, 1);
    assert.equal(rows[0].day, "2026-12-27");
    assert.equal(capturedQuery.name, "rev_by_day");

    await client.rollupDelete("sales", "rev_by_day");
    assert.deepEqual(deleted, { col: "sales", name: "rev_by_day" });
  } finally {
    client.close();
    await srv.close();
    certs.cleanup();
  }

  const calls = [];
  const edge = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.fake.tok",
    fetch: async (url, init) => {
      const headers = init.headers || {};
      calls.push({ url: String(url), method: init.method, pref: headers["X-LunaDB-Read-Preference"], minLsn: headers["X-LunaDB-Min-LSN"] });
      if (init.method === "POST" && String(url).endsWith("/rollups")) {
        return new Response(JSON.stringify({ ok: true, rollup: { id: 5, name: "rev_by_day", state: "ready", metrics: [] } }), { status: 200, headers: { "Content-Type": "application/json" } });
      }
      if (init.method === "GET" && String(url).endsWith("/rollups")) {
        return new Response(JSON.stringify({ ok: true, rollups: [{ id: 5, name: "rev_by_day", state: "ready", metrics: [] }] }), { status: 200, headers: { "Content-Type": "application/json" } });
      }
      if (init.method === "POST" && String(url).endsWith("/query")) {
        return new Response(JSON.stringify({ ok: true, results: [{ day: "2026-12-27", cnt: 9 }] }), { status: 200, headers: { "Content-Type": "application/json" } });
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "Content-Type": "application/json" } });
    },
  });
  edge.observeLsn(55);
  const hc = await edge.rollupCreate("sales", { name: "rev_by_day", metrics: [{ alias: "cnt", func: "count", field: "*" }] });
  assert.equal(hc.state, "ready");
  const hl = await edge.rollupList("sales");
  assert.equal(hl.length, 1);
  const hq = await edge.rollupQuery("sales", "rev_by_day", {}, { readPreference: "secondaryPreferred" });
  assert.equal(hq[0].cnt, 9);
  assert.equal(calls[2].pref, "secondaryPreferred");
  assert.equal(calls[2].minLsn, "55");
  // Top-level body.read_preference / body.min_lsn must also map to causal HTTP headers.
  await edge.rollupQuery("sales", "rev_by_day", { read_preference: "secondaryPreferred", min_lsn: 88 });
  assert.equal(calls[3].pref, "secondaryPreferred");
  assert.equal(calls[3].minLsn, "88");
  await edge.rollupDelete("sales", "rev_by_day");
  assert.equal(calls[4].method, "DELETE");
});

test("Block B parity: HTTP client collectionSchemaGet sends Authorization and returns schema or null on 404", async () => {
  const seenAuth = [];
  const schemaEdge = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.fake.tok",
    fetch: async (_url, init) => {
      seenAuth.push(init.headers?.Authorization);
      const body = JSON.parse(String(init.body || "{}"));
      assert.equal(body.op, "schema_get");
      if (body.collection === "missing") {
        return new Response(JSON.stringify({ ok: false, code: "ERR_NOT_FOUND", error: "schema not found" }), { status: 404, headers: { "Content-Type": "application/json" } });
      }
      return new Response(JSON.stringify({ ok: true, schema: { mode: "strict", required: ["email"], properties: { email: { type: "string" } } } }), { status: 200, headers: { "Content-Type": "application/json" } });
    },
  });
  const got = await schemaEdge.collectionSchemaGet("users");
  assert.equal(got.mode, "strict");
  assert.deepEqual(got.required, ["email"]);
  const missing = await schemaEdge.collectionSchemaGet("missing");
  assert.equal(missing, null);
  assert.deepEqual(seenAuth, ["Bearer v2.fake.tok", "Bearer v2.fake.tok"]);
});

test("Wave 2 (P1-61): parseLunaDBURI preserves explicit :443 port", () => {
  const host443 = parseLunaDBURI("lunadb://alice:pass@ep-abc.lunadb.cloud:443/prod");
  assert.equal(host443.host, "ep-abc.lunadb.cloud");
  assert.equal(host443.port, 443);
  assert.equal(host443.database, "prod");

  const ipv6443 = parseLunaDBURI("lunadbs://[::1]:443/tenant?token=v2.tok");
  assert.equal(ipv6443.host, "::1");
  assert.equal(ipv6443.port, 443);
  assert.equal(ipv6443.database, "tenant");
});

test("Wave 2 (P1-60): requestJson propagates mid-body abort, rejects malformed 200 JSON, and retries 202 Accepted", async () => {
  // 1. Mid-body abort/error must propagate instead of silently resolving to {}
  const midBodyErrClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    maxWakeRetries: 0,
    fetch: async (_url, init) => {
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('{"ok":tr'));
          const timer = setTimeout(() => {
            const err = new Error("mid-body reset");
            err.name = "AbortError";
            controller.error(err);
          }, 10);
          init.signal?.addEventListener("abort", () => {
            clearTimeout(timer);
            controller.error(init.signal.reason || new Error("aborted"));
          });
        },
      });
      return new Response(stream, {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    },
  });
  await assert.rejects(
    () => midBodyErrClient.collectionList(),
    (err) => err.message === "mid-body reset",
  );

  // 2. Malformed 200 OK JSON throws retryable 502 ERR_UPSTREAM_DECODE
  const badJsonClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    maxWakeRetries: 0,
    fetch: async () =>
      new Response("<html>bad gateway</html>", {
        status: 200,
        headers: { "Content-Type": "text/html" },
      }),
  });
  await assert.rejects(
    () => badJsonClient.collectionList(),
    (err) =>
      err instanceof LunaDBHttpError &&
      err.httpStatus === 502 &&
      err.code === "ERR_UPSTREAM_DECODE" &&
      err.retryable === true,
  );

  // 3. 202 Accepted retries as ERR_ENDPOINT_WAKING instead of returning {}
  let attempts = 0;
  const wake202Client = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    maxWakeRetries: 2,
    fetch: async () => {
      attempts++;
      if (attempts === 1) {
        return new Response("", { status: 202, statusText: "Accepted" });
      }
      return new Response(JSON.stringify({ ok: true, collections: ["awake"] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    },
  });
  const cols = await wake202Client.collectionList();
  assert.deepEqual(cols, ["awake"]);
  assert.equal(attempts, 2);

  // Exhausted 202 throws ERR_ENDPOINT_WAKING
  const wakeFailClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    maxWakeRetries: 0,
    fetch: async () => new Response(JSON.stringify({ status: "waking" }), { status: 202 }),
  });
  await assert.rejects(
    () => wakeFailClient.collectionList(),
    (err) =>
      err instanceof LunaDBHttpError &&
      err.httpStatus === 202 &&
      err.code === ERR_ENDPOINT_WAKING &&
      err.retryable === true,
  );
});

test("Wave 2 (P1-62 & P3-02): read docs with commit_lsn do not poison lastSeenWriteLsn; write MutationResult carries commitLsn", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 9) {
      await reader.readString();
      await reader.readString();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(BSON.serialize({ _id: "d1", commit_lsn: 999999999 })),
        ),
      );
      return true;
    }
    if (cmd === 40) {
      await reader.readString();
      const cnt = (await reader.readExact(4)).readUInt32LE(0);
      for (let i = 0; i < cnt; i++) await reader.readString();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              results: [{ _id: "d1", doc: { _id: "d1", commit_lsn: 888888888 } }],
              missing: [],
            }),
          ),
        ),
      );
      return true;
    }
    if (cmd === 8) {
      await reader.readString();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(101) }))));
      return true;
    }
    if (cmd === 15) {
      await reader.readString();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ failed_keys: ["miss"], commit_lsn: Long.fromNumber(102) }))));
      return true;
    }
    if (cmd === 10) {
      await reader.readString();
      await reader.readString();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(103) }))));
      return true;
    }
    if (cmd === 13) {
      await reader.readString();
      const cnt = (await reader.readExact(4)).readUInt32LE(0);
      for (let i = 0; i < cnt; i++) await reader.readString();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(104) }))));
      return true;
    }
    if (cmd === 16) {
      await reader.readString();
      await reader.readBytes();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(105) }))));
      return true;
    }
    if (cmd === 17) {
      await reader.readString();
      await reader.readBytes();
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ commit_lsn: Long.fromNumber(106) }))));
      return true;
    }
    if (cmd === 6) {
      await reader.readString();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK",
          Buffer.from(
            BSON.serialize({
              list: ["idx_email"],
              specs: [{ name: "idx_email", fields: [{ field: "email", direction: "asc" }], unique: true }],
            }),
          ),
        ),
      );
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    poolSize: 1,
  });

  try {
    await client.connect();
    const got = await client.collectionItemGet("docs", "d1");
    assert.equal(got.found, true);
    assert.equal(got.value.commit_lsn, 999999999);
    assert.equal(client.sessionLsn(), 0, "Read document commit_lsn must not poison sessionLsn");

    const mg = await client.collectionItemGetMany("docs", ["d1"]);
    assert.equal(mg.documents.d1.commit_lsn, 888888888);
    assert.equal(client.sessionLsn(), 0);

    const sm = await client.collectionItemSetMany("docs", [{ _id: "a" }]);
    assert.equal(sm.commitLsn, 101);
    assert.equal(client.sessionLsn(), 101);

    const um = await client.collectionItemUpdateMany("docs", [{ _id: "a", patch: { x: 1 } }]);
    assert.equal(um.commitLsn, 102);
    assert.deepEqual(um.failedKeys, ["miss"]);
    assert.equal(client.sessionLsn(), 102);

    const del = await client.collectionItemDelete("docs", "a");
    assert.equal(del.commitLsn, 103);
    assert.equal(client.sessionLsn(), 103);

    const dm = await client.collectionItemDeleteMany("docs", ["a"]);
    assert.equal(dm.commitLsn, 104);
    assert.equal(client.sessionLsn(), 104);

    const uw = await client.collectionUpdateWhere("docs", {}, { x: 2 });
    assert.equal(uw.commitLsn, 105);
    assert.equal(client.sessionLsn(), 105);

    const dw = await client.collectionDeleteWhere("docs", {});
    assert.equal(dw.commitLsn, 106);
    assert.equal(client.sessionLsn(), 106);

    const idxs = await client.collectionIndexList("docs");
    assert.deepEqual(idxs, ["idx_email"]);
    assert.equal(idxs.specs?.length, 1);
    assert.equal(idxs.specs?.[0].unique, true);
  } finally {
    client.close();
    await srv.close();
  }
});

test("Wave 2 (P1-63 HTTP): watch handles 202 waking, timeoutMs handshake stall, bare EOF error, ndjson, end status mapping, and 401 re-auth without consuming wakeAttempt", async () => {
  const enc = new TextEncoder();

  // 1. 202 Accepted retries + 401 re-auth does not burn wakeAttempt + format: "ndjson"
  let calls = 0;
  let authCalls = 0;
  const ndjsonClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    username: "u",
    password: "p",
    token: "v2.expired",
    maxWakeRetries: 1,
    fetch: async (url, init) => {
      if (url.endsWith("/v1/auth/token")) {
        authCalls++;
        return new Response(
          JSON.stringify({ ok: true, token: "v2.fresh", username: "u", expires_at: "2099-01-01T00:00:00Z" }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      calls++;
      if (calls === 1) {
        return new Response(
          JSON.stringify({ ok: false, code: "ERR_AUTH_INVALID", error: "expired" }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      }
      if (calls === 2) {
        assert.equal(init.headers.Authorization, "Bearer v2.fresh");
        return new Response("", { status: 202, statusText: "Accepted" });
      }
      const body = new ReadableStream({
        start(c) {
          c.enqueue(enc.encode('{"type":"ready","resume_token":"rt-1"}\n'));
          c.enqueue(enc.encode('{"id":"ev-1","operation_type":"insert","cluster_id":"c","term":1,"lsn":7,"timestamp":"2026-12-28T00:00:00Z","collection":"items","document_key":"i1"}\n'));
          c.enqueue(enc.encode('{"type":"end","code":"WATCH_AWAIT_COMPLETED"}\n'));
          c.close();
        },
      });
      return new Response(body, {
        status: 200,
        headers: { "Content-Type": "application/x-ndjson" },
      });
    },
  });
  const ndjsonEvents = [];
  for await (const ev of ndjsonClient.watch({ format: "ndjson", collections: ["items"] })) {
    ndjsonEvents.push(ev);
  }
  assert.equal(authCalls, 1);
  assert.equal(calls, 3);
  assert.equal(ndjsonEvents.length, 1);
  assert.equal(ndjsonEvents[0].document_key, "i1");

  // 2. Handshake timeoutMs aborts stalled watch openOnce()
  const stallClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    maxWakeRetries: 0,
    fetch: async (_url, init) =>
      await new Promise((_resolve, reject) => {
        init.signal?.addEventListener("abort", () => reject(init.signal.reason), { once: true });
      }),
  });
  const t0 = Date.now();
  await assert.rejects(
    async () => {
      for await (const _ of stallClient.watch({ timeoutMs: 60 })) {
        // unreachable
      }
    },
    (err) => err instanceof LunaDBHttpError && err.code === ERR_TIMEOUT && err.httpStatus === 504,
  );
  assert.ok(Date.now() - t0 < 500);

  // 3. Unexpected bare EOF errors with ERR_WATCH_DISCONNECTED
  const eofClient = new LunaDBHttpClient({
    baseUrl: "https://edge.lunadb.local:8443",
    token: "v2.tok",
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(c) {
            c.enqueue(enc.encode('event: ready\ndata: {"resume_token":"r1"}\n\n'));
            c.close();
          },
        }),
        { status: 200, headers: { "Content-Type": "text/event-stream" } },
      ),
  });
  await assert.rejects(
    async () => {
      for await (const _ of eofClient.watch({ format: "sse", autoReconnect: false })) {
        // unreachable
      }
    },
    (err) =>
      err instanceof LunaDBHttpError &&
      err.httpStatus === 503 &&
      err.code === "ERR_WATCH_DISCONNECTED" &&
      err.retryable === true,
  );

  // 4. end frame status mapping (ERR_AUTH_INVALID -> 401, ERR_RESUME_TOKEN_EXPIRED -> 410)
  for (const [code, expectedStatus] of [
    ["ERR_AUTH_INVALID", 401],
    [ERR_RESUME_TOKEN_EXPIRED, 410],
  ]) {
    const statusClient = new LunaDBHttpClient({
      baseUrl: "https://edge.lunadb.local:8443",
      token: "v2.tok",
      fetch: async () =>
        new Response(
          new ReadableStream({
            start(c) {
              c.enqueue(enc.encode(`event: end\ndata: {"code":"${code}","error":"ended","retryable":false}\n\n`));
              c.close();
            },
          }),
          { status: 200, headers: { "Content-Type": "text/event-stream" } },
        ),
    });
    await assert.rejects(
      async () => {
        for await (const _ of statusClient.watch({ format: "sse" })) {
          // unreachable
        }
      },
      (err) => err instanceof LunaDBHttpError && err.code === code && err.httpStatus === expectedStatus,
    );
  }
});

test("Wave 2 (P1-63 L4): watch early close(), client.close() teardown, and abrupt disconnect error", async () => {
  let dropAfterAck = false;
  let stallWatchAck = false;
  let ackedSockets = 0;

  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 39) {
      await reader.readBytes();
      if (stallWatchAck) {
        await new Promise((r) => socket.once("close", r));
        return false;
      }
      ackedSockets++;
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK: active",
          Buffer.from(BSON.serialize({ resume_token: "rt-l4", term: 1, lsn: 1 })),
        ),
      );
      if (dropAfterAck) {
        setTimeout(() => socket.destroy(), 20);
        return true;
      }
      await new Promise((r) => socket.once("close", r));
      return false;
    }
    return false;
  });

  // 1. Early close() during stalled handshake terminates cleanly without hanging
  stallWatchAck = true;
  const c1 = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
  });
  try {
    const cs1 = c1.watch();
    await new Promise((r) => setTimeout(r, 30));
    await cs1.close();
    const reader1 = cs1.stream.getReader();
    const end1 = await reader1.read();
    assert.equal(end1.done, true);
    reader1.releaseLock();
  } finally {
    c1.close();
  }

  // 2. client.close() tears down open active watcher with LunaDBConnectionError
  stallWatchAck = false;
  dropAfterAck = false;
  const c2 = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
  });
  const cs2 = c2.watch();
  await cs2.ready;
  assert.ok(ackedSockets >= 1);
  const readPromise2 = (async () => {
    for await (const _ of cs2) {
      // wait for close error
    }
  })();
  c2.close();
  await assert.rejects(
    readPromise2,
    (err) => err instanceof LunaDBConnectionError && err.message.includes("closed"),
  );

  // 3. Abrupt disconnect without autoReconnect errors stream with LunaDBConnectionError
  dropAfterAck = true;
  const c3 = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
  });
  try {
    await assert.rejects(
      async () => {
        for await (const _ of c3.watch({ autoReconnect: false })) {
          // wait for abrupt EOF
        }
      },
      (err) => err instanceof LunaDBConnectionError,
    );
  } finally {
    c3.close();
    await srv.close();
  }
});

test("Wave 2 (P1-66 / P2 / P3): ERR_SYNC_QUORUM_UNAVAILABLE, read_preference primary override, X-LunaDB-Endpoint, and HTTP rpc wrappers", async () => {
  // Error code exports & predicates
  assert.equal(ERR_SYNC_QUORUM_UNAVAILABLE, "ERR_SYNC_QUORUM_UNAVAILABLE");
  assert.equal(ERR_BAD_COMMAND, "ERR_BAD_COMMAND");
  assert.equal(ERR_NOT_FOUND, "ERR_NOT_FOUND");
  assert.equal(HTTP_ERR_SYNC_QUORUM_UNAVAILABLE, "ERR_SYNC_QUORUM_UNAVAILABLE");
  assert.equal(HTTP_ERR_BAD_COMMAND, "ERR_BAD_COMMAND");
  assert.equal(HTTP_ERR_NOT_FOUND, "ERR_NOT_FOUND");
  assert.equal(HTTP_ERR_KEY_EXISTS, "ERR_KEY_EXISTS");
  assert.equal(HTTP_ERR_READ_ONLY_TX, "ERR_READ_ONLY_TX");

  const l4Err = new LunaDBError(STATUS_ERROR, "quorum unavailable", {
    code: ERR_SYNC_QUORUM_UNAVAILABLE,
    retryable: true,
  });
  assert.equal(l4Err.isSyncQuorumUnavailable(), true);
  assert.equal(l4Err.isFencedPrimary(), false);

  const httpErr = new LunaDBHttpError(503, HTTP_ERR_SYNC_QUORUM_UNAVAILABLE, "quorum unavailable", true);
  assert.equal(httpErr.isSyncQuorumUnavailable(), true);
  assert.equal(httpErr.isFencedPrimary(), false);

  // Explicit read_preference: "primary" override + X-LunaDB-Endpoint + rpc wrappers
  const seen = [];
  const edge = new LunaDBHttpClient({
    baseUrl: "https://gw.lunadb.local:8443",
    token: "v2.tok",
    endpoint: "ep-tenant-9",
    readPreference: "secondaryPreferred",
    fetch: async (url, init) => {
      const body = init.body ? JSON.parse(String(init.body)) : {};
      seen.push({ url: String(url), headers: { ...init.headers }, body });
      if (body.op === "index_list") {
        return new Response(
          JSON.stringify({ ok: true, indexes: ["idx_a"], index_specs: [{ name: "idx_a", fields: [{ field: "a" }] }] }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (body.op === "update_many") {
        return new Response(
          JSON.stringify({ ok: true, message: "ok", failed_keys: ["k2"], commit_lsn: 77 }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({ ok: true, results: [], message: "ok", commit_lsn: 78 }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });

  await edge.collectionQuery("items", { read_preference: "primary" });
  assert.equal(seen[0].headers["X-LunaDB-Endpoint"], "ep-tenant-9");
  assert.equal(seen[0].headers["X-LunaDB-Read-Preference"], undefined);

  const idxRes = await edge.collectionIndexList("items");
  assert.deepEqual(idxRes.indexes, ["idx_a"]);
  assert.equal(idxRes.indexSpecs.length, 1);

  await edge.collectionIndexDelete("items", "a");
  assert.equal(seen[2].body.op, "index_delete");
  assert.equal(seen[2].body.field, "a");

  const sm = await edge.collectionItemSetMany("items", [{ _id: "1" }]);
  assert.equal(seen[3].body.op, "set_many");
  assert.equal(sm.commitLsn, 78);

  const um = await edge.collectionItemUpdateMany("items", [{ _id: "1", patch: { x: 1 } }]);
  assert.equal(seen[4].body.op, "update_many");
  assert.deepEqual(um.failedKeys, ["k2"]);
  assert.equal(um.commitLsn, 77);

  const dm = await edge.collectionItemDeleteMany("items", ["1"]);
  assert.equal(seen[5].body.op, "delete_many");
  assert.equal(dm.commitLsn, 78);

  const uw = await edge.collectionUpdateWhere("items", {}, { x: 2 });
  assert.equal(seen[6].body.op, "update_where");
  assert.equal(uw.commitLsn, 78);

  const dw = await edge.collectionDeleteWhere("items", {});
  assert.equal(seen[7].body.op, "delete_where");
  assert.equal(dw.commitLsn, 78);

  await edge.rpc({ op: "collection_list" });
  assert.equal(seen[8].headers["X-LunaDB-Endpoint"], "ep-tenant-9");
});

test("Block 2.2 (L4 watch): mid-stream opts.signal abort rejects with abort error instead of resolving done", async () => {
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 39) {
      await reader.readBytes();
      socket.write(
        encodeResp(
          STATUS_OK,
          "OK: active",
          Buffer.from(BSON.serialize({ resume_token: "rt-abort", term: 1, lsn: 1 })),
        ),
      );
      await new Promise((r) => socket.once("close", r));
      return false;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
  });

  try {
    // 1. Default AbortController.abort() mid-stream rejects reader.read() with AbortError
    const ac1 = new AbortController();
    const cs1 = client.watch({ signal: ac1.signal });
    await cs1.ready;
    const reader1 = cs1.stream.getReader();
    const readP1 = reader1.read();
    ac1.abort();
    await assert.rejects(
      readP1,
      (err) => err === ac1.signal.reason && err.name === "AbortError",
    );
    reader1.releaseLock();

    // 2. Custom abort reason mid-stream rejects async iteration even when autoReconnect is true
    const customErr = new Error("caller-cancelled-watch");
    const ac2 = new AbortController();
    const cs2 = client.watch({ signal: ac2.signal, autoReconnect: true, maxReconnectAttempts: 3 });
    await cs2.ready;
    const iterP2 = (async () => {
      for await (const _ of cs2) {
        // wait for abort
      }
    })();
    ac2.abort(customErr);
    await assert.rejects(iterP2, (err) => err === customErr);
  } finally {
    client.close();
    await srv.close();
  }
});

test("Block 2.2 (readPreference): opts.readPreference 'primary' overrides body 'secondaryPreferred' without mutation (HTTP & L4)", async () => {
  // 1. HTTP client: collectionQueryPage + rollupQuery
  const seenHttp = [];
  const edge = new LunaDBHttpClient({
    baseUrl: "https://gw.lunadb.local:8443",
    token: "v2.tok",
    readPreference: "secondaryPreferred",
    fetch: async (url, init) => {
      seenHttp.push({
        url: String(url),
        headers: { ...init.headers },
        body: init.body ? JSON.parse(String(init.body)) : {},
      });
      return new Response(
        JSON.stringify({ ok: true, results: [] }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });

  const httpQueryObj = { filter: { status: "open" }, read_preference: "secondaryPreferred" };
  await edge.collectionQueryPage("orders", httpQueryObj, { readPreference: "primary" });
  assert.equal(seenHttp[0].headers["X-LunaDB-Read-Preference"], "primary");
  assert.equal(seenHttp[0].body.query.read_preference, "primary");
  assert.equal(httpQueryObj.read_preference, "secondaryPreferred", "caller query object must not be mutated");

  const httpRollupReq = { having: { cnt: { $gte: 1 } }, read_preference: "secondaryPreferred" };
  await edge.rollupQuery("sales", "rev_by_day", httpRollupReq, { readPreference: "primary" });
  assert.equal(seenHttp[1].headers["X-LunaDB-Read-Preference"], "primary");
  assert.equal(seenHttp[1].body.read_preference, "primary");
  assert.equal(httpRollupReq.read_preference, "secondaryPreferred", "caller rollup request must not be mutated");

  // 2. L4 client: collectionQueryPage + rollupQuery
  const seenL4 = [];
  const srv = await startMockTLSServer(certs, async (socket, reader, cmd) => {
    if (cmd === 18) return handleAuth(socket, reader);
    if (cmd === 12) {
      const col = await reader.readString();
      const qDoc = BSON.deserialize(await reader.readBytes());
      seenL4.push({ cmd, col, doc: qDoc });
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ results: [] }))));
      return true;
    }
    if (cmd === 44) {
      const col = await reader.readString();
      const name = await reader.readString();
      const qDoc = BSON.deserialize(await reader.readBytes());
      seenL4.push({ cmd, col, name, doc: qDoc });
      socket.write(encodeResp(STATUS_OK, "OK", Buffer.from(BSON.serialize({ results: [] }))));
      return true;
    }
    return false;
  });

  const client = new LunaDBClient({
    host: srv.host,
    port: srv.port,
    username: "admin",
    password: "adminpass",
    ca: certs.cert,
    readPreference: "secondaryPreferred",
  });

  try {
    const l4QueryObj = { filter: { status: "open" }, read_preference: "secondaryPreferred" };
    await client.collectionQueryPage("orders", l4QueryObj, { readPreference: "primary" });
    assert.equal(seenL4[0].cmd, 12);
    assert.equal(seenL4[0].doc.read_preference, "primary");
    assert.equal(l4QueryObj.read_preference, "secondaryPreferred", "caller query object must not be mutated");

    const l4RollupReq = { having: { cnt: { $gte: 1 } }, read_preference: "secondaryPreferred" };
    await client.rollupQuery("sales", "rev_by_day", l4RollupReq, { readPreference: "primary" });
    assert.equal(seenL4[1].cmd, 44);
    assert.equal(seenL4[1].doc.read_preference, "primary");
    assert.equal(l4RollupReq.read_preference, "secondaryPreferred", "caller rollup request must not be mutated");
  } finally {
    client.close();
    await srv.close();
  }
});
