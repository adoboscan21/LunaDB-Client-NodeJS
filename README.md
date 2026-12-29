# LunaDB Official Node.js, TypeScript & Edge Client (`lunadb-client` — `v3.3.0`)

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)

The official ESM/TypeScript connector for **LunaDB v3.3.0** (`v3.3.0`). Ships two complementary entry points in one package:

1. **`lunadb-client`** — Full-featured TLS 1.2+ binary protocol client for Node.js (`>= 20.19.0`) with `lunadb://` connection URI support (`new LunaDBClient("lunadb://...")` / `LunaDBClient.fromURI`), connection pooling, `maxIdleTimeMs` eviction, safe dead-socket read recovery, `TCP_NODELAY`, mandatory **Protocol v2** negotiation (`CmdHello`), atomic in-place operators (`collectionItemMutate`), demand-driven **Change Streams (`watch` -> `AsyncIterable` & Web `ReadableStream`)**, **BM25 Full-Text + HNSW Vector + RRF Hybrid Search**, causal read-after-write replica routing (`readPreference: "secondaryPreferred"` + `sessionLsn`), structured error codes, **MVCC Snapshot Isolation** (`begin` / `runInTx`), `AbortSignal` cancellation, and full `int64 > 2^53` fidelity.
2. **`lunadb-client/http`** — Ultra-lightweight pure-ESM HTTP/2 Edge client using standard `globalThis.fetch` and Web `ReadableStream` SSE Change Streams (`watch`) with **zero `node:*` built-in imports**, Scale-to-Zero wake-up retries (`maxWakeRetries`), causal `X-LunaDB-Min-LSN` propagation, and full compatibility with **Cloudflare Workers**, **Vercel Edge**, **Deno Deploy**, **Bun**, browsers, and Node.js 20+.

---

## Table of Contents

1. [Installation & Requirements](#1-installation--requirements)
2. [Connection, TLS, Fast-Auth, BSON & Pool (`lunadb-client`)](#2-connection-tls-fast-auth-bson--pool-lunadb-client)
3. [Complete API Reference with Runnable Examples](#3-complete-api-reference-with-runnable-examples)
   - [Collections, Industrial Indexes v2, Schemas & Maintenance](#collections-industrial-indexes-v2-schemas--maintenance)
   - [Single & Bulk CRUD](#single--bulk-crud)
   - [Query Engine, Keyset Cursors (`collectionQueryPage`), External Sort & EXPLAIN](#query-engine-keyset-cursors-collectionquerypage-external-sort--explain)
   - [BSON Type Fidelity & `int64 > 2^53`](#bson-type-fidelity--int64--253)
   - [MVCC Snapshot Isolation Transactions & `runInTx`](#mvcc-snapshot-isolation-transactions--runintx)
   - [Administration, RBAC, Fast-Auth Tokens & Backups](#administration-rbac-fast-auth-tokens--backups)
4. [Per-Call Timeouts, `AbortSignal` & Error Hierarchy](#4-per-call-timeouts-abortsignal--error-hierarchy)
5. [Serverless & Edge Client (`lunadb-client/http`)](#5-serverless--edge-client-lunadb-clienthttp)
6. [Build & Test Scripts](#6-build--test-scripts)

---

## 1. Installation & Requirements

- **Node.js `>= 20.19.0`** (ESM `"type": "module"`, TypeScript `moduleResolution: "NodeNext"`)

```bash
npm install lunadb-client
```

```ts
import {
  LunaDBClient,
  LunaDBError,
  LunaDBConnectionError,
  LunaDBTimeoutError,
  LunaDBProtocolError,
  ERR_MVCC_CONFLICT,
  ERR_UNIQUE_VIOLATION,
  ERR_SCHEMA_VIOLATION,
  ERR_READ_ONLY_REPLICA,
  ERR_QUOTA_EXCEEDED,
  ERR_RATE_LIMITED,
  ERR_TENANT_SUSPENDED,
  ERR_ENDPOINT_WAKING,
  ERR_FENCED_PRIMARY,
  parseLunaDBURI,
  Long,
  Binary,
} from "lunadb-client";
```

---

## 2. Connection, TLS, Fast-Auth, BSON & Pool (`lunadb-client`)

### Connecting via `lunadb://` URI (`new LunaDBClient(uri)` / `LunaDBClient.fromURI`)

Both `lunadb://` and `lunadbs://` strictly enforce TLS 1.2+, support IPv6 literals (`[::1]`), and redact credentials and tokens on errors:

```ts
import { LunaDBClient } from "lunadb-client";

const client = LunaDBClient.fromURI(
  "lunadb://admin:CHANGE_ME@ep-abc123.us-east-1.lunadb.cloud:5876/default?poolSize=16&maxIdleTime=60s&connectTimeout=5s",
);
await client.connect();
```

### `LunaDBClientOptions` Reference

| Option | Type | Default | Description |
|---|---|---|---|
| `host` | `string` | *(required)* | Server hostname, IPv4, or literal IPv6 address (e.g., `"::1"`). |
| `port` | `number` | `5876` | Server port. |
| `database` | `string` | `""` | Optional target database/namespace announced during `CmdHello`. |
| `username` | `string` | `""` | Username for `CmdAuthenticate`. |
| `password` | `string` | `""` | Password for `CmdAuthenticate` (max 72 UTF-8 bytes for `bcrypt`). |
| `token` | `string` | `""` | Optional Fast-Auth HMAC-SHA256 session token (uses `CmdAuthToken` instead of `username`/`password`). |
| `serverCertPath` | `string \| null` | `null` | Path to a PEM server/CA certificate file (uses OS Root CAs when omitted). |
| `ca` | `string \| Buffer \| Array<string \| Buffer>` | `undefined` | In-memory PEM CA certificate(s) (takes precedence over `serverCertPath`). |
| `servername` | `string` | `host` | Explicit TLS SNI / certificate hostname override. |
| `rejectUnauthorized` | `boolean` | `true` | Enforce strict TLS 1.2+ certificate verification (set `false` for local testing only). |
| `poolSize` | `number` | `100` | Maximum concurrent pooled TLS sockets (`socket.setNoDelay(true)` enabled automatically). |
| `maxIdleTimeMs` | `number` | `60000` | Evicts pooled idle sockets unused longer than this duration in ms (`<= 0` disables). |
| `wakeRetryAttempts` | `number` | `3` | Bounded backoff retries when handshake receives `ERR_ENDPOINT_WAKING` (`<= 0` disables). |
| `connectTimeoutMs` | `number` | `10000` | Timeout covering TCP connect, TLS handshake, `HELLO`, and `AUTH`. |
| `requestTimeoutMs` | `number` | `30000` | Default per-command request timeout in ms. |
| `acquireTimeoutMs` | `number` | `10000` | Maximum wait for an available pool slot when all connections are busy. |
| `bsonSerializeOptions` | `SerializeOptions` | `{ ignoreUndefined: true }` | Options forwarded to `BSON.serialize`. |
| `bsonDeserializeOptions` | `DeserializeOptions` | `{ promoteLongs: true }` | Options forwarded to `BSON.deserialize` (set `{ useBigInt64: true }` for native `bigint`). |

### Connecting & Inspecting Server Info

```ts
import { LunaDBClient } from "lunadb-client";

const client = new LunaDBClient({
  host: "localhost",
  port: 5876,
  username: "admin",
  password: "CHANGE_ME_STRONG_ADMIN_PASSWORD",
  serverCertPath: "./certificates/server.crt",
  poolSize: 16,
  connectTimeoutMs: 5000,
  requestTimeoutMs: 30000,
});

await client.connect();
console.log("Authenticated:", client.isAuthenticatedSession, "User:", client.authenticatedUser);
console.log("Server Info:", client.serverInfo);

// ... execute commands ...

client.close();
```

---

## 3. Complete API Reference with Runnable Examples

### Collections, Industrial Indexes v2, Schemas & Maintenance

```ts
// Collections
await client.collectionCreate("orders");
const collections = await client.collectionList();

// Single-field ascending index (online 3-phase backfill)
await client.collectionIndexCreate("orders", "customer_id");
const indexes = await client.collectionIndexList("orders");

// Industrial v2 indexes via collectionIndexCreateEx:
// 1. Composite UNIQUE + Covering Index (org ASC, score DESC, INCLUDE email)
await client.collectionIndexCreateEx("orders", {
  name: "idx_org_score_cov",
  fields: [
    { field: "org", direction: "asc" },
    { field: "score", direction: "desc" },
  ],
  unique: true,
  include: ["email"],
});

// 2. Multikey array index, Partial filter index, and TTL index
await client.collectionIndexCreateEx("orders", {
  name: "idx_tags",
  fields: [{ field: "tags", direction: "asc" }],
  multikey: true,
});
await client.collectionIndexCreateEx("orders", {
  name: "idx_active_amount",
  fields: [{ field: "amount", direction: "asc" }],
  partial_filter: { field: "active", op: "=", value: true },
});
await client.collectionIndexCreateEx("sessions", {
  name: "idx_session_ttl",
  fields: [{ field: "expires_at", direction: "asc" }],
  ttl_seconds: 86400,
});

// Optional strict BSON schema validation (pass null to clear)
await client.collectionSchemaSet("orders", {
  mode: "strict",
  required: ["customer_id", "amount"],
  properties: {
    customer_id: { type: "string" },
    status: { type: "string", enum: ["open", "paid", "void"] },
    amount: { type: "number", min: 0 },
  },
  additional_properties: false,
});
const schema = await client.collectionSchemaGet("orders");

// Optimizer statistics (_stats) and LSM compaction (root only)
const stats = await client.collectionAnalyze("orders");
await rootClient.compact("orders"); // omit collection name to compact entire DB

// Cleanup
await client.collectionIndexDelete("orders", "idx_tags");
await client.collectionDelete("temp_collection");
```

---

### Single & Bulk CRUD

```ts
interface Order {
  _id?: string;
  customer_id: string;
  status: string;
  amount: number;
}

// Set (MustNotExist; omit key to auto-generate UUID v4)
const created = await client.collectionItemSet<Order>(
  "orders",
  { customer_id: "cust-1", status: "open", amount: 149.99 },
  "ord-100",
);

// Get: returns { found: false, value: null, message } on NOT_FOUND instead of throwing
const res = await client.collectionItemGet<Order>("orders", "ord-100");
if (res.found) {
  console.log("Loaded:", res.value);
}

// Partial Update (returns MutationResult with updated document in res.data)
const updated = await client.collectionItemUpdate<Order>("orders", "ord-100", { status: "paid" });
console.log(updated.message, updated.data);

// Bulk SetMany, UpdateMany (inspect failedKeys), DeleteMany
await client.collectionItemSetMany("orders", [
  { _id: "ord-101", customer_id: "cust-1", status: "open", amount: 50 },
  { _id: "ord-102", customer_id: "cust-2", status: "open", amount: 75 },
]);

const bulkUpd = await client.collectionItemUpdateMany("orders", [
  { _id: "ord-101", patch: { status: "paid" } },
  { _id: "missing-id", patch: { status: "paid" } },
]);
console.log("Failed keys:", bulkUpd.failedKeys);

await client.collectionItemDeleteMany("orders", ["ord-101", "ord-102"]);

// Conditional UpdateWhere & DeleteWhere
await client.collectionUpdateWhere("orders", { filter: { field: "status", op: "=", value: "open" } }, { status: "expired" });
await client.collectionDeleteWhere("orders", { filter: { field: "status", op: "=", value: "expired" } });

// Root-only full collection stream & single delete
const allOrders = await rootClient.collectionItemList<Order>("orders");
await client.collectionItemDelete("orders", "ord-100");
```

---

### Query Engine, Keyset Cursors (`collectionQueryPage`), External Sort & EXPLAIN

```ts
// 1. Complex filter + ORDER BY + Projection + Keyset Cursor + QueryBudget options
const page1 = await client.collectionQueryPage<Order[]>("orders", {
  filter: {
    and: [
      { field: "status", op: "=", value: "paid" },
      { field: "amount", op: "between", value: [100, 5000] },
      { field: "meta.region", op: "in", value: ["us", "eu"] },
      { field: "code", op: "like", value: "ORD-%" },
      { field: "notes", op: "is not null" },
      { not: { field: "flagged", op: "=", value: true } },
    ],
  },
  order_by: [{ field: "amount", direction: "desc" }],
  limit: 20,
  projection: ["_id", "customer_id", "amount"],
  max_time_ms: 5000,
  allow_disk_use: true,
});

if (page1.nextCursor) {
  const page2 = await client.collectionQueryPage<Order[]>("orders", {
    filter: { field: "status", op: "=", value: "paid" },
    order_by: [{ field: "amount", direction: "desc" }],
    limit: 20,
    after_cursor: page1.nextCursor,
  });
  console.log("Page 2 rows:", page2.results.length);
}

// 2. COUNT(*) & DISTINCT (empty arrays are normalized to [] automatically)
const countObj = await client.collectionQuery<{ count: number }>("orders", {
  filter: { field: "status", op: "=", value: "paid" },
  count: true,
});
const distinctStatuses = await client.collectionQuery<string[]>("orders", { distinct: "status" });

// 3. GROUP BY + Aggregations + HAVING
const groups = await client.collectionQuery("orders", {
  group_by: ["status"],
  aggregations: {
    orders_count: { func: "count", field: "*" },
    total_amount: { func: "sum", field: "amount" },
    avg_amount: { func: "avg", field: "amount" },
    min_amount: { func: "min", field: "amount" },
    max_amount: { func: "max", field: "amount" },
  },
  having: { field: "orders_count", op: ">=", value: 10 },
});

// 4. 1-to-N Lookups (always returns an array in the "as" field)
const customersWithOrders = await client.collectionQuery("customers", {
  limit: 10,
  lookups: [{ from: "orders", localField: "_id", foreignField: "customer_id", as: "orders" }],
});

// 5. EXPLAIN plan
const plan = await client.collectionQuery("orders", {
  filter: { field: "code", op: "like", value: "ORD-%" },
  explain: true,
});
```

---

### BSON Type Fidelity & `int64 > 2^53`

- `BSON.serialize` defaults to `{ ignoreUndefined: true }` so optional TypeScript properties with `undefined` values are omitted cleanly.
- The package re-exports `Long`, `Binary`, `Int32`, `Double`, and `Timestamp` directly from `bson`.
- **Default (`promoteLongs: true`):** Integers within `±2^53 - 1` deserialize as standard JS `number`; values outside safe IEEE-754 precision deserialize cleanly as `bson.Long` without losing a single bit.
- **Opt-in native `bigint` (`useBigInt64: true`):** Pass `bsonDeserializeOptions: { useBigInt64: true }` in `LunaDBClientOptions` to receive 64-bit integers as native JavaScript `bigint` values. *(Note: standard `JSON.stringify()` throws on `bigint` unless you provide a replacer.)*

```ts
import { LunaDBClient, Long } from "lunadb-client";

const client = new LunaDBClient({
  host: "localhost",
  port: 5876,
  username: "admin",
  password: "CHANGE_ME_STRONG_ADMIN_PASSWORD",
  serverCertPath: "./certificates/server.crt",
  bsonDeserializeOptions: { useBigInt64: true },
});

await client.connect();
await client.collectionItemSet("ledger", { snowflake: Long.fromString("9007199254740993") }, "k1");
const { value } = await client.collectionItemGet("ledger", "k1");
console.log(value.snowflake === 9007199254740993n); // true
```

---

### MVCC Snapshot Isolation Transactions & `runInTx`

#### Automatic Conflict Retry (`runInTx`)

`runInTx` manages `begin`, `commit`, automatic `rollback` on error, and exponential jittered retry when concurrent transactions collide with `ERR_MVCC_CONFLICT`:

```ts
await client.runInTx(
  async (tx) => {
    const { value } = await tx.collectionItemGet("accounts", "acc-1");
    await tx.collectionItemUpdate("accounts", "acc-1", {
      balance: Number(value.balance) + 100,
    });
  },
  {
    txTimeoutMs: 10000,
    maxWriteBytes: 8 * 1024 * 1024,
    maxRetries: 6,
    baseBackoffMs: 10,
  },
);
```

#### Explicit Manual Transaction (`begin`)

```ts
const tx = await client.begin({ readOnly: false, txTimeoutMs: 15000, maxWriteBytes: 16 * 1024 * 1024 });
try {
  console.log("Tx ID:", tx.id);
  await tx.collectionItemSet("accounts", { balance: 500 }, "acc-2");
  const ryw = await tx.collectionItemGet("accounts", "acc-2"); // Read-Your-Own-Writes
  console.log("RYW found:", ryw.found);

  await tx.collectionItemSetMany("accounts", [{ _id: "acc-3", balance: 250 }]);
  await tx.collectionItemUpdateMany("accounts", [{ _id: "acc-3", patch: { balance: 300 } }]);
  await tx.collectionUpdateWhere("accounts", { filter: { field: "balance", op: "<", value: 0 } }, { flagged: true });
  await tx.collectionDeleteWhere("accounts", { filter: { field: "deleted", op: "=", value: true } });

  await tx.commit();
} catch (err) {
  await tx.rollback();
  throw err;
}
```

> **FIFO serialization & safety:** Concurrent calls on the same `Tx` (e.g., `Promise.all([tx.op1(), tx.op2()])`) are safely serialized over the dedicated transaction socket. Logical server errors keep the transaction open until explicit `rollback()`, while transport errors or server-side session closes reject all queued operations immediately without leaking sockets.

---

### Administration, RBAC, Fast-Auth Tokens & Backups

```ts
// Fast-Auth: issue an HMAC-SHA256 session token and connect another client without bcrypt overhead
const tok = await client.issueAuthToken(600);
const fastClient = new LunaDBClient({
  host: "localhost",
  port: 5876,
  token: tok.token,
  serverCertPath: "./certificates/server.crt",
});
await fastClient.connect();
fastClient.close();

// RBAC user management (requires root or _system:write)
await rootClient.userCreate("analytics", "StrongPass#2026", { orders: "read", customers: "read" });
await rootClient.userUpdate("analytics", { orders: "write" });
await rootClient.changeUserPassword("analytics", "RotatedPass#2026"); // root-only (localhost)
await rootClient.userDelete("analytics");

// Online non-blocking .tar.zst backup & SHA-256 verified restore (root only)
const backupRes = await rootClient.backup();
console.log(backupRes.message);
await rootClient.restore("backup_20261210_120000.tar.zst");
```

---

## 4. Per-Call Timeouts, `AbortSignal` & Error Hierarchy

Every async method accepts an optional `{ timeoutMs, signal }` (`OperationOptions`):

```ts
const ac = new AbortController();
setTimeout(() => ac.abort(), 2000);

await client.collectionQuery("orders", { limit: 100 }, { timeoutMs: 3000, signal: ac.signal });
```

### Error Classes

| Error Class | Key Properties | When Thrown |
|---|---|---|
| `LunaDBError` | `statusCode`, `status`, `serverMessage`, `code`, `retryable`, `details` | Any non-OK logical server response (including `STATUS_NOT_FOUND` on mutations, `collectionQuery`, and `collectionIndexList` — **only** `collectionItemGet` and `tx.collectionItemGet` return `{ found: false }` without throwing). |
| `LunaDBConnectionError` | `message`, `cause` | Socket disconnect, TLS error, closed client/transaction, or server disconnect on invalidated session. |
| `LunaDBTimeoutError` | `message` | Connect timeout, pool acquisition timeout, or per-request timeout. |
| `LunaDBProtocolError` | `message` | Wire framing violation or payload exceeding protocol limits. |

```ts
try {
  await client.collectionItemSet("users", { email: "dup@example.com" }, "u2");
} catch (err) {
  if (err instanceof LunaDBError) {
    if (err.isUniqueViolation()) console.log("Duplicate email!", err.details);
    if (err.isQuotaExceeded()) console.log("Quota exceeded:", err.details);
    if (err.isRateLimited()) console.log("Rate limited (retryable)");
    if (err.isTenantSuspended()) console.log("Instance suspended");
    if (err.isEndpointWaking()) console.log("Scale-to-zero endpoint waking");
    if (err.isFencedPrimary()) console.log("Primary lease fenced");
  }
}
```

---

## 5. Serverless & Edge Client (`lunadb-client/http`)

Import `lunadb-client/http` in **Cloudflare Workers**, **Vercel Edge**, **Deno Deploy**, **Bun**, browsers, or serverless functions targeting the standalone **`lunadb-api`** (`cmd/api`) HTTP/2 Edge gateway:

```ts
import { LunaDBHttpClient, LunaDBHttpError } from "lunadb-client/http";

const db = new LunaDBHttpClient({
  baseUrl: "https://ep-abc123.us-east-1.lunadb.cloud",
  username: "admin",
  password: "CHANGE_ME_STRONG_ADMIN_PASSWORD",
  defaultTimeoutMs: 10000,
  maxWakeRetries: 2, // Automatically retries 503 ERR_ENDPOINT_WAKING during Scale-to-Zero wake-up
});

// Exchange credentials once for a fast HMAC-SHA256 Bearer token (or pass `token` in constructor)
await db.authenticate(600);

const health = await db.health();
await db.collectionCreate("events");
await db.collectionItemSet("events", { type: "click", path: "/pricing" }, "evt-1");

const { found, value } = await db.collectionItemGet("events", "evt-1");
const page = await db.collectionQueryPage("events", {
  filter: { field: "type", op: "=", value: "click" },
  limit: 25,
});

await db.collectionIndexCreateEx("events", {
  name: "idx_type",
  fields: [{ field: "type", direction: "asc" }],
});
await db.collectionSchemaSet("events", { mode: "strict", required: ["type"] });
await db.collectionAnalyze("events");
```

---

## 6. Node-RED Integration (`node-red/`)

This package ships three production **Node-RED 4.x+** nodes with zero extra runtime dependencies and zero impact on standard Node.js or Serverless/Edge imports (`lunadb-client/http`):

- **`lunadb-config`** — Shared connection configuration (Persistent TLS L4 or Edge HTTPS `./http`) storing all secrets (`uri`, `username`, `password`, `token`, `ca`) strictly in Node-RED's encrypted credentials file.
- **`lunadb-operation`** — Point, batch, query (filter/BM25/HNSW/hybrid/`GROUP BY`), rollup, and schema/index/collection node using the modern `(msg, send, done)` lifecycle for full **Catch** and **Complete** node compatibility.
- **`lunadb-watch`** — Real-time Change Streams input node with automatic reconnection, `AbortController` teardown on Deploy, and durable `resume_token` persistence in `node.context()`.

### Installation in Node-RED

```bash
# From npm (or Git / local checkout) inside your Node-RED user directory (~/.node-red)
npm install lunadb-client
# Or from a local clone
npm install /path/to/LunaDB-Client-NodeJS
```

### Transport Notes (`lunadb-config`)

- **Persistent TLS (L4):** Uses pooled TLS 1.2+ connections with inline CA PEM support, SNI overrides, and `useBigInt64: true` decoding normalized cleanly by the configured BigInt policy (`safe` default, `string`, or `bigint`).
- **Serverless / Edge HTTPS (`./http`):** Stateless `fetch` transport supporting `health`, `X-LunaDB-Endpoint`, and `sse`/`ndjson` Change Streams. For self-signed HTTPS certificates, use **Persistent TLS (L4)** or set `NODE_EXTRA_CA_CERTS` on the Node-RED process.

### Industrial Batch Ingestion Pattern

```text
[MQTT / Modbus / Sensor] -> [join (array mode, e.g. 50 msgs or 2s)] -> [lunadb-operation: setMany]
```

Send an array of documents into `lunadb-operation` configured with `setMany` (or `[{ _id, patch }]` for `updateMany`, or `string[]` for `deleteMany`). Any `msg.operation`, `msg.collection`, `msg.key`, `msg.keys`, `msg.query`, `msg.rollupName`, `msg.mutateOptions`, `msg.readPreference`, `msg.minLsn`, `msg.timeoutMs`, or `msg.bigIntMode` property overrides the node configuration dynamically.

### Durable Change Streams (`lunadb-watch`)

With `Persist resume_token in node.context()` enabled (default), `lunadb-watch` stores `{ resumeToken, term, lsn, updatedAt }` under `lunadb_resume_state`. Configure Node-RED's `localfilesystem` context store in `settings.js` so streams survive full process restarts. The token is retained on re-deploy/restart (`removed === false`) and cleared only when the node is deleted from the flow (`removed === true`). By default, `ERR_RESUME_TOKEN_EXPIRED` fails safe and routes to **Catch** unless *Reset and restart from live tail* is enabled.

---

## 7. Build & Test Scripts

```bash
npm run build            # Compile TypeScript -> lunadb-client.{js,d.ts} & http-client.{js,d.ts}
npm run typecheck        # Strict tsc --noEmit verification
npm run test:unit        # Isolated unit test suite (node:test, no external server required)
npm run test:nodered     # Automated Node-RED CJS->ESM, serialization, op & watch tests
npm run test:integration # End-to-end integration suite against a local LunaDB v3.3.0 server
npm pack --dry-run       # Inspect clean ESM + node-red/ tarball contents
```

---

## 8. License

Licensed under the **Apache License, Version 2.0** (`Copyright 2025-2026 Adonay Boscán`). See [LICENSE](LICENSE) for the full license text.
