# LunaDB Node.js / TypeScript Client SDK

The official asynchronous, connection-pooled, TypeScript-first Node.js client (`lunadb-client`) for **LunaDB** over its mandatory TLS 1.2+ Little-Endian BSON binary protocol. Implements **100% parity with all 27 server commands**, single-shard 1PC / multi-shard 2PC ACID transactions with Read-Your-Own-Writes, 1-to-N `lookups`, `EXPLAIN`, exact `int64 > 2^53` fidelity (`Long` or opt-in `BigInt`), per-call timeouts, and `AbortSignal`.

---

## Table of Contents

1. [Installation & Requirements](#1-installation--requirements)
2. [Connection, TLS, Login, BSON & Connection Pool](#2-connection-tls-login-bson--connection-pool)
3. [Complete Reference (All 27 Commands)](#3-complete-reference-all-27-commands)
   - [Collections & Secondary Indexes](#collections--secondary-indexes)
   - [Single & Bulk CRUD](#single--bulk-crud)
   - [Query Engine (Filters, Sorting, Aggregations, Lookups & `EXPLAIN`)](#query-engine-filters-sorting-aggregations-lookups--explain)
   - [BSON Type Fidelity & `int64 > 2^53`](#bson-type-fidelity--int64--253)
   - [ACID Transactions (`Tx`)](#acid-transactions-tx)
   - [User Administration, Backup & Restore](#user-administration-backup--restore)
4. [Per-Call Timeouts, `AbortSignal` & Error Hierarchy](#4-per-call-timeouts-abortsignal--error-hierarchy)
5. [Build & Test Scripts](#5-build--test-scripts)

---

## 1. Installation & Requirements

- **Node.js `>= 20.19.0`** (aligned with `bson@^7.2.0`)
- **ES Modules (`"type": "module"`):** Shipped as native ESM with full TypeScript declarations (`exports` maps `import` -> `./lunadb-client.js` and `types` -> `./lunadb-client.d.ts`, compatible with TypeScript `"moduleResolution": "NodeNext"`).

```bash
npm install lunadb-client
```

Both named and default imports are supported:

```ts
import { LunaDBClient, Long, LunaDBError } from "lunadb-client";
// or: import LunaDBClient from "lunadb-client";
```

---

## 2. Connection, TLS, Login, BSON & Connection Pool

### `LunaDBClientOptions` Reference

| Option | Type | Default | Description |
|---|---|---|---|
| `host` | `string` | *(required)* | Server hostname, IPv4 (`"127.0.0.1"`), or IPv6 literal (`"::1"`). |
| `port` | `number` | *(required)* | Server TCP/TLS port (typically `5876`). |
| `username` | `string` | `""` | Account username (`<= 1024` UTF-8 bytes). |
| `password` | `string` | `""` | Account password (`<= 72` UTF-8 bytes, matching server `bcrypt` ceiling). |
| `serverCertPath` | `string \| null` | `null` | Filesystem path to a PEM-encoded CA or server certificate file. |
| `ca` | `string \| Buffer \| Array<string \| Buffer>` | `undefined` | In-memory PEM CA certificate(s); takes precedence over or combines cleanly without reading from disk. |
| `servername` | `string` | `undefined` | Explicit TLS SNI / hostname override for certificate verification. |
| `rejectUnauthorized` | `boolean` | `true` | Validates the server certificate chain against `ca`/`serverCertPath` or system CAs. **Keep `true` in production.** |
| `poolSize` | `number` | `5` | Maximum concurrent pooled authenticated TLS connections. |
| `connectTimeoutMs` | `number` | `10000` | Timeout in ms for TCP connect, TLS 1.2+ handshake, and `AUTH`. |
| `requestTimeoutMs` | `number` | `30000` | Default per-operation request timeout in ms (overridable per call via `OperationOptions`). |
| `acquireTimeoutMs` | `number` | `10000` | Maximum wait time in ms to acquire a connection slot when the pool is saturated. |
| `bsonSerializeOptions` | `SerializeOptions` | `{ ignoreUndefined: true }` | `bson` v7 serialization options (`ignoreUndefined: true` is applied by default so `undefined` fields are omitted rather than stored as `null`). |
| `bsonDeserializeOptions` | `DeserializeOptions` | `{ promoteLongs: true }` | `bson` v7 deserialization options. Passing `{ useBigInt64: true }` opts into native `BigInt` decoding for 64-bit integers. |

> **Backwards Compatibility:** The legacy positional constructor `new LunaDBClient(host, port, username?, password?, serverCertPath?, rejectUnauthorized?, poolSize?)` remains supported, though the options-object constructor is recommended for new code.

### End-to-End Quick Start

```ts
import { LunaDBClient } from "lunadb-client";

const client = new LunaDBClient({
  host: "127.0.0.1", // Supports IPv4, DNS hostnames, and IPv6 literals ("::1")
  port: 5876,
  username: "admin",
  password: "adminpass",
  serverCertPath: "./certificates/server.crt",
  rejectUnauthorized: true,
  poolSize: 10,
  connectTimeoutMs: 10_000,
  requestTimeoutMs: 30_000,
  acquireTimeoutMs: 10_000,
});

await client.connect();
console.log(
  `Authenticated=${client.isAuthenticatedSession}, user=${client.authenticatedUser}`,
);

try {
  await client.collectionCreate("users");
  const created = await client.collectionItemSet("users", {
    name: "Elena",
    age: 30,
  });
  console.log("Created _id:", created._id);
} finally {
  // close() is synchronous (void): destroys idle and in-flight sockets immediately
  client.close();
}
```

### Pool & Transport Guarantees

- **Low latency (`TCP_NODELAY`):** Every TLS socket calls `socket.setNoDelay(true)` immediately after connecting, eliminating Nagle + Delayed ACK stalls on multi-step sequences such as transactions.
- **No unsafe retries:** Dead idle sockets are transparently replaced on acquisition, but commands are **never retried automatically after writing bytes to the socket**, preventing duplicate execution of non-idempotent writes.
- **Clean synchronous `close()`:** `client.close()` destroys all active, idle, and in-flight dialing sockets immediately, cancels pending timers, and rejects queued pool waiters with `LunaDBConnectionError`.

---

## 3. Complete Reference (All 27 Commands)

All public command methods on `LunaDBClient` and `Tx` are `async` (client-side validation failures always reject the returned `Promise` rather than throwing synchronously) and accept an optional trailing `opts?: OperationOptions` (`{ timeoutMs?: number; signal?: AbortSignal }`).

### Collections & Secondary Indexes

```ts
// Create a collection (auto-creates primary _id index)
await client.collectionCreate("orders");

// List accessible user collections
const collections: string[] = await client.collectionList();

// Create on-disk B-Tree secondary indexes (automatically backfilled across shards,
// including auxiliary _idx_ci_ index for O(1) per-shard LIKE 'prefix%')
await client.collectionIndexCreate("orders", "customer_id");
await client.collectionIndexCreate("orders", "amount");
await client.collectionIndexCreate("orders", "code");
await client.collectionIndexCreate("orders", "meta.tier");

// List indexed fields
const indexes: string[] = await client.collectionIndexList("orders");

// Drop an index or collection
await client.collectionIndexDelete("orders", "meta.tier");
await client.collectionDelete("temp_collection");
```

---

### Single & Bulk CRUD

> **Parameter Order Note:** `collectionItemSet(col, value, key = "", opts?)` takes `value` **before** the optional `key` (omitting `key` or passing `""` auto-generates a UUIDv4).

```ts
interface Order {
  _id?: string;
  customer_id: string;
  code: string;
  amount: number;
  status: string;
  meta?: { tier?: string; region?: string };
}

// Insert with explicit key (MustNotExist — throws LunaDBError if key exists)
const saved = await client.collectionItemSet<Order>(
  "orders",
  {
    customer_id: "cust_1",
    code: "ORD-100",
    amount: 249.95,
    status: "pending",
    meta: { tier: "gold", region: "EU" },
  },
  "ord_100",
);
console.log("Stored doc:", saved._id, saved.code);

// Insert with auto-generated UUID key
const autoSaved = await client.collectionItemSet<Order>("orders", {
  customer_id: "cust_1",
  code: "ORD-AUTO",
  amount: 50,
  status: "paid",
});
console.log("Auto _id:", autoSaved._id);

// Retrieve by key (never throws on STATUS_NOT_FOUND; returns { found, value, message })
const got = await client.collectionItemGet<Order>("orders", "ord_100");
if (got.found && got.value) {
  console.log("Retrieved:", got.value.code, got.value.amount);
}

// Shallow partial update (preserves _id & created_at, refreshes updated_at)
// Returns MutationResult<T> with { data, message, Message }
const updated = await client.collectionItemUpdate<Order>("orders", "ord_100", {
  status: "paid",
});
console.log("Updated doc:", updated.data);

// Delete single document
await client.collectionItemDelete("orders", "ord_100");

// SetMany: bulk sharded insert
await client.collectionItemSetMany<Order>("orders", [
  { _id: "ord_1", customer_id: "cust_1", code: "ORD-001", amount: 120, status: "paid" },
  { _id: "ord_2", customer_id: "cust_1", code: "ORD-002", amount: 350, status: "pending" },
  { _id: "ord_3", customer_id: "cust_2", code: "ORD-003", amount: 80, status: "cancelled" },
]);

// UpdateMany: returns MutationResult with optional failedKeys: string[]
const updMany = await client.collectionItemUpdateMany<Order>("orders", [
  { _id: "ord_2", patch: { status: "paid" } },
  { _id: "missing_id", patch: { status: "paid" } },
]);
console.log("Failed keys:", updMany.failedKeys); // ["missing_id"]

// UpdateWhere & DeleteWhere (server streams in bounded 10k-key chunks)
await client.collectionUpdateWhere<Order>(
  "orders",
  { filter: { field: "status", op: "=", value: "pending" } },
  { status: "expired" },
);

await client.collectionDeleteWhere("orders", {
  filter: { field: "status", op: "=", value: "cancelled" },
});

// DeleteMany: up to 100,000 keys per call
await client.collectionItemDeleteMany("orders", ["ord_1", "ord_2"]);

// CollectionItemList (root only): streams every document in a collection
const allOrders = await rootClient.collectionItemList<Order>("orders");
console.log("All orders count:", allOrders.length);
```

---

### Query Engine (Filters, Sorting, Aggregations, Lookups & `EXPLAIN`)

`collectionQuery<T>(col, query, opts?)` unwraps `results` directly and normalizes empty/null results (`null` or `undefined`) to `[]`.

- **11 leaf operators:** `"="`, `"!="`, `">"`, `">="`, `"<"`, `"<="`, `"like"` (case-insensitive; `%` is the multi-character wildcard; **`_` is matched literally**), `"in"`, `"between"`, `"is null"`, `"is not null"`.
- **3 logical operators:** `"and"`, `"or"`, `"not"` (no `$` prefix).
- **Pagination defaults:** Document queries omitting `limit` default to (and cap at) `1000` rows; explicit `limit: 0` returns `[]`.

#### Compound Filters, Dot-Notation, Sorting, Pagination & Projection

```ts
const rows = await client.collectionQuery<Order[]>("orders", {
  filter: {
    and: [
      { field: "code", op: "like", value: "ord-%" },
      { field: "amount", op: "between", value: [100, 1000] },
      { field: "meta.tier", op: "in", value: ["gold", "platinum"] },
      {
        or: [
          { field: "status", op: "=", value: "paid" },
          { field: "priority", op: "is not null" },
        ],
      },
      {
        not: { field: "notes", op: "is null" },
      },
    ],
  },
  order_by: [{ field: "amount", direction: "desc" }],
  limit: 25,
  offset: 0,
  projection: ["_id", "code", "amount", "meta.tier"], // _id included only when listed
});
```

#### `COUNT(*)`, `DISTINCT`, `GROUP BY`, All 5 Aggregations & `HAVING`

```ts
// COUNT(*) returns { count: number }
const countRes = await client.collectionQuery<{ count: number }>("orders", {
  filter: { field: "status", op: "=", value: "paid" },
  count: true,
});
console.log("Paid orders:", countRes.count);

// DISTINCT
const statuses = await client.collectionQuery<string[]>("orders", {
  distinct: "status",
  order_by: [{ field: "status", direction: "asc" }],
});

// GROUP BY + count / sum / avg / min / max + HAVING
const stats = await client.collectionQuery<Array<Record<string, any>>>("orders", {
  group_by: ["status"],
  aggregations: {
    order_count: { func: "count", field: "*" },
    total_sales: { func: "sum", field: "amount" },
    avg_amount:  { func: "avg", field: "amount" },
    min_amount:  { func: "min", field: "amount" },
    max_amount:  { func: "max", field: "amount" },
  },
  having: { field: "total_sales", op: ">=", value: 500 },
  order_by: [{ field: "total_sales", direction: "desc" }],
});
```

#### 1-to-N `lookups` (Single & Chained Joins) & `EXPLAIN`

Every lookup stage always returns an **array** (`[]` if unmatched) under `as`.

```ts
// Chained 1-to-N lookup: orders -> customers -> regions
const joined = await client.collectionQuery<any[]>("orders", {
  filter: { field: "status", op: "=", value: "paid" },
  lookups: [
    {
      from: "customers",
      localField: "customer_id",
      foreignField: "_id",
      as: "customer_docs",
    },
    {
      from: "regions",
      localField: "customer_docs.region_id",
      foreignField: "_id",
      as: "region_docs",
    },
  ],
  limit: 20,
});
console.log("First joined customer:", joined[0]?.customer_docs[0]);

// EXPLAIN execution plan
const plans = await client.collectionQuery<Array<Record<string, any>>>("orders", {
  filter: { field: "code", op: "like", value: "ORD-00%" },
  explain: true,
});
console.log("Execution plan:", plans[0]);
```

---

### BSON Type Fidelity & `int64 > 2^53`

- **Default `ignoreUndefined: true`:** Enabled automatically in `BSON.serialize` so optional `undefined` properties in queries, inserts, and patches are omitted instead of stored as `null`.
- **Re-exported BSON types:** `lunadb-client` re-exports `Long`, `Binary`, `Int32`, `Double`, and `Timestamp` directly from `bson` v7 so applications never suffer dual-package BSON mismatches.
- **Exact `int64 > 2^53` (Default vs Opt-In `BigInt`):**
  - When **writing**, both native `BigInt` (`9007199254740993n`) and `Long.fromString("9007199254740993")` serialize to BSON `Int64`.
  - When **reading (default `promoteLongs: true`)**, 64-bit integers within `Number.MIN_SAFE_INTEGER..Number.MAX_SAFE_INTEGER` deserialize as JS `number`, while integers outside `±(2^53 - 1)` deserialize losslessly as `Long` (preventing silent IEEE-754 rounding).
  - When **reading with opt-in `useBigInt64: true`**, all BSON `Int64` values deserialize as native JavaScript `bigint` (`promoteLongs` is automatically unset when `useBigInt64: true` is passed).

```ts
import { LunaDBClient, Long, Binary } from "lunadb-client";

// Default mode: integers > 2^53 come back as Long
const doc = await client.collectionItemSet("ledger", {
  snowflake: Long.fromString("9007199254740993"),
  raw: new Binary(Buffer.from([0xde, 0xad, 0xbe, 0xef])),
  recorded: new Date("2026-12-10T12:00:00.000Z"),
}, "evt_1");

const res = await client.collectionItemGet("ledger", "evt_1");
console.log("Long exact:", res.value.snowflake.toString()); // "9007199254740993"

// Opt-in BigInt mode
const bigIntClient = new LunaDBClient({
  host: "127.0.0.1",
  port: 5876,
  username: "admin",
  password: "adminpass",
  serverCertPath: "./certificates/server.crt",
  bsonDeserializeOptions: { useBigInt64: true },
});
await bigIntClient.connect();
const biRes = await bigIntClient.collectionItemGet("ledger", "evt_1");
console.log(typeof biRes.value.snowflake, biRes.value.snowflake); // "bigint" 9007199254740993n
bigIntClient.close();
```

> **Practical `JSON.stringify` Caveat with `useBigInt64: true`:** JavaScript's `JSON.stringify()` throws `TypeError: Do not know how to serialize a BigInt` on native `bigint` values. If you serialize query results to JSON in `useBigInt64` mode, supply a replacer: `JSON.stringify(obj, (_, v) => (typeof v === "bigint" ? v.toString() : v))`.

---

### ACID Transactions (`Tx`)

Calling `await client.begin(opts?)` pins a dedicated pooled TLS socket to a `Tx` instance until `commit()` or `rollback()` completes.

Available `Tx` properties and methods:
- `tx.id` (`readonly string`)
- `tx.collectionItemGet<T>(col, key, opts?)` (**Read-Your-Own-Writes**, returns `{ found, value, message }`)
- `tx.collectionItemSet<T>(col, value, key?, opts?)` (returns `MutationResult<T>`)
- `tx.collectionItemSetMany(col, items, opts?)`
- `tx.collectionItemUpdate(col, key, patch, opts?)`
- `tx.collectionItemUpdateMany(col, items, opts?)`
- `tx.collectionItemDelete(col, key, opts?)`
- `tx.collectionItemDeleteMany(col, keys, opts?)`
- `tx.collectionUpdateWhere(col, query, patch, opts?)`
- `tx.collectionDeleteWhere(col, query, opts?)`
- `tx.commit(opts?)` / `tx.rollback(opts?)` (safe idempotent no-op if already closed)

#### Strict Error Symmetry & Safe `Promise.all` Pipelining

- **Logical server errors** (`STATUS_ERROR`, `STATUS_NOT_FOUND` on non-Get commands, `STATUS_BAD_REQUEST`, RBAC `STATUS_UNAUTHORIZED`) keep the transaction **open** and the socket **alive**, allowing your `catch` block to call `await tx.rollback()` cleanly.
- **Transport/framing/timeout/abort errors, `STATUS_BAD_COMMAND`, or revoked sessions** immediately close the socket (triggering automatic server-side rollback), reject any queued operations in `Promise.all([tx.op1(), tx.op2()])` without writing to the dead socket, and release the pool slot once.

```ts
const tx = await client.begin();
console.log("Started TX:", tx.id);

try {
  await tx.collectionItemSet("accounts", { balance: 500 }, "acc_1");

  // Read-Your-Own-Writes before commit
  const preview = await tx.collectionItemGet<{ balance: number }>("accounts", "acc_1");
  console.log("Uncommitted balance:", preview.value?.balance);

  // Concurrent promises on the same Tx serialize safely in FIFO order
  await Promise.all([
    tx.collectionItemUpdate("accounts", "acc_1", { balance: 650 }),
    tx.collectionItemSet("audit_log", { account: "acc_1", delta: 150 }),
  ]);

  await tx.commit();
} catch (err) {
  await tx.rollback();
  throw err;
}
```

---

### User Administration, Backup & Restore

- `userCreate`, `userUpdate`, and `userDelete` require `root` or explicit `"_system": "write"` permission.
- `changeUserPassword`, `backup`, `restore`, and `collectionItemList` are strictly **`root`-only** (requiring a `localhost` connection).

```ts
// Create an RBAC user (password <= 72 UTF-8 bytes)
await rootClient.userCreate("analyst", "ReadOnly!2026", {
  orders: "read",
  customers: "read",
});

// Replace a non-root user's permissions (active sessions refresh immediately)
await rootClient.userUpdate("analyst", {
  orders: "write",
  customers: "read",
});

// Rotate password (root only; invalidates active sessions immediately)
await rootClient.changeUserPassword("analyst", "RotatedPass!2026");

// Delete non-root user (immediately revokes active sessions)
await rootClient.userDelete("analyst");

// Hot unified backup (root only)
const bkp = await rootClient.backup();
console.log(bkp.message);

// Online restore from a filename in the server's backups/ directory (root only)
const rst = await rootClient.restore("lunadb_backup_20261210_120000_123456_1.db");
console.log(rst.message);
```

---

## 4. Per-Call Timeouts, `AbortSignal` & Error Hierarchy

Pass `{ timeoutMs, signal }` (`OperationOptions`) to `connect()` or any command method. If `timeoutMs` fires or `signal` aborts while a request is in flight on the wire, the underlying socket is closed and discarded immediately so stale bytes never contaminate the pool. If aborted while queued before hitting the wire, the operation rejects cleanly without disrupting the connection.

```ts
import {
  LunaDBError,
  LunaDBTimeoutError,
  LunaDBConnectionError,
  LunaDBProtocolError,
  STATUS_NOT_FOUND,
} from "lunadb-client";

const ac = new AbortController();
setTimeout(() => ac.abort(new Error("Request cancelled")), 2_000);

try {
  await client.collectionQuery("orders", { count: true }, {
    timeoutMs: 5_000,
    signal: ac.signal,
  });
} catch (err) {
  if (err instanceof LunaDBError) {
    console.error(`Server error [${err.statusCode} ${err.status}]: ${err.serverMessage}`);
  } else if (err instanceof LunaDBTimeoutError) {
    console.error("Timed out:", err.message);
  } else if (err instanceof LunaDBConnectionError) {
    console.error("Transport/pool error:", err.message);
  } else if (err instanceof LunaDBProtocolError) {
    console.error("Client validation / framing error:", err.message);
  } else if (err instanceof Error && err.name === "AbortError") {
    console.error("Aborted:", err.message);
  }
}
```

### Error Classes & Status Constants

| Class / Constant | Properties / Value | When Raised |
|---|---|---|
| `LunaDBError` | `statusCode`, `status`, `serverMessage` | Any non-OK logical status returned by the server (`STATUS_ERROR`, `STATUS_UNAUTHORIZED`, `STATUS_BAD_REQUEST`, `STATUS_BAD_COMMAND`, and **`STATUS_NOT_FOUND` on every command EXCEPT `collectionItemGet` and `tx.collectionItemGet`**). |
| `LunaDBConnectionError` | `message`, `cause?` | Network/TLS failure, closed client/transaction, unexpected EOF, or socket destruction during `close()`. |
| `LunaDBTimeoutError` | `message` | Exceeded `connectTimeoutMs`, `acquireTimeoutMs`, `requestTimeoutMs`, or per-call `timeoutMs`. |
| `LunaDBProtocolError` | `message` | Client-side validation failure (e.g., password `> 72` bytes, payload `> MAX_TOTAL_PAYLOAD_LEN`, `> 100,000` delete keys) or malformed server frame. |
| Status constants | `1..6` | `STATUS_OK` (`1`), `STATUS_NOT_FOUND` (`2`), `STATUS_ERROR` (`3`), `STATUS_BAD_COMMAND` (`4`), `STATUS_UNAUTHORIZED` (`5`), `STATUS_BAD_REQUEST` (`6`), plus `getStatusString(code)`. |
| Limit constants | Protocol bounds | `MAX_AUTH_FIELD_LEN` (`1024`), `MAX_BCRYPT_PASSWORD_BYTES` (`72`), `MAX_STRING_LEN` (`32 MB`), `MAX_BYTES_LEN` (`64 MB`), `MAX_DELETE_KEYS_COUNT` (`100000`), `MAX_TOTAL_PAYLOAD_LEN` (`160 MB`). |

---

## 5. Build & Test Scripts

```bash
# Compile TypeScript -> lunadb-client.js + lunadb-client.d.ts
npm run build

# Strict TypeScript type checking (no emit)
npm run typecheck

# Run offline unit test suite (node:test)
npm run test:unit

# Run full integration suite against a running LunaDB server
LUNADB_HOST=127.0.0.1 \
LUNADB_PORT=5876 \
LUNADB_USER=admin \
LUNADB_PASS=adminpass \
LUNADB_CERT=../LunaDB/certificates/server.crt \
npm run test:integration

# Build + run unit tests
npm test
```
