import tls from "node:tls";
import net from "node:net";
import fs from "node:fs";
import { Buffer } from "node:buffer";
import {
  BSON,
  Binary,
  Double,
  Int32,
  Long,
  Timestamp,
  type DeserializeOptions,
  type SerializeOptions,
} from "bson";

export { Binary, Double, Int32, Long, Timestamp };
export type { DeserializeOptions, SerializeOptions };

// --- Protocol Command Opcodes (1..44) matching LunaDB internal/protocol/protocol.go ---
const CMD_COLLECTION_CREATE = 1;
const CMD_COLLECTION_DELETE = 2;
const CMD_COLLECTION_LIST = 3;
// opcode 4 reserved (removed legacy CMD_COLLECTION_INDEX_CREATE)
const CMD_COLLECTION_INDEX_DELETE = 5;
const CMD_COLLECTION_INDEX_LIST = 6;

const CMD_COLLECTION_ITEM_SET = 7;
const CMD_COLLECTION_ITEM_SET_MANY = 8;
const CMD_COLLECTION_ITEM_GET = 9;
const CMD_COLLECTION_ITEM_DELETE = 10;
const CMD_COLLECTION_ITEM_LIST = 11;
const CMD_COLLECTION_QUERY = 12;
const CMD_COLLECTION_ITEM_DELETE_MANY = 13;
// opcode 14 reserved (removed legacy CMD_COLLECTION_ITEM_UPDATE)
const CMD_COLLECTION_ITEM_UPDATE_MANY = 15;
const CMD_COLLECTION_UPDATE_WHERE = 16;
const CMD_COLLECTION_DELETE_WHERE = 17;

const CMD_AUTHENTICATE = 18;
const CMD_CHANGE_USER_PASSWORD = 19;

const CMD_USER_CREATE = 20;
const CMD_USER_UPDATE = 21;
const CMD_USER_DELETE = 22;

const CMD_BACKUP = 23;
const CMD_RESTORE = 24;

// opcode 25 reserved (removed legacy CMD_BEGIN)
const CMD_COMMIT = 26;
const CMD_ROLLBACK = 27;

// --- Protocol v3 Canonical Opcodes (28..44) ---
const CMD_HELLO = 28;
const CMD_INDEX_CREATE_EX = 29;
const CMD_COLLECTION_SCHEMA_SET = 30;
const CMD_COLLECTION_SCHEMA_GET = 31;
const CMD_BEGIN_EX = 32;
const CMD_AUTH_TOKEN = 33;
const CMD_TOKEN_ISSUE = 34;
const CMD_ANALYZE = 35;
const CMD_COMPACT = 36;
const CMD_COLLECTION_ITEM_MUTATE = 38;
const CMD_WATCH = 39;
const CMD_COLLECTION_ITEM_GET_MANY = 40;
const CMD_ROLLUP_CREATE = 41;
const CMD_ROLLUP_LIST = 42;
const CMD_ROLLUP_DELETE = 43;
const CMD_ROLLUP_QUERY = 44;

const WATCH_FRAME_EVENT = 1;
const WATCH_FRAME_HEARTBEAT = 2;
const WATCH_FRAME_END = 3;

// --- Server ResponseStatus Codes (1..6) ---
export const STATUS_OK = 1;
export const STATUS_NOT_FOUND = 2;
export const STATUS_ERROR = 3;
export const STATUS_BAD_COMMAND = 4;
export const STATUS_UNAUTHORIZED = 5;
export const STATUS_BAD_REQUEST = 6;

// --- Protocol v2 Structured Error Codes ---
export const ERR_MVCC_CONFLICT = "ERR_MVCC_CONFLICT";
export const ERR_UNIQUE_VIOLATION = "ERR_UNIQUE_VIOLATION";
export const ERR_SCHEMA_VIOLATION = "ERR_SCHEMA_VIOLATION";
export const ERR_TIMEOUT = "ERR_TIMEOUT";
export const ERR_RESOURCE_EXHAUSTED = "ERR_RESOURCE_EXHAUSTED";
export const ERR_READ_ONLY_REPLICA = "ERR_READ_ONLY_REPLICA";
export const ERR_DISK_FULL = "ERR_DISK_FULL";
export const ERR_KEY_EXISTS = "ERR_KEY_EXISTS";
export const ERR_READ_ONLY_TX = "ERR_READ_ONLY_TX";
export const ERR_BAD_COMMAND = "ERR_BAD_COMMAND";
export const ERR_NOT_FOUND = "ERR_NOT_FOUND";
export const ERR_AUTH_INVALID = "ERR_AUTH_INVALID";
export const ERR_QUOTA_EXCEEDED = "ERR_QUOTA_EXCEEDED";
export const ERR_RATE_LIMITED = "ERR_RATE_LIMITED";
export const ERR_TENANT_SUSPENDED = "ERR_TENANT_SUSPENDED";
export const ERR_ENDPOINT_WAKING = "ERR_ENDPOINT_WAKING";
export const ERR_FENCED_PRIMARY = "ERR_FENCED_PRIMARY";
export const ERR_SYNC_QUORUM_UNAVAILABLE = "ERR_SYNC_QUORUM_UNAVAILABLE";
export const ERR_INVALID_UPDATE_OP = "ERR_INVALID_UPDATE_OP";
export const ERR_INVALID_UPDATE_PATH = "ERR_INVALID_UPDATE_PATH";
export const ERR_TYPE_MISMATCH = "ERR_TYPE_MISMATCH";
export const ERR_NUMERIC_OVERFLOW = "ERR_NUMERIC_OVERFLOW";
export const ERR_IMMUTABLE_FIELD = "ERR_IMMUTABLE_FIELD";
export const ERR_RESUME_TOKEN_EXPIRED = "ERR_RESUME_TOKEN_EXPIRED";
export const ERR_REPLICA_LAG_EXCEEDED = "ERR_REPLICA_LAG_EXCEEDED";

export type ReadPreference = "primary" | "secondaryPreferred";

export type ChangeOperationType =
  | "insert"
  | "update"
  | "delete"
  | "collection_drop";

export interface UpdateDescription {
  updated_fields?: Record<string, any>;
  removed_fields?: string[];
}

export interface ChangeEvent<T = any> {
  id: string;
  operation_type: ChangeOperationType;
  cluster_id: string;
  term: number;
  lsn: number;
  timestamp: string;
  collection: string;
  document_key?: string;
  full_document?: T;
  update_description?: UpdateDescription;
}

export interface WatchOptions extends OperationOptions {
  collections?: string[];
  operations?: ChangeOperationType[];
  resumeAfter?: string;
  startAtLsn?: number;
  fullDocument?: "default" | "always" | "omit";
  heartbeatMs?: number;
  maxAwaitMs?: number;
  autoReconnect?: boolean;
  maxReconnectAttempts?: number;
}

export interface LunaDBChangeStream<T = any> extends AsyncIterable<ChangeEvent<T>> {
  readonly stream: ReadableStream<ChangeEvent<T>>;
  readonly ready: Promise<void>;
  readonly lastResumeToken: string | null;
  close(): Promise<void>;
}

export const DEFAULT_PORT = 5876;

// --- Protocol Safety Limits matching LunaDB internal/protocol/protocol.go ---
export const MAX_AUTH_FIELD_LEN = 1024;
export const MAX_TOKEN_FIELD_LEN = 4096;
export const MAX_BCRYPT_PASSWORD_BYTES = 72;
export const MAX_STRING_LEN = 32 * 1024 * 1024; // 32 MB
export const MAX_BYTES_LEN = 64 * 1024 * 1024; // 64 MB
export const MAX_DELETE_KEYS_COUNT = 100000;
export const MAX_MGET_KEYS = 10000;
export const MAX_TOTAL_PAYLOAD_LEN = 160 * 1024 * 1024; // 160 MB

const DEFAULT_POOL_SIZE = 100;
const DEFAULT_CONNECT_TIMEOUT_MS = 10_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_ACQUIRE_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_IDLE_TIME_MS = 60_000;
const DEFAULT_WAKE_RETRY_ATTEMPTS = 3;

export function getStatusString(status: number): string {
  switch (status) {
    case STATUS_OK:
      return "OK";
    case STATUS_NOT_FOUND:
      return "NOT_FOUND";
    case STATUS_ERROR:
      return "ERROR";
    case STATUS_BAD_COMMAND:
      return "BAD_COMMAND";
    case STATUS_UNAUTHORIZED:
      return "UNAUTHORIZED";
    case STATUS_BAD_REQUEST:
      return "BAD_REQUEST";
    default:
      return "UNKNOWN_STATUS";
  }
}

function isPoolGenerationEvictionCode(code: string | undefined): boolean {
  return (
    code === ERR_FENCED_PRIMARY ||
    code === ERR_TENANT_SUSPENDED ||
    code === ERR_ENDPOINT_WAKING
  );
}

function extractStructuredErrorCode(
  status: number,
  data?: Buffer,
): string | undefined {
  if (status === STATUS_OK || !data || data.length === 0) {
    return undefined;
  }
  try {
    const parsed = BSON.deserialize(data) as Record<string, any>;
    if (typeof parsed.code === "string" && parsed.code.length > 0) {
      return parsed.code;
    }
  } catch {
    // Non-BSON error payload; fall through.
  }
  return undefined;
}

function serverWillCloseConnection(
  status: number,
  message: string,
  data?: Buffer,
): boolean {
  if (status === STATUS_BAD_COMMAND) {
    return true;
  }
  if (
    status === STATUS_UNAUTHORIZED &&
    (message.includes("Session invalidated") ||
      message.includes("Please authenticate first"))
  ) {
    return true;
  }
  if (isPoolGenerationEvictionCode(extractStructuredErrorCode(status, data))) {
    return true;
  }
  return false;
}

// --- Typed Errors ---

/** Logical error returned by the LunaDB server (status != OK), enriched with v2 structured error metadata when available. */
export class LunaDBError extends Error {
  public readonly statusCode: number;
  public readonly status: string;
  public readonly serverMessage: string;
  public readonly code?: string;
  public readonly retryable: boolean;
  public readonly details?: Record<string, any>;

  constructor(
    statusCode: number,
    message: string,
    structured?: { code?: string; retryable?: boolean; details?: Record<string, any> },
  ) {
    const status = getStatusString(statusCode);
    const prefix = structured?.code ? `${status} [${structured.code}]` : status;
    super(`${prefix}: ${message}`);
    this.name = "LunaDBError";
    this.statusCode = statusCode;
    this.status = status;
    this.serverMessage = message;
    this.code = structured?.code;
    this.retryable = Boolean(structured?.retryable);
    this.details = structured?.details;
  }

  public isQuotaExceeded(): boolean {
    return this.code === ERR_QUOTA_EXCEEDED;
  }

  public isRateLimited(): boolean {
    return this.code === ERR_RATE_LIMITED;
  }

  public isTenantSuspended(): boolean {
    return this.code === ERR_TENANT_SUSPENDED;
  }

  public isEndpointWaking(): boolean {
    return this.code === ERR_ENDPOINT_WAKING;
  }

  public isFencedPrimary(): boolean {
    return this.code === ERR_FENCED_PRIMARY;
  }

  public isSyncQuorumUnavailable(): boolean {
    return this.code === ERR_SYNC_QUORUM_UNAVAILABLE;
  }

  public isMVCCConflict(): boolean {
    return this.code === ERR_MVCC_CONFLICT;
  }

  public isUniqueViolation(): boolean {
    return this.code === ERR_UNIQUE_VIOLATION;
  }

  public isReplicaLagExceeded(): boolean {
    return this.code === ERR_REPLICA_LAG_EXCEEDED;
  }
}

function parseServerError(
  statusCode: number,
  message: string,
  data?: Buffer,
): LunaDBError {
  if (data && data.length > 0) {
    try {
      const parsed = BSON.deserialize(data) as Record<string, any>;
      if (typeof parsed.code === "string" && parsed.code.length > 0) {
        return new LunaDBError(statusCode, message, {
          code: parsed.code,
          retryable: Boolean(parsed.retryable),
          details:
            parsed.details && typeof parsed.details === "object"
              ? parsed.details
              : undefined,
        });
      }
    } catch {
      // Non-structured raw payload on legacy/custom errors; fall through cleanly.
    }
  }
  return new LunaDBError(statusCode, message);
}

/** Network, socket, TLS, or closed-client/transaction transport error. */
export class LunaDBConnectionError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "LunaDBConnectionError";
  }
}

/** Timeout error during connection handshake, pool acquisition, or request I/O. */
export class LunaDBTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "LunaDBTimeoutError";
  }
}

/** Wire framing or protocol limit violation error. */
export class LunaDBProtocolError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "LunaDBProtocolError";
  }
}

// --- Public Interfaces ---

export interface CommandResponse {
  status: number;
  message: string;
  data: Buffer;
}

export interface GetResult<T = any> {
  found: boolean;
  message: string;
  value: T | null;
}

export interface MGetItem<T = any> {
  _id: string;
  doc: T;
}

export interface MGetResult<T = any> {
  results: Array<MGetItem<T>>;
  documents: Record<string, T>;
  missing: string[];
  message: string;
}

export interface MutationResult<T = any> {
  /** Server response message. */
  message: string;
  /** Decoded BSON document returned by commands such as update or Tx set, when present. */
  data?: T;
  /** Failed keys returned by collectionItemUpdateMany when partial failures occur. */
  failedKeys?: string[];
  /** Durable replication LSN assigned by the server when negotiated. */
  commitLsn?: number;
}

/** Typed MongoDB-compatible in-place atomic update operators supported by LunaDB v2.2+. */
export interface AtomicUpdateOperators<T = Record<string, any>> {
  $set?: Partial<T> & Record<string, any>;
  $unset?: Record<string, 1 | true | "">;
  $inc?: Record<string, number | Int32 | Long | Double>;
  $min?: Record<string, any>;
  $max?: Record<string, any>;
  $push?: Record<string, any | { $each: any[]; $slice?: number }>;
  $addToSet?: Record<string, any | { $each: any[] }>;
  $pull?: Record<string, any>;
}

export interface MutateOptions extends OperationOptions {
  /** Optional precondition evaluated atomically before mutating (supports LunaDB filter AST or field/$op shorthand). */
  condition?: Record<string, any>;
  /** When true, inserts a new document if the target key does not exist (and condition passes). */
  upsert?: boolean;
  /** Controls which document image is returned ("after" default, "before", or "none"). */
  returnDocument?: "after" | "before" | "none";
}

export interface MutateResult<T = any> {
  matched: boolean;
  modified: boolean;
  upserted: boolean;
  exists: boolean;
  key: string;
  commitLsn?: number;
  value: T | null;
  message: string;
}

function parseCommitLsnValue(val: unknown): number | undefined {
  if (typeof val === "number" && Number.isFinite(val) && val > 0) {
    return val;
  }
  if (typeof val === "bigint" && val > 0n) {
    return Number(val);
  }
  if (
    val &&
    typeof val === "object" &&
    typeof (val as Long).toNumber === "function"
  ) {
    const n = (val as Long).toNumber();
    if (Number.isFinite(n) && n > 0) {
      return n;
    }
  }
  return undefined;
}

function extractCommitLsnFromResponse(data?: Buffer): number | undefined {
  if (data && data.length >= 5) {
    try {
      const parsed = BSON.deserialize(data, { promoteLongs: true }) as Record<string, any>;
      return parseCommitLsnValue(parsed.commit_lsn);
    } catch {
      // ignore non-BSON payload
    }
  }
  return undefined;
}

function normalizePatchToMutateUpdate(patch: Record<string, any>): Record<string, any> {
  if (!patch || typeof patch !== "object") {
    throw new TypeError("patch must be an object");
  }
  for (const k of Object.keys(patch)) {
    if (k.startsWith("$")) {
      return patch;
    }
  }
  const clean: Record<string, any> = {};
  for (const [k, v] of Object.entries(patch)) {
    if (k === "_id" || k === "created_at" || k === "updated_at") {
      continue;
    }
    clean[k] = v;
  }
  return { $set: clean };
}

export interface OrderByClause {
  field: string;
  direction: "asc" | "desc";
}

export interface Aggregation {
  func: "sum" | "avg" | "min" | "max" | "count";
  field: string;
}

export interface LookupClause {
  from: string;
  localField: string;
  foreignField: string;
  as: string;
  filter?: Record<string, any>;
  projection?: string[];
  order_by?: OrderByClause[];
  limit?: number;
  lookups?: LookupClause[];
}

export interface RollupMetricSpec {
  alias: string;
  func: "count" | "sum" | "avg" | "min" | "max";
  field: string;
}

export interface RollupSpec {
  id?: number;
  name: string;
  group_by?: string[];
  metrics: RollupMetricSpec[];
  partial_filter?: Record<string, any>;
  support_index_ids?: Record<string, number>;
  owned_support_indexes?: string[];
  state?: "building" | "ready";
  created_at?: Date | string;
}

export interface RollupQueryRequest {
  filter?: Record<string, any>;
  having?: Record<string, any>;
  order_by?: OrderByClause[];
  limit?: number;
  offset?: number;
  min_lsn?: number;
  read_preference?: ReadPreference;
}

export interface TextSearchClause {
  query: string;
  index?: string;
  operator?: "or" | "and";
  phrases?: string[];
  min_score?: number;
}

export interface VectorSearchClause {
  field?: string;
  index?: string;
  vector: number[];
  k: number;
  ef_search?: number;
  max_distance?: number;
}

export interface Query {
  filter?: Record<string, any>;
  search?: TextSearchClause;
  vector_search?: VectorSearchClause;
  order_by?: OrderByClause[];
  limit?: number;
  offset?: number;
  count?: boolean;
  aggregations?: Record<string, Aggregation | Record<string, any>>;
  group_by?: string[];
  having?: Record<string, any>;
  distinct?: string;
  projection?: string[];
  lookups?: LookupClause[];
  explain?: boolean;
  after_cursor?: string;
  max_time_ms?: number;
  allow_disk_use?: boolean;
  min_lsn?: number;
  read_preference?: ReadPreference;
}

export interface QueryPageResult<T = any> {
  results: T;
  nextCursor: string | null;
}

export interface ServerInfo {
  protocol_version: number;
  server_version: string;
  role: string;
  cluster_id: string;
  term?: number;
  capabilities: string[];
}

export interface IndexFieldSpec {
  field: string;
  direction?: "asc" | "desc";
}

export interface FullTextIndexOptions {
  language?: "none" | "en" | "es";
  weights?: Record<string, number>;
  preserve_enie?: boolean;
  k1?: number;
  b?: number;
}

export interface VectorIndexOptions {
  dimensions: number;
  metric: "cosine" | "dot" | "l2";
  quantization?: "int8" | "float16" | "float32";
  m?: number;
  ef_construction?: number;
}

export interface IndexSpec {
  id?: number;
  name?: string;
  type?: "btree" | "fulltext" | "vector";
  fields: IndexFieldSpec[];
  unique?: boolean;
  unique_nulls_distinct?: boolean;
  partial_filter?: Record<string, any>;
  ttl_seconds?: number;
  include?: string[];
  multikey?: boolean;
  has_ci?: boolean;
  fulltext?: FullTextIndexOptions;
  vector?: VectorIndexOptions;
  state?: string;
}

export interface PropertySchema {
  type?: string;
  min?: number;
  max?: number;
  enum?: any[];
  dimensions?: number;
}

export interface CollectionSchema {
  mode?: "strict" | "warn";
  required?: string[];
  properties?: Record<string, PropertySchema>;
  additional_properties?: boolean;
}

export interface TxOptions {
  readOnly?: boolean;
  txTimeoutMs?: number;
  maxWriteBytes?: number;
}

export type BeginOptions = OperationOptions & TxOptions;

export interface RunInTxOptions extends BeginOptions {
  maxRetries?: number;
  baseBackoffMs?: number;
}

export interface TokenResult {
  token: string;
  username: string;
  expiresAt: Date;
}

export interface AnalyzeResult {
  collection: string;
  analyzedIndexes: number;
  estimatedDocCount: number;
}

export type PermissionsMap = Record<string, "read" | "write">;

export interface OperationOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
  readPreference?: ReadPreference;
  minLsn?: number;
}

export interface LunaDBClientOptions {
  host: string;
  port?: number;
  database?: string;
  username?: string;
  password?: string;
  /** Optional Fast-Auth HMAC-SHA256 session token (uses CmdAuthToken instead of username/password). */
  token?: string;
  serverCertPath?: string | null;
  ca?: string | Buffer | Array<string | Buffer>;
  servername?: string;
  rejectUnauthorized?: boolean;
  poolSize?: number;
  /** Evicts pooled idle sockets unused longer than this duration in ms (default 60000; <= 0 disables). */
  maxIdleTimeMs?: number;
  /** Bounded retries when handshake encounters ERR_ENDPOINT_WAKING (default 3; <= 0 disables). */
  wakeRetryAttempts?: number;
  connectTimeoutMs?: number;
  requestTimeoutMs?: number;
  acquireTimeoutMs?: number;
  readPreference?: ReadPreference;
  bsonSerializeOptions?: SerializeOptions;
  bsonDeserializeOptions?: DeserializeOptions;
}

function redactRawURI(raw: string): string {
  const idx = raw.indexOf("://");
  if (idx === -1) {
    return "<redacted-uri>";
  }
  const prefix = raw.slice(0, idx + 3);
  const rest = raw.slice(idx + 3);
  let slashIdx = rest.length;
  for (let i = 0; i < rest.length; i++) {
    if (rest[i] === "/" || rest[i] === "?") {
      slashIdx = i;
      break;
    }
  }
  let authority = rest.slice(0, slashIdx);
  let suffix = rest.slice(slashIdx);
  const atIdx = authority.lastIndexOf("@");
  if (atIdx !== -1) {
    authority = `<redacted>@${authority.slice(atIdx + 1)}`;
  }
  const qIdx = suffix.indexOf("?");
  if (qIdx !== -1) {
    suffix = `${suffix.slice(0, qIdx)}?<redacted>`;
  }
  return `${prefix}${authority}${suffix}`;
}

function parseURIBool(val: string, key: string): boolean {
  const norm = val.trim().toLowerCase();
  if (norm === "true" || norm === "1" || norm === "yes") return true;
  if (norm === "false" || norm === "0" || norm === "no") return false;
  throw new TypeError(`Invalid boolean value for URI query parameter '${key}'`);
}

function parseURIDurationMs(val: string, key: string): number {
  const s = val.trim();
  if (/^\d+$/.test(s)) {
    return Number(s);
  }
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/i.exec(s);
  if (!match) {
    throw new TypeError(`Invalid duration value for URI query parameter '${key}'`);
  }
  const num = Number(match[1]);
  const unit = match[2].toLowerCase();
  switch (unit) {
    case "ms":
      return Math.round(num);
    case "s":
      return Math.round(num * 1_000);
    case "m":
      return Math.round(num * 60_000);
    case "h":
      return Math.round(num * 3_600_000);
    default:
      throw new TypeError(`Invalid duration unit for URI query parameter '${key}'`);
  }
}

/**
 * Parses a `lunadb://` or `lunadbs://` connection URI into `LunaDBClientOptions`.
 * Both schemes strictly enforce TLS 1.2+. Credentials and tokens are always redacted on errors.
 */
export function parseLunaDBURI(raw: string): LunaDBClientOptions {
  if (typeof raw !== "string" || raw.trim().length === 0) {
    throw new TypeError("LunaDB connection URI must be a non-empty string");
  }
  const trimmed = raw.trim();
  const lower = trimmed.toLowerCase();
  if (!lower.startsWith("lunadb://") && !lower.startsWith("lunadbs://")) {
    throw new TypeError(
      `Unsupported URI scheme in '${redactRawURI(trimmed)}' (expected lunadb:// or lunadbs:// with mandatory TLS 1.2+)`,
    );
  }

  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new TypeError(`Malformed LunaDB connection URI '${redactRawURI(trimmed)}'`);
  }

  let host = parsed.hostname;
  if (host.startsWith("[") && host.endsWith("]")) {
    host = host.slice(1, -1);
  }
  if (!host) {
    throw new TypeError(`LunaDB connection URI '${redactRawURI(trimmed)}' is missing host`);
  }

  let port = DEFAULT_PORT;
  if (parsed.port !== "") {
    const p = Number(parsed.port);
    if (!Number.isInteger(p) || p <= 0 || p > 65535) {
      throw new RangeError(`Invalid port '${parsed.port}' in LunaDB connection URI`);
    }
    port = p;
  }

  const opts: LunaDBClientOptions = { host, port };

  if (parsed.username !== "") {
    opts.username = decodeURIComponent(parsed.username);
  }
  if (parsed.password !== "") {
    opts.password = decodeURIComponent(parsed.password);
  }

  const trimmedPath = parsed.pathname.replace(/^\/+|\/+$/g, "");
  if (trimmedPath.length > 0) {
    if (trimmedPath.includes("/")) {
      throw new TypeError(`Invalid database path '/${trimmedPath}' in LunaDB connection URI`);
    }
    opts.database = decodeURIComponent(trimmedPath);
  }

  for (const [key, val] of parsed.searchParams.entries()) {
    switch (key) {
      case "token":
        opts.token = val;
        break;
      case "ca":
      case "tlsCAFile":
      case "serverCertPath":
        opts.serverCertPath = val;
        break;
      case "servername":
      case "serverName":
        opts.servername = val;
        break;
      case "insecureSkipVerify":
      case "insecure":
        opts.rejectUnauthorized = !parseURIBool(val, key);
        break;
      case "rejectUnauthorized":
        opts.rejectUnauthorized = parseURIBool(val, key);
        break;
      case "poolSize": {
        const n = Number(val);
        if (!Number.isInteger(n) || n <= 0) {
          throw new RangeError("poolSize must be a positive integer >= 1");
        }
        opts.poolSize = n;
        break;
      }
      case "wakeRetryAttempts": {
        const n = Number(val);
        if (!Number.isInteger(n) || n < 0) {
          throw new RangeError("wakeRetryAttempts must be a non-negative integer");
        }
        opts.wakeRetryAttempts = n;
        break;
      }
      case "maxIdleTime":
      case "maxIdleTimeMs":
        opts.maxIdleTimeMs = parseURIDurationMs(val, key);
        break;
      case "connectTimeout":
      case "connectTimeoutMs":
      case "dialTimeout": {
        const ms = parseURIDurationMs(val, key);
        if (ms <= 0) throw new RangeError(`${key} must be > 0`);
        opts.connectTimeoutMs = ms;
        break;
      }
      case "requestTimeout":
      case "requestTimeoutMs": {
        const ms = parseURIDurationMs(val, key);
        if (ms <= 0) throw new RangeError(`${key} must be > 0`);
        opts.requestTimeoutMs = ms;
        break;
      }
      case "acquireTimeout":
      case "acquireTimeoutMs": {
        const ms = parseURIDurationMs(val, key);
        if (ms <= 0) throw new RangeError(`${key} must be > 0`);
        opts.acquireTimeoutMs = ms;
        break;
      }
      case "readPreference":
      case "read_preference": {
        const norm = val.trim();
        if (norm === "primary") {
          opts.readPreference = "primary";
        } else if (norm === "secondaryPreferred" || norm === "secondary_preferred") {
          opts.readPreference = "secondaryPreferred";
        } else {
          throw new TypeError(`Invalid ${key} '${norm}' (expected primary or secondaryPreferred)`);
        }
        break;
      }
      case "database":
        if (!opts.database) opts.database = val;
        break;
      default:
        break;
    }
  }

  return opts;
}

type FrameArg =
  | { kind: "str"; value: string; maxLen: number; label: string }
  | { kind: "bytes"; value: Uint8Array; label: string }
  | { kind: "keys"; value: string[] };

const EMPTY_BUFFER = Buffer.alloc(0);
const FRAME_COMMIT = Buffer.from([CMD_COMMIT]);
const FRAME_ROLLBACK = Buffer.from([CMD_ROLLBACK]);
const FRAME_COLLECTION_LIST = Buffer.from([CMD_COLLECTION_LIST]);
const FRAME_BACKUP = Buffer.from([CMD_BACKUP]);

function asBufferView(bytes: Uint8Array): Buffer {
  return Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function checkedStrByteLen(value: string, maxLen: number, label: string): number {
  const len = Buffer.byteLength(value, "utf8");
  if (len > maxLen) {
    throw new LunaDBProtocolError(
      `${label} length (${len} bytes) exceeds maximum allowed limit (${maxLen} bytes)`,
    );
  }
  return len;
}

function buildStr2Frame(
  cmd: number,
  s1: string,
  l1: string,
  s2: string,
  l2: string,
): Buffer {
  const len1 = checkedStrByteLen(s1, MAX_STRING_LEN, l1);
  const len2 = checkedStrByteLen(s2, MAX_STRING_LEN, l2);
  const totalSize = 1 + 4 + len1 + 4 + len2;
  if (totalSize > MAX_TOTAL_PAYLOAD_LEN) {
    throw new LunaDBProtocolError(
      `frame size (${totalSize} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
    );
  }
  const out = Buffer.allocUnsafe(totalSize);
  out[0] = cmd;
  out.writeUInt32LE(len1, 1);
  if (len1 > 0) out.write(s1, 5, len1, "utf8");
  const pos2 = 5 + len1;
  out.writeUInt32LE(len2, pos2);
  if (len2 > 0) out.write(s2, pos2 + 4, len2, "utf8");
  return out;
}

function buildStrBytesFrame(
  cmd: number,
  s1: string,
  l1: string,
  payload: Uint8Array,
  pLabel: string,
): Buffer {
  const len1 = checkedStrByteLen(s1, MAX_STRING_LEN, l1);
  const buf = asBufferView(payload);
  if (buf.length > MAX_BYTES_LEN) {
    throw new LunaDBProtocolError(
      `${pLabel} length (${buf.length} bytes) exceeds maximum allowed limit (${MAX_BYTES_LEN} bytes)`,
    );
  }
  const totalSize = 1 + 4 + len1 + 4 + buf.length;
  if (totalSize > MAX_TOTAL_PAYLOAD_LEN) {
    throw new LunaDBProtocolError(
      `frame size (${totalSize} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
    );
  }
  const out = Buffer.allocUnsafe(totalSize);
  out[0] = cmd;
  out.writeUInt32LE(len1, 1);
  if (len1 > 0) out.write(s1, 5, len1, "utf8");
  const posB = 5 + len1;
  out.writeUInt32LE(buf.length, posB);
  if (buf.length > 0) buf.copy(out, posB + 4);
  return out;
}

function buildStr2BytesFrame(
  cmd: number,
  s1: string,
  l1: string,
  s2: string,
  l2: string,
  payload: Uint8Array,
  pLabel: string,
): Buffer {
  const len1 = checkedStrByteLen(s1, MAX_STRING_LEN, l1);
  const len2 = checkedStrByteLen(s2, MAX_STRING_LEN, l2);
  const buf = asBufferView(payload);
  if (buf.length > MAX_BYTES_LEN) {
    throw new LunaDBProtocolError(
      `${pLabel} length (${buf.length} bytes) exceeds maximum allowed limit (${MAX_BYTES_LEN} bytes)`,
    );
  }
  const totalSize = 1 + 4 + len1 + 4 + len2 + 4 + buf.length;
  if (totalSize > MAX_TOTAL_PAYLOAD_LEN) {
    throw new LunaDBProtocolError(
      `frame size (${totalSize} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
    );
  }
  const out = Buffer.allocUnsafe(totalSize);
  out[0] = cmd;
  out.writeUInt32LE(len1, 1);
  if (len1 > 0) out.write(s1, 5, len1, "utf8");
  const pos2 = 5 + len1;
  out.writeUInt32LE(len2, pos2);
  if (len2 > 0) out.write(s2, pos2 + 4, len2, "utf8");
  const posB = pos2 + 4 + len2;
  out.writeUInt32LE(buf.length, posB);
  if (buf.length > 0) buf.copy(out, posB + 4);
  return out;
}

// --- Zero-Intermediate-Buffer Bounded Frame Builder ---

function buildFrame(cmd: number, ...args: FrameArg[]): Buffer {
  let totalSize = 1; // 1 byte command opcode
  const encoded: Array<
    | { kind: "str"; value: string; byteLen: number }
    | { kind: "buf"; buf: Buffer }
    | { kind: "keys"; values: string[]; byteLens: number[] }
  > = [];

  for (const arg of args) {
    if (arg.kind === "str") {
      const byteLen = checkedStrByteLen(arg.value, arg.maxLen, arg.label);
      totalSize += 4 + byteLen;
      encoded.push({ kind: "str", value: arg.value, byteLen });
    } else if (arg.kind === "bytes") {
      const b = asBufferView(arg.value);
      if (b.length > MAX_BYTES_LEN) {
        throw new LunaDBProtocolError(
          `${arg.label} length (${b.length} bytes) exceeds maximum allowed limit (${MAX_BYTES_LEN} bytes)`,
        );
      }
      totalSize += 4 + b.length;
      encoded.push({ kind: "buf", buf: b });
    } else if (arg.kind === "keys") {
      if (arg.value.length > MAX_DELETE_KEYS_COUNT) {
        throw new LunaDBProtocolError(
          `delete keys count (${arg.value.length}) exceeds maximum allowed limit (${MAX_DELETE_KEYS_COUNT})`,
        );
      }
      totalSize += 4;
      const byteLens = new Array<number>(arg.value.length);
      for (let i = 0; i < arg.value.length; i++) {
        const kLen = checkedStrByteLen(arg.value[i], MAX_STRING_LEN, "key");
        totalSize += 4 + kLen;
        if (totalSize > MAX_TOTAL_PAYLOAD_LEN) {
          throw new LunaDBProtocolError(
            `frame size (${totalSize} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
          );
        }
        byteLens[i] = kLen;
      }
      encoded.push({ kind: "keys", values: arg.value, byteLens });
    }

    if (totalSize > MAX_TOTAL_PAYLOAD_LEN) {
      throw new LunaDBProtocolError(
        `frame size (${totalSize} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
      );
    }
  }

  const out = Buffer.allocUnsafe(totalSize);
  let offset = 0;
  out[offset++] = cmd;

  for (const part of encoded) {
    if (part.kind === "str") {
      out.writeUInt32LE(part.byteLen, offset);
      offset += 4;
      if (part.byteLen > 0) {
        out.write(part.value, offset, part.byteLen, "utf8");
        offset += part.byteLen;
      }
    } else if (part.kind === "buf") {
      out.writeUInt32LE(part.buf.length, offset);
      offset += 4;
      if (part.buf.length > 0) {
        part.buf.copy(out, offset);
        offset += part.buf.length;
      }
    } else {
      out.writeUInt32LE(part.values.length, offset);
      offset += 4;
      for (let i = 0; i < part.values.length; i++) {
        const kLen = part.byteLens[i];
        out.writeUInt32LE(kLen, offset);
        offset += 4;
        if (kLen > 0) {
          out.write(part.values[i], offset, kLen, "utf8");
          offset += kLen;
        }
      }
    }
  }
  return out;
}

const strArg = (value: string, label = "string"): FrameArg => ({
  kind: "str",
  value,
  maxLen: MAX_STRING_LEN,
  label,
});

const authArg = (value: string, label: string): FrameArg => ({
  kind: "str",
  value,
  maxLen: MAX_AUTH_FIELD_LEN,
  label,
});

const bytesArg = (value: Uint8Array, label = "payload"): FrameArg => ({
  kind: "bytes",
  value,
  label,
});

const keysArg = (value: string[]): FrameArg => ({
  kind: "keys",
  value,
});

// --- O(N) Chunked Byte Accumulator ---

class ChunkedBuffer {
  private chunks: Buffer[] = [];
  private headOffset = 0;
  public length = 0;

  public append(chunk: Buffer): void {
    if (chunk.length === 0) return;
    this.chunks.push(chunk);
    this.length += chunk.length;
  }

  public clear(): void {
    this.chunks = [];
    this.headOffset = 0;
    this.length = 0;
  }

  public peekUInt8(pos: number): number {
    const absPos = pos + this.headOffset;
    const head = this.chunks[0];
    if (head && absPos < head.length) {
      return head[absPos];
    }
    let remaining = absPos;
    for (let i = 0; i < this.chunks.length; i++) {
      const c = this.chunks[i];
      if (remaining < c.length) {
        return c[remaining];
      }
      remaining -= c.length;
    }
    throw new RangeError("ChunkedBuffer peekUInt8 out of bounds");
  }

  public peekUInt32LE(pos: number): number {
    const absPos = pos + this.headOffset;
    const head = this.chunks[0];
    if (head && absPos + 4 <= head.length) {
      return head.readUInt32LE(absPos);
    }
    const b0 = this.peekUInt8(pos);
    const b1 = this.peekUInt8(pos + 1);
    const b2 = this.peekUInt8(pos + 2);
    const b3 = this.peekUInt8(pos + 3);
    return (b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)) >>> 0;
  }

  public consume(byteCount: number): Buffer {
    if (byteCount === 0) return EMPTY_BUFFER;
    if (byteCount > this.length) {
      throw new RangeError("ChunkedBuffer consume out of bounds");
    }

    // Zero-copy fast path: full frame fits inside head chunk.
    const head = this.chunks[0];
    const start = this.headOffset;
    const headAvail = head.length - start;
    if (byteCount <= headAvail) {
      this.headOffset = start + byteCount;
      this.length -= byteCount;
      if (this.headOffset === head.length) {
        if (this.chunks.length === 1) {
          this.chunks.length = 0;
        } else {
          this.chunks.shift();
        }
        this.headOffset = 0;
        if (start === 0) {
          return head;
        }
      }
      return head.subarray(start, start + byteCount);
    }

    // Multi-chunk copy in O(byteCount).
    const out = Buffer.allocUnsafe(byteCount);
    let written = 0;
    while (written < byteCount) {
      const c = this.chunks[0];
      const avail = c.length - this.headOffset;
      const take = Math.min(avail, byteCount - written);
      c.copy(out, written, this.headOffset, this.headOffset + take);
      written += take;
      this.headOffset += take;
      this.length -= take;
      if (this.headOffset === c.length) {
        if (this.chunks.length === 1) {
          this.chunks.length = 0;
        } else {
          this.chunks.shift();
        }
        this.headOffset = 0;
      }
    }
    return out;
  }
}

// --- Internal TLS Connection Wrapper (Lockstep FIFO Serialized) ---

interface PendingRequest {
  frame: Buffer;
  timeoutMs: number;
  signal?: AbortSignal;
  resolve: (resp: CommandResponse) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
  onAbort: (() => void) | null;
}

class LunaDBConnection {
  public socket: tls.TLSSocket | null = null;
  public isClosed = false;
  public authenticatedUser: string | null = null;
  public negotiatedServerInfo: ServerInfo | null = null;
  public lastUsedAt = Date.now();

  private readonly rx = new ChunkedBuffer();
  private activeRequest: PendingRequest | null = null;
  private readonly sendQueue: PendingRequest[] = [];
  private onCloseCallback: (() => void) | null = null;
  private connectAbort: ((err: Error) => void) | null = null;
  private pendingWatchUpgrade: {
    onAck: (data: Buffer) => void;
    onSubFrame: (kind: number, payload: Buffer) => void;
  } | null = null;
  private watchSubFrameHandler:
    | ((kind: number, payload: Buffer) => void)
    | null = null;

  public armWatchUpgrade(
    onAck: (data: Buffer) => void,
    onSubFrame: (kind: number, payload: Buffer) => void,
  ): void {
    this.pendingWatchUpgrade = { onAck, onSubFrame };
  }

  public connect(
    tlsOptions: tls.ConnectionOptions,
    username: string,
    password: string,
    connectTimeoutMs: number,
    onClosed: () => void,
    opts?: OperationOptions,
    v2Opts?: { token?: string; database?: string },
  ): Promise<void> {
    this.onCloseCallback = onClosed;

    if (this.isClosed) {
      return Promise.reject(new LunaDBConnectionError("Connection is closed"));
    }
    if (opts?.signal?.aborted) {
      this.isClosed = true;
      return Promise.reject(createAbortError(opts.signal));
    }

    const effectiveTimeoutMs =
      opts?.timeoutMs !== undefined && opts.timeoutMs > 0
        ? connectTimeoutMs > 0
          ? Math.min(connectTimeoutMs, opts.timeoutMs)
          : opts.timeoutMs
        : connectTimeoutMs;

    return new Promise<void>((resolve, reject) => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | null = null;
      let onAbort: (() => void) | null = null;

      const cleanup = () => {
        this.connectAbort = null;
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        if (opts?.signal && onAbort) {
          opts.signal.removeEventListener("abort", onAbort);
          onAbort = null;
        }
      };

      const finishReject = (err: Error) => {
        if (settled) return;
        settled = true;
        cleanup();
        this.close(err);
        reject(err);
      };

      const finishResolve = () => {
        if (settled) return;
        settled = true;
        cleanup();
        this.lastUsedAt = Date.now();
        resolve();
      };

      this.connectAbort = finishReject;

      if (effectiveTimeoutMs > 0) {
        timer = setTimeout(() => {
          finishReject(
            new LunaDBTimeoutError(
              `Connection timed out after ${effectiveTimeoutMs}ms`,
            ),
          );
        }, effectiveTimeoutMs);
      }

      if (opts?.signal) {
        onAbort = () => {
          finishReject(createAbortError(opts.signal!));
        };
        opts.signal.addEventListener("abort", onAbort, { once: true });
      }

      let sock: tls.TLSSocket;
      try {
        sock = tls.connect(tlsOptions);
        // Disable Nagle's algorithm immediately to avoid Delayed ACK stalls on sequential frames (e.g. ACID Tx).
        sock.setNoDelay(true);
      } catch (err: any) {
        finishReject(
          new LunaDBConnectionError(
            `Failed to initiate TLS connection: ${err?.message ?? String(err)}`,
            { cause: err },
          ),
        );
        return;
      }
      this.socket = sock;

      sock.on("data", (chunk: Buffer) => {
        this.rx.append(chunk);
        this.tryProcessResponse();
      });

      sock.on("error", (err: Error) => {
        const connErr = new LunaDBConnectionError(
          `Socket error: ${err.message}`,
          { cause: err },
        );
        if (!settled) {
          finishReject(connErr);
        } else {
          this.handleClosed(connErr);
        }
      });

      sock.on("close", () => {
        const closeErr = new LunaDBConnectionError("Socket closed by peer");
        if (!settled) {
          finishReject(closeErr);
        } else {
          this.handleClosed(closeErr);
        }
      });

      sock.once("secureConnect", async () => {
        if (settled || this.isClosed) return;
        sock.setNoDelay(true);
        try {
          const helloDoc: Record<string, any> = {
            protocol_version: 3,
            client_name: "LunaDB-Client-NodeJS",
            client_version: "3.3.0",
            capabilities: [
              "structured_errors",
              "index_v2",
              "schema",
              "tx_options",
              "auth_token",
              "cursor",
              "analyze",
              "compact",
              "quota_errors",
              "timelines",
              "atomic_ops",
              "change_streams",
              "hybrid_search",
              "causal_reads",
              "mget",
              "rollups",
            ],
          };
          if (v2Opts?.database) {
            helloDoc.database = v2Opts.database;
          }
          const helloPayload = BSON.serialize(helloDoc);
          const helloFrame = buildFrame(
            CMD_HELLO,
            bytesArg(helloPayload, "hello"),
          );
          const helloRes = await this.sendFrame(helloFrame, {
            timeoutMs: effectiveTimeoutMs,
          });
          if (helloRes.status !== STATUS_OK) {
            finishReject(
              parseServerError(helloRes.status, helloRes.message, helloRes.data),
            );
            return;
          }
          if (helloRes.data.length > 0) {
            try {
              this.negotiatedServerInfo = BSON.deserialize(
                helloRes.data,
              ) as ServerInfo;
            } catch {
              // Ignore malformed optional metadata
            }
          }

          let authFrame: Buffer;
          if (v2Opts?.token) {
            authFrame = buildFrame(CMD_AUTH_TOKEN, {
              kind: "str",
              value: v2Opts.token,
              maxLen: MAX_TOKEN_FIELD_LEN,
              label: "token",
            });
          } else {
            authFrame = buildFrame(
              CMD_AUTHENTICATE,
              authArg(username, "username"),
              authArg(password, "password"),
            );
          }
          const res = await this.sendFrame(authFrame, {
            timeoutMs: effectiveTimeoutMs,
          });
          if (res.status !== STATUS_OK) {
            finishReject(parseServerError(res.status, res.message, res.data));
            return;
          }
          this.authenticatedUser = v2Opts?.token ? "token" : username;
          finishResolve();
        } catch (err: any) {
          finishReject(
            err instanceof Error
              ? err
              : new LunaDBConnectionError(String(err)),
          );
        }
      });
    });
  }

  private handleClosed(err: Error): void {
    const wasClosed = this.isClosed;
    this.isClosed = true;
    this.rx.clear();
    if (this.connectAbort) {
      const abortFn = this.connectAbort;
      this.connectAbort = null;
      abortFn(err);
    }
    this.failAllPending(err);
    if (!wasClosed && this.onCloseCallback) {
      const cb = this.onCloseCallback;
      this.onCloseCallback = null;
      cb();
    }
  }

  private clearRequestHooks(req: PendingRequest): void {
    if (req.timer) {
      clearTimeout(req.timer);
      req.timer = null;
    }
    if (req.signal && req.onAbort) {
      req.signal.removeEventListener("abort", req.onAbort);
      req.onAbort = null;
    }
  }

  private failAllPending(err: Error): void {
    if (this.activeRequest) {
      const req = this.activeRequest;
      this.activeRequest = null;
      this.clearRequestHooks(req);
      req.reject(err);
    }
    while (this.sendQueue.length > 0) {
      const req = this.sendQueue.shift()!;
      this.clearRequestHooks(req);
      req.reject(err);
    }
  }

  private tryProcessResponse(): void {
    while (this.rx.length >= 5) {
      if (this.watchSubFrameHandler) {
        const subLen = this.rx.peekUInt32LE(1);
        if (subLen > MAX_BYTES_LEN) {
          this.close(
            new LunaDBProtocolError(
              `Watch sub-frame length (${subLen} bytes) exceeds maximum allowed limit (${MAX_BYTES_LEN} bytes)`,
            ),
          );
          return;
        }
        const totalSub = 5 + subLen;
        if (this.rx.length < totalSub) {
          return;
        }
        const subBuf = this.rx.consume(totalSub);
        const subKind = subBuf[0];
        const subPayload =
          subLen === 0 ? EMPTY_BUFFER : subBuf.subarray(5, totalSub);
        try {
          this.watchSubFrameHandler(subKind, subPayload);
        } catch (err: any) {
          this.close(
            err instanceof Error ? err : new LunaDBProtocolError(String(err)),
          );
          return;
        }
        continue;
      }

      if (!this.activeRequest) {
        // Unexpected unsolicited bytes on a lockstep connection indicate framing desync.
        this.close(
          new LunaDBProtocolError(
            "Received unexpected unsolicited data from server",
          ),
        );
        return;
      }

      const msgLen = this.rx.peekUInt32LE(1);
      if (msgLen > MAX_STRING_LEN) {
        this.close(
          new LunaDBProtocolError(
            `Response message length (${msgLen} bytes) exceeds maximum allowed limit (${MAX_STRING_LEN} bytes)`,
          ),
        );
        return;
      }

      const reqForDataLen = 5 + msgLen + 4;
      if (this.rx.length < reqForDataLen) {
        return;
      }

      const dataLen = this.rx.peekUInt32LE(5 + msgLen);
      if (dataLen > MAX_BYTES_LEN) {
        this.close(
          new LunaDBProtocolError(
            `Response data length (${dataLen} bytes) exceeds maximum allowed limit (${MAX_BYTES_LEN} bytes)`,
          ),
        );
        return;
      }
      if (msgLen + dataLen > MAX_TOTAL_PAYLOAD_LEN) {
        this.close(
          new LunaDBProtocolError(
            `Total response payload (${msgLen + dataLen} bytes) exceeds maximum allowed limit (${MAX_TOTAL_PAYLOAD_LEN} bytes)`,
          ),
        );
        return;
      }

      const totalLen = reqForDataLen + dataLen;
      if (this.rx.length < totalLen) {
        return;
      }

      const frameBuf = this.rx.consume(totalLen);
      const status = frameBuf[0];
      const message = frameBuf.toString("utf8", 5, 5 + msgLen);
      const data =
        dataLen === 0
          ? EMPTY_BUFFER
          : frameBuf.subarray(reqForDataLen, totalLen);

      const req = this.activeRequest;
      this.activeRequest = null;
      this.clearRequestHooks(req);
      if (status === STATUS_OK && this.pendingWatchUpgrade) {
        const upg = this.pendingWatchUpgrade;
        this.pendingWatchUpgrade = null;
        this.watchSubFrameHandler = upg.onSubFrame;
        upg.onAck(data);
      } else {
        this.pendingWatchUpgrade = null;
      }
      req.resolve({ status, message, data });

      if (serverWillCloseConnection(status, message, data)) {
        // Server closes the socket immediately; reject any queued requests without writing to it.
        this.close(parseServerError(status, message, data));
        return;
      }

      if (this.sendQueue.length > 0) {
        this.pumpNext();
      }
    }
  }

  private readonly onSocketWriteDone = (err?: Error | null): void => {
    if (err) {
      this.close(
        new LunaDBConnectionError(`Socket write failed: ${err.message}`, {
          cause: err,
        }),
      );
    }
  };

  private dispatchActiveRequest(next: PendingRequest): void {
    this.activeRequest = next;

    if (next.timeoutMs > 0) {
      next.timer = setTimeout(() => {
        if (this.activeRequest === next) {
          this.close(
            new LunaDBTimeoutError(
              `Request timed out after ${next.timeoutMs}ms`,
            ),
          );
        }
      }, next.timeoutMs);
    }

    if (next.signal) {
      next.onAbort = () => {
        const abortErr = createAbortError(next.signal!);
        if (this.activeRequest === next) {
          // Request already hit the wire; stream state is indeterminate, so close socket.
          this.close(abortErr);
        }
      };
      next.signal.addEventListener("abort", next.onAbort, { once: true });
    }

    this.socket!.write(next.frame, this.onSocketWriteDone);
  }

  private pumpNext(): void {
    if (this.activeRequest || this.isClosed || !this.socket) {
      return;
    }
    const next = this.sendQueue.shift();
    if (!next) {
      return;
    }

    // Remove queued abort listener before checking aborted state or installing active hook.
    this.clearRequestHooks(next);

    if (next.signal?.aborted) {
      const abortErr = createAbortError(next.signal);
      next.reject(abortErr);
      this.pumpNext();
      return;
    }

    this.dispatchActiveRequest(next);
  }

  public sendFrame(
    frame: Buffer,
    opts?: { timeoutMs?: number; signal?: AbortSignal },
  ): Promise<CommandResponse> {
    if (this.isClosed || !this.socket || this.socket.destroyed) {
      return Promise.reject(new LunaDBConnectionError("Connection is closed"));
    }
    if (opts?.signal?.aborted) {
      return Promise.reject(createAbortError(opts.signal));
    }

    return new Promise<CommandResponse>((resolve, reject) => {
      const req: PendingRequest = {
        frame,
        timeoutMs: opts?.timeoutMs ?? 0,
        signal: opts?.signal,
        resolve,
        reject,
        timer: null,
        onAbort: null,
      };

      // Fast path: connection idle and queue empty -> write directly without queue push/shift or double listener bind.
      if (!this.activeRequest && this.sendQueue.length === 0) {
        this.dispatchActiveRequest(req);
        return;
      }

      // If waiting in queue and aborted before hitting wire, remove cleanly without closing socket.
      if (opts?.signal) {
        const onQueuedAbort = () => {
          const idx = this.sendQueue.indexOf(req);
          if (idx !== -1) {
            this.sendQueue.splice(idx, 1);
            this.clearRequestHooks(req);
            req.reject(createAbortError(opts.signal!));
          }
        };
        req.onAbort = onQueuedAbort;
        opts.signal.addEventListener("abort", onQueuedAbort, { once: true });
      }

      this.sendQueue.push(req);
      if (!this.activeRequest) {
        this.pumpNext();
      }
    });
  }

  public close(reason?: Error): void {
    const err = reason ?? new LunaDBConnectionError("Connection closed");
    this.handleClosed(err);
    if (this.socket && !this.socket.destroyed) {
      this.socket.destroy();
    }
  }
}

function createAbortError(signal: AbortSignal): Error {
  if (signal.reason instanceof Error) {
    return signal.reason;
  }
  const err = new Error(
    typeof signal.reason === "string"
      ? signal.reason
      : "Operation was aborted",
  );
  err.name = "AbortError";
  return err;
}

// --- Stateful Transaction Class ---

export class Tx {
  private closed = false;
  public readonly id: string;

  constructor(
    private readonly client: LunaDBClient,
    private readonly conn: LunaDBConnection,
    txId: string,
  ) {
    this.id = txId;
  }

  private abortLocal(): void {
    if (!this.closed) {
      this.closed = true;
      this.client.discardConnection(this.conn);
    }
  }

  private async execute(
    frame: Buffer,
    opts?: OperationOptions,
    allowNotFound = false,
  ): Promise<CommandResponse> {
    if (this.closed) {
      throw new LunaDBConnectionError("Transaction is already closed");
    }

    let res: CommandResponse;
    try {
      res = await this.conn.sendFrame(frame, {
        timeoutMs: opts?.timeoutMs ?? this.client.defaultRequestTimeoutMs,
        signal: opts?.signal,
      });
    } catch (err) {
      // Transport / framing / timeout / abort error -> server rolls back on disconnect.
      this.abortLocal();
      throw err;
    }

    if (serverWillCloseConnection(res.status, res.message, res.data)) {
      if (res.status === STATUS_UNAUTHORIZED) {
        this.client.markUnauthenticated();
      }
      const evictPool = isPoolGenerationEvictionCode(
        extractStructuredErrorCode(res.status, res.data),
      );
      this.abortLocal();
      if (evictPool) {
        this.client.evictIdleUpTo(Date.now());
      }
      throw parseServerError(res.status, res.message, res.data);
    }

    if (
      res.status !== STATUS_OK &&
      !(allowNotFound && res.status === STATUS_NOT_FOUND)
    ) {
      // Logical server error: keep transaction OPEN and connection ALIVE
      // so the caller can invoke rollback() explicitly.
      throw parseServerError(res.status, res.message, res.data);
    }

    return res;
  }

  /** Retrieves an item inside the transaction (Read-Your-Own-Writes). */
  public async collectionItemGet<T = any>(
    col: string,
    key: string,
    opts?: OperationOptions,
  ): Promise<GetResult<T>> {
    const frame = buildStr2Frame(
      CMD_COLLECTION_ITEM_GET,
      col,
      "collection",
      key,
      "key",
    );
    const res = await this.execute(frame, opts, true);
    if (res.status === STATUS_NOT_FOUND) {
      return { found: false, message: res.message, value: null };
    }
    return {
      found: true,
      message: res.message,
      value: this.client.deserializeBSON<T>(res.data),
    };
  }

  /** Batch-fetches multiple items within the transaction (Read-Your-Own-Writes). */
  public async collectionItemGetMany<T = any>(
    col: string,
    keys: string[],
    opts?: OperationOptions,
  ): Promise<MGetResult<T>> {
    if (keys.length > MAX_MGET_KEYS) {
      throw new LunaDBProtocolError(
        `mget keys count (${keys.length}) exceeds maximum allowed limit (${MAX_MGET_KEYS})`,
      );
    }
    const frame = buildFrame(
      CMD_COLLECTION_ITEM_GET_MANY,
      strArg(col, "collection"),
      keysArg(keys),
    );
    const res = await this.execute(frame, opts);
    const decoded =
      res.data.length > 0
        ? this.client.deserializeBSON<{
            results?: Array<MGetItem<T>>;
            missing?: string[];
          }>(res.data)
        : {};
    const results = Array.isArray(decoded.results) ? decoded.results : [];
    const documents: Record<string, T> = {};
    for (const item of results) {
      documents[item._id] = item.doc;
    }
    return {
      results,
      documents,
      missing: Array.isArray(decoded.missing) ? decoded.missing : [],
      message: res.message,
    };
  }

  public async collectionItemSet<T = any>(
    col: string,
    value: T,
    key: string = "",
    opts?: OperationOptions,
  ): Promise<MutationResult<T>> {
    const frame = buildStr2BytesFrame(
      CMD_COLLECTION_ITEM_SET,
      col,
      "collection",
      key,
      "key",
      this.client.serializeBSON(value as any),
      "document",
    );
    const res = await this.execute(frame, opts);
    let data: T | undefined;
    let commitLsn: number | undefined;
    if (res.data.length > 0) {
      const decoded = this.client.deserializeBSON<{
        document?: T;
        commit_lsn?: number | bigint;
      }>(res.data);
      if (decoded.document !== undefined) {
        data = decoded.document;
      } else {
        data = decoded as unknown as T;
      }
      if (decoded.commit_lsn !== undefined && Number(decoded.commit_lsn) > 0) {
        commitLsn = Number(decoded.commit_lsn);
      }
    }
    return { message: res.message, data, commitLsn };
  }

  public async collectionItemSetMany<T extends Record<string, any> = any>(
    col: string,
    items: T[],
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_ITEM_SET_MANY,
      col,
      "collection",
      this.client.serializeBSON({ array: items }),
      "items",
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async collectionItemUpdate<T = any>(
    col: string,
    key: string,
    patch: Partial<T> | AtomicUpdateOperators<T> | Record<string, any>,
    opts?: OperationOptions,
  ): Promise<MutationResult<T>> {
    const upd = normalizePatchToMutateUpdate(patch as Record<string, any>);
    const res = await this.collectionItemMutate<T>(col, key, upd, {
      ...opts,
      returnDocument: "after",
    });
    if (!res.matched) {
      throw new LunaDBError(STATUS_NOT_FOUND, "NOT FOUND", { code: ERR_NOT_FOUND });
    }
    return {
      message: res.message,
      data: res.value ?? undefined,
      commitLsn: res.commitLsn,
    };
  }

  public async collectionItemMutate<T = any>(
    col: string,
    key: string,
    update: AtomicUpdateOperators<T> | Partial<T> | Record<string, any>,
    opts?: MutateOptions,
  ): Promise<MutateResult<T>> {
    const reqDoc: Record<string, any> = { update };
    if (opts?.condition) reqDoc.condition = opts.condition;
    if (opts?.upsert) reqDoc.upsert = true;
    if (opts?.returnDocument) reqDoc.return_document = opts.returnDocument;
    const frame = buildStr2BytesFrame(
      CMD_COLLECTION_ITEM_MUTATE,
      col,
      "collection",
      key,
      "key",
      this.client.serializeBSON(reqDoc),
      "mutate_request",
    );
    const res = await this.execute(frame, opts);
    const decoded = res.data.length > 0
      ? this.client.deserializeBSON<{
          matched?: boolean;
          modified?: boolean;
          upserted?: boolean;
          exists?: boolean;
          key?: string;
          commit_lsn?: number | bigint;
          document?: T;
        }>(res.data)
      : {};
    const lsn =
      decoded.commit_lsn !== undefined && Number(decoded.commit_lsn) > 0
        ? Number(decoded.commit_lsn)
        : undefined;
    return {
      matched: Boolean(decoded.matched),
      modified: Boolean(decoded.modified),
      upserted: Boolean(decoded.upserted),
      exists: Boolean(decoded.exists),
      key: typeof decoded.key === "string" ? decoded.key : key,
      commitLsn: lsn,
      value: decoded.document !== undefined ? decoded.document : null,
      message: res.message,
    };
  }

  public async collectionItemUpdateMany<T = any>(
    col: string,
    items: Array<{ _id: string; patch: Partial<T> | Record<string, any> }>,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_ITEM_UPDATE_MANY,
      col,
      "collection",
      this.client.serializeBSON({ array: items }),
      "items",
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async collectionItemDelete(
    col: string,
    key: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildStr2Frame(
      CMD_COLLECTION_ITEM_DELETE,
      col,
      "collection",
      key,
      "key",
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async collectionItemDeleteMany(
    col: string,
    keys: string[],
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildFrame(
      CMD_COLLECTION_ITEM_DELETE_MANY,
      strArg(col, "collection"),
      keysArg(keys),
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async collectionQuery<T = any>(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<T> {
    const page = await this.collectionQueryPage<T>(col, query, opts);
    return page.results;
  }

  /** Executes a structured query inside the transaction (Read-Your-Own-Writes). */
  public async collectionQueryPage<T = any>(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<QueryPageResult<T>> {
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_QUERY,
      col,
      "collection",
      this.client.serializeBSON(query),
      "query",
    );
    const res = await this.execute(frame, opts);
    const decoded = this.client.deserializeBSON<{
      results?: any;
      next_cursor?: string;
    }>(res.data);
    const results =
      decoded.results === null || decoded.results === undefined
        ? ([] as unknown as T)
        : (decoded.results as T);
    const nextCursor =
      typeof decoded.next_cursor === "string" &&
      decoded.next_cursor.length > 0
        ? decoded.next_cursor
        : null;
    return { results, nextCursor };
  }

  public async collectionUpdateWhere<T = any>(
    col: string,
    query: Query,
    patch: Partial<T> | Record<string, any>,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildFrame(
      CMD_COLLECTION_UPDATE_WHERE,
      strArg(col, "collection"),
      bytesArg(this.client.serializeBSON(query), "query"),
      bytesArg(this.client.serializeBSON(patch as any), "patch"),
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async collectionDeleteWhere(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildFrame(
      CMD_COLLECTION_DELETE_WHERE,
      strArg(col, "collection"),
      bytesArg(this.client.serializeBSON(query), "query"),
    );
    const res = await this.execute(frame, opts);
    return { message: res.message };
  }

  public async rollback(opts?: OperationOptions): Promise<MutationResult> {
    if (this.closed) {
      return { message: "Already closed" };
    }
    this.closed = true;

    let res: CommandResponse;
    try {
      res = await this.conn.sendFrame(FRAME_ROLLBACK, {
        timeoutMs: opts?.timeoutMs ?? this.client.defaultRequestTimeoutMs,
        signal: opts?.signal,
      });
    } catch (err) {
      this.client.discardConnection(this.conn);
      throw err;
    }

    if (serverWillCloseConnection(res.status, res.message, res.data)) {
      if (res.status === STATUS_UNAUTHORIZED) {
        this.client.markUnauthenticated();
      }
      const evictPool = isPoolGenerationEvictionCode(
        extractStructuredErrorCode(res.status, res.data),
      );
      this.client.discardConnection(this.conn);
      if (evictPool) {
        this.client.evictIdleUpTo(Date.now());
      }
      throw parseServerError(res.status, res.message, res.data);
    }

    if (res.status !== STATUS_OK) {
      // Defense in depth: if ROLLBACK fails with any non-OK server response (e.g. ERR_RATE_LIMITED),
      // the server may still hold an open transaction on this socket. Destroy it instead of poisoning the pool.
      this.client.discardConnection(this.conn);
      throw parseServerError(res.status, res.message, res.data);
    }
    this.client.release(this.conn);
    const commitLsn = extractCommitLsnFromResponse(res.data);
    return { message: res.message, commitLsn };
  }

  public async commit(opts?: OperationOptions): Promise<MutationResult> {
    if (this.closed) {
      throw new LunaDBConnectionError("Transaction is already closed");
    }
    this.closed = true;

    let res: CommandResponse;
    try {
      res = await this.conn.sendFrame(FRAME_COMMIT, {
        timeoutMs: opts?.timeoutMs ?? this.client.defaultRequestTimeoutMs,
        signal: opts?.signal,
      });
    } catch (err) {
      this.client.discardConnection(this.conn);
      throw err;
    }

    if (serverWillCloseConnection(res.status, res.message, res.data)) {
      if (res.status === STATUS_UNAUTHORIZED) {
        this.client.markUnauthenticated();
      }
      const evictPool = isPoolGenerationEvictionCode(
        extractStructuredErrorCode(res.status, res.data),
      );
      this.client.discardConnection(this.conn);
      if (evictPool) {
        this.client.evictIdleUpTo(Date.now());
      }
      throw parseServerError(res.status, res.message, res.data);
    }

    // Server clears CurrentTransactionID inside HandleCommit, EXCEPT when rejected earlier in the dispatcher
    // (such as ERR_RATE_LIMITED) where the transaction remains open on the socket. Destroy the socket in that case.
    if (
      res.status !== STATUS_OK &&
      extractStructuredErrorCode(res.status, res.data) === ERR_RATE_LIMITED
    ) {
      this.client.discardConnection(this.conn);
      throw parseServerError(res.status, res.message, res.data);
    }
    this.client.release(this.conn);
    if (res.status !== STATUS_OK) {
      throw parseServerError(res.status, res.message, res.data);
    }
    const commitLsn = extractCommitLsnFromResponse(res.data);
    if (commitLsn && commitLsn > 0) {
      this.client.observeLsn(commitLsn);
    }
    return { message: res.message, commitLsn };
  }
}

// --- Pool Waiter ---

interface PoolWaiter {
  resolve: (conn: LunaDBConnection) => void;
  reject: (err: Error) => void;
  settled: boolean;
  timer: ReturnType<typeof setTimeout> | null;
  signal?: AbortSignal;
  onAbort: (() => void) | null;
}

// --- Main Client (Connection Pool Manager) ---

function isIdempotentReadCommand(cmd: number): boolean {
  return (
    cmd === CMD_COLLECTION_LIST ||
    cmd === CMD_COLLECTION_INDEX_LIST ||
    cmd === CMD_COLLECTION_ITEM_GET ||
    cmd === CMD_COLLECTION_ITEM_GET_MANY ||
    cmd === CMD_COLLECTION_ITEM_LIST ||
    cmd === CMD_COLLECTION_QUERY ||
    cmd === CMD_COLLECTION_SCHEMA_GET ||
    cmd === CMD_ROLLUP_LIST ||
    cmd === CMD_ROLLUP_QUERY
  );
}

interface DialReservation {
  conn: LunaDBConnection | null;
}

export class LunaDBClient {
  private readonly host: string;
  private readonly port: number;
  private readonly targetDatabase: string;
  private readonly username: string;
  private password: string;
  private token: string;
  private readonly serverCertPath: string | null;
  private readonly inlineCA?: string | Buffer | Array<string | Buffer>;
  private readonly servername?: string;
  private readonly rejectUnauthorized: boolean;
  private readonly poolSize: number;
  private readonly maxIdleTimeMs: number;
  private readonly wakeRetryAttempts: number;
  private readonly connectTimeoutMs: number;
  public readonly defaultRequestTimeoutMs: number;
  private readonly acquireTimeoutMs: number;
  private readonly bsonSerializeOptions: SerializeOptions;
  private readonly bsonDeserializeOptions: DeserializeOptions;

  private cachedCA: Array<string | Buffer> | undefined;
  private closed = false;
  private authenticated = false;
  private authedUser: string | null = null;
  private negotiatedServerInfo: ServerInfo | null = null;
  private defaultReadPreference: ReadPreference = "primary";
  private lastSeenWriteLsn = 0;

  private readonly allConnections = new Set<LunaDBConnection>();
  private readonly inFlightDials = new Set<DialReservation>();
  private readonly activeWatchers = new Set<() => void>();
  private readonly idlePool: LunaDBConnection[] = [];
  private readonly inUse = new Set<LunaDBConnection>();
  private readonly waiters: PoolWaiter[] = [];

  /** Creates a client from a `LunaDBClientOptions` object or a `lunadb://` / `lunadbs://` connection URI. */
  constructor(optionsOrUri: LunaDBClientOptions | string) {
    let opts: LunaDBClientOptions;
    if (typeof optionsOrUri === "string") {
      opts = parseLunaDBURI(optionsOrUri);
    } else if (typeof optionsOrUri === "object" && optionsOrUri !== null) {
      opts = optionsOrUri;
    } else {
      throw new TypeError(
        "LunaDBClient expects a LunaDBClientOptions object or a 'lunadb://' connection URI",
      );
    }

    if (!opts.host || typeof opts.host !== "string") {
      throw new TypeError("LunaDBClient requires a non-empty host");
    }
    const resolvedPort = opts.port ?? DEFAULT_PORT;
    if (!Number.isInteger(resolvedPort) || resolvedPort <= 0 || resolvedPort > 65535) {
      throw new RangeError("port must be an integer between 1 and 65535");
    }

    const resolvedPoolSize = opts.poolSize ?? DEFAULT_POOL_SIZE;
    if (!Number.isFinite(resolvedPoolSize) || resolvedPoolSize < 1) {
      throw new RangeError("poolSize must be a positive integer >= 1");
    }

    this.host = opts.host;
    this.port = resolvedPort;
    this.targetDatabase = opts.database ?? "";
    this.username = opts.username ?? "";
    this.password = opts.password ?? "";
    this.token = opts.token ?? "";
    this.serverCertPath = opts.serverCertPath ?? null;
    this.inlineCA = opts.ca;
    this.servername = opts.servername;
    this.rejectUnauthorized = opts.rejectUnauthorized ?? true;
    this.poolSize = Math.floor(resolvedPoolSize);
    const rawMaxIdle = opts.maxIdleTimeMs ?? DEFAULT_MAX_IDLE_TIME_MS;
    this.maxIdleTimeMs = rawMaxIdle > 0 ? Math.floor(rawMaxIdle) : 0;
    const rawWakeRetries = opts.wakeRetryAttempts ?? DEFAULT_WAKE_RETRY_ATTEMPTS;
    this.wakeRetryAttempts = rawWakeRetries > 0 ? Math.floor(rawWakeRetries) : 0;
    this.connectTimeoutMs =
      opts.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
    this.defaultRequestTimeoutMs =
      opts.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    this.acquireTimeoutMs =
      opts.acquireTimeoutMs ?? DEFAULT_ACQUIRE_TIMEOUT_MS;
    this.bsonSerializeOptions = {
      ignoreUndefined: true,
      ...opts.bsonSerializeOptions,
    };

    const deserOpts: DeserializeOptions = { ...opts.bsonDeserializeOptions };
    if (deserOpts.useBigInt64 === true) {
      // js-bson v7 forbids combining useBigInt64: true with promoteLongs: false / promoteValues: false.
      delete deserOpts.promoteLongs;
    } else if (deserOpts.promoteLongs === undefined) {
      deserOpts.promoteLongs = true;
    }
    this.bsonDeserializeOptions = deserOpts;
    if (opts.readPreference === "secondaryPreferred") {
      this.defaultReadPreference = "secondaryPreferred";
    }
  }

  /** Creates a `LunaDBClient` from a `lunadb://` or `lunadbs://` connection URI with optional overrides. */
  public static fromURI(
    uri: string,
    overrides?: Partial<LunaDBClientOptions>,
  ): LunaDBClient {
    const parsed = parseLunaDBURI(uri);
    return new LunaDBClient(overrides ? { ...parsed, ...overrides } : parsed);
  }

  public get database(): string {
    return this.targetDatabase;
  }

  public sessionLsn(): number {
    return this.lastSeenWriteLsn;
  }

  public observeLsn(lsn: number): void {
    if (Number.isFinite(lsn) && lsn > this.lastSeenWriteLsn) {
      this.lastSeenWriteLsn = Math.floor(lsn);
    }
  }

  public get readPreference(): ReadPreference {
    return this.defaultReadPreference;
  }

  public setReadPreference(pref: ReadPreference): void {
    this.defaultReadPreference = pref === "secondaryPreferred" ? "secondaryPreferred" : "primary";
  }

  public get isAuthenticatedSession(): boolean {
    return this.authenticated && !this.closed;
  }

  public get authenticatedUser(): string | null {
    return this.authenticated && !this.closed ? this.authedUser : null;
  }

  public get serverInfo(): ServerInfo | null {
    if (!this.negotiatedServerInfo) return null;
    return {
      ...this.negotiatedServerInfo,
      capabilities: [...(this.negotiatedServerInfo.capabilities ?? [])],
    };
  }

  public markUnauthenticated(): void {
    this.authenticated = false;
    this.authedUser = null;
  }

  /** @internal */
  public serializeBSON(doc: Record<string, any>): Uint8Array {
    return BSON.serialize(doc, this.bsonSerializeOptions);
  }

  /** @internal */
  public deserializeBSON<T = any>(buf: Buffer): T {
    if (buf.length === 0) {
      throw new LunaDBProtocolError("Empty BSON payload from server");
    }
    return BSON.deserialize(buf, this.bsonDeserializeOptions) as T;
  }

  private validateCredentials(): void {
    if (this.token) {
      const tokLen = Buffer.byteLength(this.token, "utf8");
      if (tokLen > MAX_TOKEN_FIELD_LEN) {
        throw new LunaDBProtocolError(
          `Auth token exceeds maximum length (${MAX_TOKEN_FIELD_LEN} bytes)`,
        );
      }
      return;
    }
    if (!this.username || !this.password) {
      throw new LunaDBProtocolError("Username and password (or token) are required");
    }
    const userLen = Buffer.byteLength(this.username, "utf8");
    const passLen = Buffer.byteLength(this.password, "utf8");
    if (userLen > MAX_AUTH_FIELD_LEN) {
      throw new LunaDBProtocolError(
        `Username exceeds maximum length (${MAX_AUTH_FIELD_LEN} bytes)`,
      );
    }
    if (passLen > MAX_BCRYPT_PASSWORD_BYTES) {
      throw new LunaDBProtocolError(
        `Password exceeds maximum bcrypt length (${MAX_BCRYPT_PASSWORD_BYTES} bytes)`,
      );
    }
  }

  private buildTLSOptions(): tls.ConnectionOptions {
    if (this.cachedCA === undefined) {
      if (this.inlineCA !== undefined) {
        const list = Array.isArray(this.inlineCA)
          ? this.inlineCA
          : [this.inlineCA];
        if (list.length === 0) {
          throw new LunaDBConnectionError("CA certificate list cannot be empty");
        }
        for (const item of list) {
          const text = Buffer.isBuffer(item) ? item.toString("utf8") : item;
          if (!text.includes("BEGIN CERTIFICATE")) {
            throw new LunaDBConnectionError("Invalid PEM CA certificate provided");
          }
        }
        this.cachedCA = list;
      } else if (this.serverCertPath) {
        const pemData = fs.readFileSync(this.serverCertPath);
        if (!pemData.toString("utf8").includes("BEGIN CERTIFICATE")) {
          throw new LunaDBConnectionError(
            `Invalid PEM certificate in '${this.serverCertPath}'`,
          );
        }
        this.cachedCA = [pemData];
      }
    }

    const opts: tls.ConnectionOptions = {
      host: this.host,
      port: this.port,
      minVersion: "TLSv1.2",
      rejectUnauthorized: this.rejectUnauthorized,
    };
    const sni =
      this.servername ?? (net.isIP(this.host) === 0 ? this.host : undefined);
    if (sni) {
      opts.servername = sni;
    }
    if (this.cachedCA) {
      opts.ca = this.cachedCA;
    }
    return opts;
  }

  public async connect(opts?: OperationOptions): Promise<void> {
    if (this.closed) {
      throw new LunaDBConnectionError("Client is closed");
    }
    this.validateCredentials();
    const conn = await this.acquire(opts);
    this.release(conn);
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    this.authenticated = false;
    this.authedUser = null;
    this.password = "";
    this.token = "";

    const closeErr = new LunaDBConnectionError("Client closed");
    while (this.waiters.length > 0) {
      const w = this.waiters.shift()!;
      this.settleWaiterReject(w, closeErr);
    }

    const watchers = Array.from(this.activeWatchers);
    this.activeWatchers.clear();
    for (const stopWatcher of watchers) {
      stopWatcher();
    }

    const snapshot: LunaDBConnection[] = [...Array.from(this.allConnections)];
    for (const resv of this.inFlightDials) {
      if (resv.conn) {
        snapshot.push(resv.conn);
      }
    }
    this.allConnections.clear();
    this.inFlightDials.clear();
    this.idlePool.length = 0;
    this.inUse.clear();
    for (const conn of snapshot) {
      conn.close(closeErr);
    }
  }

  private clearWaiterHooks(w: PoolWaiter): void {
    if (w.timer) {
      clearTimeout(w.timer);
      w.timer = null;
    }
    if (w.signal && w.onAbort) {
      w.signal.removeEventListener("abort", w.onAbort);
      w.onAbort = null;
    }
  }

  private settleWaiterResolve(w: PoolWaiter, conn: LunaDBConnection): boolean {
    if (w.settled) return false;
    w.settled = true;
    this.clearWaiterHooks(w);
    w.resolve(conn);
    return true;
  }

  private settleWaiterReject(w: PoolWaiter, err: Error): void {
    if (w.settled) return;
    w.settled = true;
    this.clearWaiterHooks(w);
    w.reject(err);
  }

  private isIdleExpired(conn: LunaDBConnection, now: number): boolean {
    return this.maxIdleTimeMs > 0 && now - conn.lastUsedAt > this.maxIdleTimeMs;
  }

  private async dialFreshConnection(
    opts?: OperationOptions,
  ): Promise<LunaDBConnection> {
    this.validateCredentials();
    const tlsOptions = this.buildTLSOptions();

    const reservation: DialReservation = { conn: null };
    this.inFlightDials.add(reservation);
    let succeeded = false;

    try {
      let lastErr: unknown;
      for (let attempt = 0; attempt <= this.wakeRetryAttempts; attempt++) {
        if (this.closed) {
          throw new LunaDBConnectionError("Client is closed");
        }
        if (opts?.signal?.aborted) {
          throw createAbortError(opts.signal);
        }

        const conn = new LunaDBConnection();
        reservation.conn = conn;

        try {
          await conn.connect(
            tlsOptions,
            this.username,
            this.password,
            this.connectTimeoutMs,
            () => {
              // Invoked asynchronously or synchronously when socket closes.
              this.onSocketClosed(conn);
            },
            opts,
            {
              token: this.token || undefined,
              database: this.targetDatabase || undefined,
            },
          );
        } catch (err: unknown) {
          if (reservation.conn === conn) {
            reservation.conn = null;
          }
          lastErr = err;
          if (
            err instanceof LunaDBError &&
            err.code === ERR_ENDPOINT_WAKING &&
            attempt < this.wakeRetryAttempts &&
            !this.closed
          ) {
            await sleepWithSignal(100, attempt, opts?.signal);
            continue;
          }
          throw err instanceof Error
            ? err
            : new LunaDBConnectionError(String(err));
        }

        reservation.conn = null;
        if (this.closed) {
          conn.close(new LunaDBConnectionError("Client closed"));
          throw new LunaDBConnectionError("Client closed");
        }

        if (conn.negotiatedServerInfo) {
          this.negotiatedServerInfo = conn.negotiatedServerInfo;
        }
        this.allConnections.add(conn);
        succeeded = true;
        this.authenticated = true;
        this.authedUser = conn.authenticatedUser;
        return conn;
      }

      throw lastErr instanceof Error
        ? lastErr
        : new LunaDBConnectionError(String(lastErr));
    } finally {
      this.inFlightDials.delete(reservation);
      if (!succeeded && !this.closed) {
        this.drainWaiters();
      }
    }
  }

  private onSocketClosed(conn: LunaDBConnection): void {
    const removedAll = this.allConnections.delete(conn);
    const idleIdx = this.idlePool.indexOf(conn);
    if (idleIdx !== -1) {
      this.idlePool.splice(idleIdx, 1);
    }
    const removedInUse = this.inUse.delete(conn);
    if (removedAll || idleIdx !== -1 || removedInUse) {
      this.drainWaiters();
    }
  }

  private drainWaiters(): void {
    if (this.closed) return;

    const now = Date.now();
    while (this.waiters.length > 0) {
      // 1. Hand off healthy non-expired idle connections first (LIFO).
      let idleConn: LunaDBConnection | undefined;
      while (this.idlePool.length > 0) {
        const candidate = this.idlePool.pop()!;
        if (!candidate.isClosed && this.allConnections.has(candidate)) {
          if (this.isIdleExpired(candidate, now)) {
            this.allConnections.delete(candidate);
            candidate.close(new LunaDBConnectionError("Idle connection expired"));
            continue;
          }
          idleConn = candidate;
          break;
        }
        this.allConnections.delete(candidate);
      }

      if (idleConn) {
        const w = this.waiters.shift()!;
        if (w.settled) {
          this.idlePool.push(idleConn);
          continue;
        }
        this.inUse.add(idleConn);
        this.settleWaiterResolve(w, idleConn);
        continue;
      }

      // 2. If capacity is available, dial a new connection for the head waiter.
      if (this.allConnections.size + this.inFlightDials.size < this.poolSize) {
        const w = this.waiters.shift()!;
        if (w.settled) {
          continue;
        }
        this.dialFreshConnection(
          w.signal ? { signal: w.signal } : undefined,
        ).then(
          (conn) => {
            if (w.settled || this.closed) {
              if (this.closed) {
                this.discardConnection(conn);
              } else {
                this.inUse.add(conn);
                this.release(conn);
              }
              return;
            }
            this.inUse.add(conn);
            this.settleWaiterResolve(w, conn);
          },
          (err: Error) => {
            this.settleWaiterReject(w, err);
          },
        );
        continue;
      }

      break;
    }
  }

  private async acquire(opts?: OperationOptions): Promise<LunaDBConnection> {
    const { conn } = await this.acquireWithState(opts);
    return conn;
  }

  private async acquireWithState(
    opts?: OperationOptions,
  ): Promise<{ conn: LunaDBConnection; reusedIdle: boolean }> {
    if (this.closed) {
      throw new LunaDBConnectionError("Client is closed");
    }
    if (opts?.signal?.aborted) {
      throw createAbortError(opts.signal);
    }

    // 1. Pop healthy non-expired idle connection (LIFO).
    const now = Date.now();
    while (this.idlePool.length > 0) {
      const candidate = this.idlePool.pop()!;
      if (!candidate.isClosed && this.allConnections.has(candidate)) {
        if (this.isIdleExpired(candidate, now)) {
          this.allConnections.delete(candidate);
          candidate.close(new LunaDBConnectionError("Idle connection expired"));
          continue;
        }
        this.inUse.add(candidate);
        return { conn: candidate, reusedIdle: true };
      }
      this.allConnections.delete(candidate);
    }

    // 2. Dial fresh connection if under poolSize limit.
    if (this.allConnections.size + this.inFlightDials.size < this.poolSize) {
      const conn = await this.dialFreshConnection(opts);
      if (this.closed || conn.isClosed) {
        this.discardConnection(conn);
        throw new LunaDBConnectionError("Client is closed");
      }
      this.inUse.add(conn);
      return { conn, reusedIdle: false };
    }

    // 3. Queue waiter with AcquireTimeout & AbortSignal support.
    const acquireTimeout = opts?.timeoutMs ?? this.acquireTimeoutMs;
    const waitedConn = await new Promise<LunaDBConnection>((resolve, reject) => {
      const waiter: PoolWaiter = {
        resolve,
        reject,
        settled: false,
        timer: null,
        signal: opts?.signal,
        onAbort: null,
      };

      const removeFromQueue = () => {
        const idx = this.waiters.indexOf(waiter);
        if (idx !== -1) {
          this.waiters.splice(idx, 1);
        }
      };

      if (acquireTimeout > 0) {
        waiter.timer = setTimeout(() => {
          removeFromQueue();
          this.settleWaiterReject(
            waiter,
            new LunaDBTimeoutError(
              `Timed out waiting for connection from pool after ${acquireTimeout}ms`,
            ),
          );
        }, acquireTimeout);
      }

      if (opts?.signal) {
        waiter.onAbort = () => {
          removeFromQueue();
          this.settleWaiterReject(waiter, createAbortError(opts.signal!));
        };
        opts.signal.addEventListener("abort", waiter.onAbort, { once: true });
      }

      this.waiters.push(waiter);
    });
    return { conn: waitedConn, reusedIdle: true };
  }

  /** @internal Returns a healthy connection to the pool (idempotent per borrow). */
  public release(conn: LunaDBConnection): void {
    if (!this.inUse.delete(conn)) {
      return;
    }
    if (this.closed || conn.isClosed || !this.allConnections.has(conn)) {
      this.discardConnection(conn);
      return;
    }
    conn.lastUsedAt = Date.now();
    this.idlePool.push(conn);
    this.drainWaiters();
  }

  /** @internal Closes and removes a broken connection from the pool and wakes waiters. */
  public discardConnection(conn: LunaDBConnection): void {
    this.inUse.delete(conn);
    const idleIdx = this.idlePool.indexOf(conn);
    if (idleIdx !== -1) {
      this.idlePool.splice(idleIdx, 1);
    }
    this.allConnections.delete(conn);
    if (!conn.isClosed) {
      conn.close();
    }
    this.drainWaiters();
  }

  /** @internal */
  public evictIdleUpTo(cutoffMs: number): void {
    if (this.closed || this.idlePool.length === 0) return;
    const toClose: LunaDBConnection[] = [];
    for (let i = this.idlePool.length - 1; i >= 0; i--) {
      const candidate = this.idlePool[i];
      if (candidate.isClosed || candidate.lastUsedAt <= cutoffMs) {
        this.idlePool.splice(i, 1);
        this.allConnections.delete(candidate);
        toClose.push(candidate);
      }
    }
    for (const c of toClose) {
      if (!c.isClosed) {
        c.close(new LunaDBConnectionError("Stale idle connection evicted"));
      }
    }
    if (toClose.length > 0) {
      this.drainWaiters();
    }
  }

  private async execute<T>(
    frame: Buffer,
    parser: (res: CommandResponse) => T,
    opts?: OperationOptions,
    allowNotFound = false,
  ): Promise<T> {
    const cmd = frame.length > 0 ? frame[0] : 0;
    let { conn, reusedIdle } = await this.acquireWithState(opts);

    let res: CommandResponse;
    try {
      res = await conn.sendFrame(frame, {
        timeoutMs: opts?.timeoutMs ?? this.defaultRequestTimeoutMs,
        signal: opts?.signal,
      });
    } catch (err) {
      const failedAt = conn.lastUsedAt;
      this.discardConnection(conn);
      if (
        reusedIdle &&
        err instanceof LunaDBConnectionError &&
        !this.closed &&
        !opts?.signal?.aborted
      ) {
        this.evictIdleUpTo(failedAt);
        // Safe dead-socket recovery: ONLY retry once for strictly idempotent read opcodes on a reused idle socket.
        // Never auto-retry mutations once bytes are written!
        if (isIdempotentReadCommand(cmd)) {
          ({ conn } = await this.acquireWithState(opts));
          try {
            res = await conn.sendFrame(frame, {
              timeoutMs: opts?.timeoutMs ?? this.defaultRequestTimeoutMs,
              signal: opts?.signal,
            });
          } catch (err2) {
            this.discardConnection(conn);
            throw err2;
          }
        } else {
          throw err;
        }
      } else {
        throw err;
      }
    }

    if (serverWillCloseConnection(res.status, res.message, res.data)) {
      if (res.status === STATUS_UNAUTHORIZED) {
        this.markUnauthenticated();
      }
      const evictPool = isPoolGenerationEvictionCode(
        extractStructuredErrorCode(res.status, res.data),
      );
      this.discardConnection(conn);
      if (evictPool) {
        this.evictIdleUpTo(Date.now());
      }
      throw parseServerError(res.status, res.message, res.data);
    }

    // Release healthy connection BEFORE invoking parser(res) or throwing logical errors,
    // so parser failures never double-release or close another caller's live socket.
    this.release(conn);

    if (
      res.status !== STATUS_OK &&
      !(allowNotFound && res.status === STATUS_NOT_FOUND)
    ) {
      throw parseServerError(res.status, res.message, res.data);
    }

    return parser(res);
  }

  // =========================================================================
  // TRANSACTIONS
  // =========================================================================

  public async begin(opts?: BeginOptions): Promise<Tx> {
    const txOptsDoc: Record<string, any> = {};
    if (opts?.readOnly) txOptsDoc.read_only = true;
    if (opts?.txTimeoutMs !== undefined && opts.txTimeoutMs > 0) {
      txOptsDoc.timeout_ms = opts.txTimeoutMs;
    }
    if (opts?.maxWriteBytes !== undefined && opts.maxWriteBytes > 0) {
      txOptsDoc.max_write_bytes = opts.maxWriteBytes;
    }
    const frame = buildFrame(
      CMD_BEGIN_EX,
      bytesArg(this.serializeBSON(txOptsDoc), "tx_options"),
    );

    let { conn, reusedIdle } = await this.acquireWithState(opts);

    let res: CommandResponse;
    try {
      res = await conn.sendFrame(frame, {
        timeoutMs: opts?.timeoutMs ?? this.defaultRequestTimeoutMs,
        signal: opts?.signal,
      });
    } catch (err) {
      const failedAt = conn.lastUsedAt;
      this.discardConnection(conn);
      if (
        reusedIdle &&
        err instanceof LunaDBConnectionError &&
        !this.closed &&
        !opts?.signal?.aborted
      ) {
        this.evictIdleUpTo(failedAt);
        ({ conn } = await this.acquireWithState(opts));
        try {
          res = await conn.sendFrame(frame, {
            timeoutMs: opts?.timeoutMs ?? this.defaultRequestTimeoutMs,
            signal: opts?.signal,
          });
        } catch (err2) {
          this.discardConnection(conn);
          throw err2;
        }
      } else {
        throw err;
      }
    }

    if (res.status !== STATUS_OK) {
      if (serverWillCloseConnection(res.status, res.message, res.data)) {
        if (res.status === STATUS_UNAUTHORIZED) {
          this.markUnauthenticated();
        }
        const evictPool = isPoolGenerationEvictionCode(
          extractStructuredErrorCode(res.status, res.data),
        );
        this.discardConnection(conn);
        if (evictPool) {
          this.evictIdleUpTo(Date.now());
        }
      } else {
        this.release(conn);
      }
      throw parseServerError(res.status, res.message, res.data);
    }

    return new Tx(this, conn, res.data.toString("utf8"));
  }

  /**
   * Runs `fn` inside an MVCC Snapshot Isolation transaction with automatic commit, rollback on error,
   * and exponential jittered retry on `ERR_MVCC_CONFLICT`.
   */
  public async runInTx<T>(
    fn: (tx: Tx) => Promise<T>,
    opts?: RunInTxOptions,
  ): Promise<T> {
    const maxRetries = Math.max(0, opts?.maxRetries ?? 5);
    const baseBackoffMs = Math.max(1, opts?.baseBackoffMs ?? 10);

    let lastErr: unknown;
    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      if (opts?.signal?.aborted) {
        throw createAbortError(opts.signal);
      }
      const tx = await this.begin(opts);
      let result: T;
      try {
        result = await fn(tx);
      } catch (err) {
        try {
          await tx.rollback(opts);
        } catch {
          // Best-effort rollback on callback failure.
        }
        if (
          err instanceof LunaDBError &&
          err.code === ERR_MVCC_CONFLICT &&
          attempt < maxRetries
        ) {
          lastErr = err;
          await sleepWithSignal(baseBackoffMs, attempt, opts?.signal);
          continue;
        }
        throw err;
      }

      try {
        await tx.commit(opts);
        return result;
      } catch (commitErr) {
        if (
          commitErr instanceof LunaDBError &&
          commitErr.code === ERR_MVCC_CONFLICT &&
          attempt < maxRetries
        ) {
          lastErr = commitErr;
          await sleepWithSignal(baseBackoffMs, attempt, opts?.signal);
          continue;
        }
        throw commitErr;
      }
    }
    throw lastErr;
  }

  // =========================================================================
  // COLLECTION & INDEX MANAGEMENT
  // =========================================================================

  public async collectionCreate(
    col: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(CMD_COLLECTION_CREATE, strArg(col, "collection")),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  public async collectionDelete(
    col: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(CMD_COLLECTION_DELETE, strArg(col, "collection")),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  public async collectionList(opts?: OperationOptions): Promise<string[]> {
    return this.execute(
      FRAME_COLLECTION_LIST,
      (r) => (this.deserializeBSON<{ list?: string[] }>(r.data).list ?? []),
      opts,
    );
  }

  public async collectionIndexCreate(
    col: string,
    field: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.collectionIndexCreateEx(
      col,
      { name: field, fields: [{ field, direction: "asc" }] },
      opts,
    );
  }

  public async collectionIndexDelete(
    col: string,
    field: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(
        CMD_COLLECTION_INDEX_DELETE,
        strArg(col, "collection"),
        strArg(field, "field"),
      ),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  public async collectionIndexList(
    col: string,
    opts?: OperationOptions,
  ): Promise<string[] & { specs?: IndexSpec[] }> {
    return this.execute(
      buildFrame(CMD_COLLECTION_INDEX_LIST, strArg(col, "collection")),
      (r) => {
        const decoded = this.deserializeBSON<{
          list?: string[];
          specs?: IndexSpec[];
        }>(r.data);
        const list = (decoded.list ?? []) as string[] & { specs?: IndexSpec[] };
        if (Array.isArray(decoded.specs)) {
          Object.defineProperty(list, "specs", {
            value: decoded.specs,
            enumerable: false,
            configurable: true,
          });
        }
        return list;
      },
      opts,
    );
  }

  // =========================================================================
  // COLLECTION ITEM CRUD & QUERYING
  // =========================================================================

  public async collectionItemSet<T = any>(
    col: string,
    value: T,
    key: string = "",
    opts?: OperationOptions,
  ): Promise<T> {
    const frame = buildStr2BytesFrame(
      CMD_COLLECTION_ITEM_SET,
      col,
      "collection",
      key,
      "key",
      this.serializeBSON(value as any),
      "document",
    );
    return this.execute(
      frame,
      (r) => {
        const decoded = this.deserializeBSON<{
          document?: T;
          commit_lsn?: number | bigint | Long;
        }>(r.data);
        if (decoded.document !== undefined) {
          const lsn = parseCommitLsnValue(decoded.commit_lsn);
          if (lsn !== undefined) {
            this.observeLsn(lsn);
          }
          return decoded.document;
        }
        return decoded as unknown as T;
      },
      opts,
    );
  }

  public async collectionItemSetMany<T extends Record<string, any> = any>(
    col: string,
    items: T[],
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_ITEM_SET_MANY,
      col,
      "collection",
      this.serializeBSON({ array: items }),
      "items",
    );
    return this.execute(
      frame,
      (r) => {
        const commitLsn = extractCommitLsnFromResponse(r.data);
        if (commitLsn !== undefined) {
          this.observeLsn(commitLsn);
        }
        return { message: r.message, commitLsn };
      },
      opts,
    );
  }

  public async collectionItemUpdate<T = any>(
    col: string,
    key: string,
    patch: Partial<T> | AtomicUpdateOperators<T> | Record<string, any>,
    opts?: OperationOptions,
  ): Promise<MutationResult<T>> {
    const upd = normalizePatchToMutateUpdate(patch as Record<string, any>);
    const res = await this.collectionItemMutate<T>(col, key, upd, {
      ...opts,
      returnDocument: "after",
    });
    if (!res.matched) {
      throw new LunaDBError(STATUS_NOT_FOUND, "NOT FOUND", { code: ERR_NOT_FOUND });
    }
    return {
      message: res.message,
      data: res.value ?? undefined,
      commitLsn: res.commitLsn,
    };
  }

  public async collectionItemMutate<T = any>(
    col: string,
    key: string,
    update: AtomicUpdateOperators<T> | Partial<T> | Record<string, any>,
    opts?: MutateOptions,
  ): Promise<MutateResult<T>> {
    const reqDoc: Record<string, any> = { update };
    if (opts?.condition) reqDoc.condition = opts.condition;
    if (opts?.upsert) reqDoc.upsert = true;
    if (opts?.returnDocument) reqDoc.return_document = opts.returnDocument;
    const frame = buildStr2BytesFrame(
      CMD_COLLECTION_ITEM_MUTATE,
      col,
      "collection",
      key,
      "key",
      this.serializeBSON(reqDoc),
      "mutate_request",
    );
    return this.execute(
      frame,
      (r) => {
        const decoded =
          r.data.length > 0
            ? this.deserializeBSON<{
                matched?: boolean;
                modified?: boolean;
                upserted?: boolean;
                exists?: boolean;
                key?: string;
                commit_lsn?: number | bigint;
                document?: T;
              }>(r.data)
            : {};
        const lsn = parseCommitLsnValue(decoded.commit_lsn);
        if (lsn !== undefined) {
          this.observeLsn(lsn);
        }
        return {
          matched: Boolean(decoded.matched),
          modified: Boolean(decoded.modified),
          upserted: Boolean(decoded.upserted),
          exists: Boolean(decoded.exists),
          key: typeof decoded.key === "string" ? decoded.key : key,
          commitLsn: lsn,
          value: decoded.document !== undefined ? decoded.document : null,
          message: r.message,
        };
      },
      opts,
    );
  }

  public async collectionItemUpdateMany<T = any>(
    col: string,
    items: Array<{ _id: string; patch: Partial<T> | Record<string, any> }>,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_ITEM_UPDATE_MANY,
      col,
      "collection",
      this.serializeBSON({ array: items }),
      "items",
    );
    return this.execute(
      frame,
      (r) => {
        let failedKeys: string[] | undefined;
        let commitLsn: number | undefined;
        if (r.data.length > 0) {
          const decoded = this.deserializeBSON<{
            failed_keys?: string[];
            commit_lsn?: number | bigint | Long;
          }>(r.data);
          if (Array.isArray(decoded.failed_keys)) {
            failedKeys = decoded.failed_keys;
          }
          commitLsn = parseCommitLsnValue(decoded.commit_lsn);
          if (commitLsn !== undefined) {
            this.observeLsn(commitLsn);
          }
        }
        return { message: r.message, failedKeys, commitLsn };
      },
      opts,
    );
  }

  public async collectionItemGet<T = any>(
    col: string,
    key: string,
    opts?: OperationOptions,
  ): Promise<GetResult<T>> {
    return this.execute(
      buildStr2Frame(CMD_COLLECTION_ITEM_GET, col, "collection", key, "key"),
      (r) => {
        if (r.status === STATUS_NOT_FOUND) {
          return { found: false, message: r.message, value: null };
        }
        return {
          found: true,
          message: r.message,
          value: this.deserializeBSON<T>(r.data),
        };
      },
      opts,
      true,
    );
  }

  /** Batch-fetches up to MAX_MGET_KEYS documents over a single server snapshot. */
  public async collectionItemGetMany<T = any>(
    col: string,
    keys: string[],
    opts?: OperationOptions,
  ): Promise<MGetResult<T>> {
    if (keys.length > MAX_MGET_KEYS) {
      throw new LunaDBProtocolError(
        `mget keys count (${keys.length}) exceeds maximum allowed limit (${MAX_MGET_KEYS})`,
      );
    }
    const frame = buildFrame(
      CMD_COLLECTION_ITEM_GET_MANY,
      strArg(col, "collection"),
      keysArg(keys),
    );
    return this.execute(
      frame,
      (r) => {
        const decoded =
          r.data.length > 0
            ? this.deserializeBSON<{
                results?: Array<MGetItem<T>>;
                missing?: string[];
              }>(r.data)
            : {};
        const results = Array.isArray(decoded.results) ? decoded.results : [];
        const documents: Record<string, T> = {};
        for (const item of results) {
          documents[item._id] = item.doc;
        }
        return {
          results,
          documents,
          missing: Array.isArray(decoded.missing) ? decoded.missing : [],
          message: r.message,
        };
      },
      opts,
    );
  }

  /** Deletes a rollup and any owned MIN/MAX support indexes (CMD_ROLLUP_DELETE = 43). */
  public async rollupDelete(
    col: string,
    rollupName: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildStr2Frame(
        CMD_ROLLUP_DELETE,
        col,
        "collection",
        rollupName,
        "rollup name",
      ),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Creates a synchronous ACID incremental rollup (CMD_ROLLUP_CREATE = 41). */
  public async rollupCreate(
    col: string,
    spec: RollupSpec,
    opts?: OperationOptions,
  ): Promise<RollupSpec> {
    const specBytes = this.serializeBSON(spec as any);
    return this.execute(
      buildFrame(CMD_ROLLUP_CREATE, strArg(col, "collection"), bytesArg(specBytes, "rollup_spec")),
      (r) =>
        r.data.length > 0
          ? this.deserializeBSON<RollupSpec>(r.data)
          : ({ name: spec.name, metrics: spec.metrics } as RollupSpec),
      opts,
    );
  }

  /** Lists all rollups defined on a collection (CMD_ROLLUP_LIST = 42). */
  public async rollupList(
    col: string,
    opts?: OperationOptions,
  ): Promise<RollupSpec[]> {
    return this.execute(
      buildFrame(CMD_ROLLUP_LIST, strArg(col, "collection")),
      (r) => {
        if (r.data.length === 0) return [];
        const env = this.deserializeBSON<{ rollups?: RollupSpec[] }>(r.data);
        return Array.isArray(env.rollups) ? env.rollups : [];
      },
      opts,
    );
  }

  /** Queries a materialized rollup (CMD_ROLLUP_QUERY = 44). */
  public async rollupQuery<T = Record<string, any>>(
    col: string,
    rollupName: string,
    req: RollupQueryRequest = {},
    opts?: OperationOptions,
  ): Promise<T[]> {
    const effPref = opts?.readPreference ?? req.read_preference ?? this.defaultReadPreference;
    const wireReq: RollupQueryRequest = { ...req };
    if (effPref === "secondaryPreferred") {
      wireReq.read_preference = "secondaryPreferred";
      const effMin = opts?.minLsn ?? wireReq.min_lsn ?? this.lastSeenWriteLsn;
      if (effMin > 0) {
        wireReq.min_lsn = effMin;
      }
    } else {
      if (opts?.readPreference === "primary") {
        wireReq.read_preference = "primary";
      }
      if (opts?.minLsn && opts.minLsn > 0 && !wireReq.min_lsn) {
        wireReq.min_lsn = opts.minLsn;
      }
    }
    const qBytes = this.serializeBSON(wireReq as any);
    return this.execute(
      buildFrame(
        CMD_ROLLUP_QUERY,
        strArg(col, "collection"),
        strArg(rollupName, "rollup name"),
        bytesArg(qBytes, "rollup_query"),
      ),
      (r) => {
        if (r.data.length === 0) return [];
        const env = this.deserializeBSON<{ results?: T[] }>(r.data);
        return Array.isArray(env.results) ? env.results : [];
      },
      opts,
    );
  }

  public async collectionItemDelete(
    col: string,
    key: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildStr2Frame(CMD_COLLECTION_ITEM_DELETE, col, "collection", key, "key"),
      (r) => {
        const commitLsn = extractCommitLsnFromResponse(r.data);
        if (commitLsn !== undefined) {
          this.observeLsn(commitLsn);
        }
        return { message: r.message, commitLsn };
      },
      opts,
    );
  }

  public async collectionItemDeleteMany(
    col: string,
    keys: string[],
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(
        CMD_COLLECTION_ITEM_DELETE_MANY,
        strArg(col, "collection"),
        keysArg(keys),
      ),
      (r) => {
        const commitLsn = extractCommitLsnFromResponse(r.data);
        if (commitLsn !== undefined) {
          this.observeLsn(commitLsn);
        }
        return { message: r.message, commitLsn };
      },
      opts,
    );
  }

  /** Streams all documents in a collection (root only). */
  public async collectionItemList<T = any>(
    col: string,
    opts?: OperationOptions,
  ): Promise<T[]> {
    return this.execute(
      buildFrame(CMD_COLLECTION_ITEM_LIST, strArg(col, "collection")),
      (r) =>
        (this.deserializeBSON<{ results?: T[] | null }>(r.data).results ?? []),
      opts,
    );
  }

  public async collectionQuery<T = any>(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<T> {
    const page = await this.collectionQueryPage<T>(col, query, opts);
    return page.results;
  }

  /** Executes a query and returns both decoded results and optional keyset pagination nextCursor. */
  public async collectionQueryPage<T = any>(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<QueryPageResult<T>> {
    const effPref = opts?.readPreference ?? query.read_preference ?? this.defaultReadPreference;
    const wireQuery: Query = { ...query };
    if (effPref === "secondaryPreferred") {
      wireQuery.read_preference = "secondaryPreferred";
      const effMin = opts?.minLsn ?? wireQuery.min_lsn ?? this.lastSeenWriteLsn;
      if (effMin > 0) {
        wireQuery.min_lsn = effMin;
      }
    } else {
      if (opts?.readPreference === "primary") {
        wireQuery.read_preference = "primary";
      }
      if (opts?.minLsn && opts.minLsn > 0 && !wireQuery.min_lsn) {
        wireQuery.min_lsn = opts.minLsn;
      }
    }
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_QUERY,
      col,
      "collection",
      this.serializeBSON(wireQuery),
      "query",
    );
    return this.execute(
      frame,
      (r) => {
        const decoded = this.deserializeBSON<{
          results?: any;
          next_cursor?: string;
        }>(r.data);
        const results =
          decoded.results === null || decoded.results === undefined
            ? ([] as unknown as T)
            : (decoded.results as T);
        const nextCursor =
          typeof decoded.next_cursor === "string" &&
          decoded.next_cursor.length > 0
            ? decoded.next_cursor
            : null;
        return { results, nextCursor };
      },
      opts,
    );
  }

  public async collectionUpdateWhere<T = any>(
    col: string,
    query: Query,
    patch: Partial<T> | Record<string, any>,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildFrame(
      CMD_COLLECTION_UPDATE_WHERE,
      strArg(col, "collection"),
      bytesArg(this.serializeBSON(query), "query"),
      bytesArg(this.serializeBSON(patch as any), "patch"),
    );
    return this.execute(
      frame,
      (r) => {
        const commitLsn = extractCommitLsnFromResponse(r.data);
        if (commitLsn !== undefined) {
          this.observeLsn(commitLsn);
        }
        return { message: r.message, commitLsn };
      },
      opts,
    );
  }

  public async collectionDeleteWhere(
    col: string,
    query: Query,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const frame = buildFrame(
      CMD_COLLECTION_DELETE_WHERE,
      strArg(col, "collection"),
      bytesArg(this.serializeBSON(query), "query"),
    );
    return this.execute(
      frame,
      (r) => {
        const commitLsn = extractCommitLsnFromResponse(r.data);
        if (commitLsn !== undefined) {
          this.observeLsn(commitLsn);
        }
        return { message: r.message, commitLsn };
      },
      opts,
    );
  }

  // =========================================================================
  // USER MANAGEMENT & ADMIN COMMANDS
  // =========================================================================

  /** Rotates targetUsername's password (root only). */
  public async changeUserPassword(
    targetUsername: string,
    newPassword: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    if (Buffer.byteLength(newPassword, "utf8") > MAX_BCRYPT_PASSWORD_BYTES) {
      throw new LunaDBProtocolError(
        `Password exceeds maximum bcrypt length (${MAX_BCRYPT_PASSWORD_BYTES} bytes)`,
      );
    }
    return this.execute(
      buildFrame(
        CMD_CHANGE_USER_PASSWORD,
        authArg(targetUsername, "target username"),
        authArg(newPassword, "new password"),
      ),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Creates a new RBAC user (requires root or explicit "_system": "write"). */
  public async userCreate(
    username: string,
    password: string,
    permissions: PermissionsMap,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    if (Buffer.byteLength(password, "utf8") > MAX_BCRYPT_PASSWORD_BYTES) {
      throw new LunaDBProtocolError(
        `Password exceeds maximum bcrypt length (${MAX_BCRYPT_PASSWORD_BYTES} bytes)`,
      );
    }
    return this.execute(
      buildFrame(
        CMD_USER_CREATE,
        authArg(username, "username"),
        authArg(password, "password"),
        bytesArg(this.serializeBSON(permissions ?? {}), "permissions"),
      ),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Replaces a non-root user's RBAC permissions map. */
  public async userUpdate(
    username: string,
    permissions: PermissionsMap,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(
        CMD_USER_UPDATE,
        authArg(username, "username"),
        bytesArg(this.serializeBSON(permissions ?? {}), "permissions"),
      ),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Deletes a non-root user and immediately invalidates their active sessions. */
  public async userDelete(
    username: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(CMD_USER_DELETE, authArg(username, "username")),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Triggers an online non-blocking .tar.zst hot backup on the server (root only). */
  public async backup(opts?: OperationOptions): Promise<MutationResult> {
    return this.execute(
      FRAME_BACKUP,
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Restores the server from a backup filename inside backups/ (root only). */
  public async restore(
    backupName: string,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(CMD_RESTORE, strArg(backupName, "backup name")),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  // =========================================================================
  // PROTOCOL V3 COMMANDS (INDEX EX, SCHEMA, ANALYZE, COMPACT, FAST-AUTH TOKEN)
  // =========================================================================

  /** Creates an advanced index (UNIQUE, composite ASC/DESC, covering, multikey, partial, TTL). */
  public async collectionIndexCreateEx(
    col: string,
    spec: IndexSpec,
    opts?: OperationOptions,
  ): Promise<MutationResult<IndexSpec>> {
    const frame = buildStrBytesFrame(
      CMD_INDEX_CREATE_EX,
      col,
      "collection",
      this.serializeBSON(spec as any),
      "index_spec",
    );
    return this.execute(
      frame,
      (r) => ({
        message: r.message,
        data: r.data.length > 0 ? this.deserializeBSON<IndexSpec>(r.data) : undefined,
      }),
      opts,
    );
  }

  /** Sets or clears (pass null) optional BSON schema validation on a collection. */
  public async collectionSchemaSet(
    col: string,
    schema: CollectionSchema | null,
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    const payload = schema ? this.serializeBSON(schema as any) : EMPTY_BUFFER;
    const frame = buildStrBytesFrame(
      CMD_COLLECTION_SCHEMA_SET,
      col,
      "collection",
      payload,
      "schema",
    );
    return this.execute(
      frame,
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Retrieves the configured BSON schema for a collection, or null if none is set. */
  public async collectionSchemaGet(
    col: string,
    opts?: OperationOptions,
  ): Promise<CollectionSchema | null> {
    return this.execute(
      buildFrame(CMD_COLLECTION_SCHEMA_GET, strArg(col, "collection")),
      (r) => {
        if (r.status === STATUS_NOT_FOUND || r.data.length === 0) {
          return null;
        }
        return this.deserializeBSON<CollectionSchema>(r.data);
      },
      opts,
      true,
    );
  }

  /** Computes and persists optimizer statistics (_stats) for a collection. */
  public async collectionAnalyze(
    col: string,
    opts?: OperationOptions,
  ): Promise<AnalyzeResult> {
    return this.execute(
      buildFrame(CMD_ANALYZE, strArg(col, "collection")),
      (r) => {
        const d = this.deserializeBSON<{
          collection?: string;
          analyzed_indexes?: number;
          estimated_doc_count?: number | bigint | Long;
        }>(r.data);
        return {
          collection: d.collection ?? col,
          analyzedIndexes: Number(d.analyzed_indexes ?? 0),
          estimatedDocCount: Number(d.estimated_doc_count ?? 0),
        };
      },
      opts,
    );
  }

  /** Triggers Pebble LSM compaction on a collection or the full DB when omitted (root only). */
  public async compact(
    col: string = "",
    opts?: OperationOptions,
  ): Promise<MutationResult> {
    return this.execute(
      buildFrame(CMD_COMPACT, strArg(col, "collection")),
      (r) => ({ message: r.message }),
      opts,
    );
  }

  /** Issues a signed HMAC-SHA256 session token bound to the current user and auth generation. */
  public async issueAuthToken(
    ttlSeconds: number = 300,
    opts?: OperationOptions,
  ): Promise<TokenResult> {
    const ttl = Math.max(0, Math.floor(ttlSeconds)) >>> 0;
    const frame = Buffer.allocUnsafe(5);
    frame.writeUInt8(CMD_TOKEN_ISSUE, 0);
    frame.writeUInt32LE(ttl, 1);
    return this.execute(
      frame,
      (r) => {
        const d = this.deserializeBSON<{
          token: string;
          username: string;
          expires_at: Date;
        }>(r.data);
        return {
          token: d.token,
          username: d.username,
          expiresAt: d.expires_at instanceof Date ? d.expires_at : new Date(d.expires_at),
        };
      },
      opts,
    );
  }

  /**
   * Opens a dedicated, non-pooled L4 TLS Change Stream (CmdWatch = 39) exposing both a standard
   * WHATWG ReadableStream<ChangeEvent<T>> and AsyncIterable (`for await (const ev of client.watch())`).
   */
  public watch<T = any>(opts?: WatchOptions): LunaDBChangeStream<T> {
    let resumeToken: string | null = opts?.resumeAfter ?? null;
    let closedByCaller = false;
    let abortedBySignal = false;
    let activeConn: LunaDBConnection | null = null;
    let inFlightConn: LunaDBConnection | null = null;
    const watchAbort = new AbortController();
    let readySettled = false;
    let resolveReady!: () => void;
    let rejectReady!: (err: unknown) => void;
    const readyPromise = new Promise<void>((res, rej) => {
      resolveReady = () => {
        if (!readySettled) {
          readySettled = true;
          res();
        }
      };
      rejectReady = (err: unknown) => {
        if (!readySettled) {
          readySettled = true;
          rej(err);
        }
      };
    });
    // Prevent unhandled rejection when callers only consume `stream` / `for await` without awaiting `ready`.
    readyPromise.catch(() => {});
    const autoReconnect = Boolean(opts?.autoReconnect);
    const maxReconnects =
      opts?.maxReconnectAttempts ?? (autoReconnect ? 5 : 0);

    const stopConns = () => {
      const reason =
        watchAbort.signal.reason instanceof Error
          ? watchAbort.signal.reason
          : new LunaDBConnectionError(
              this.closed ? "Client closed" : "Change stream closed",
            );
      if (inFlightConn) {
        const c = inFlightConn;
        inFlightConn = null;
        c.close(reason);
      }
      if (activeConn) {
        const c = activeConn;
        activeConn = null;
        c.close(reason);
      }
    };

    const onClientClose = () => {
      const closeErr = new LunaDBConnectionError("Client closed");
      watchAbort.abort(closeErr);
      stopConns();
    };
    if (!this.closed) {
      this.activeWatchers.add(onClientClose);
    } else {
      watchAbort.abort(new LunaDBConnectionError("Client closed"));
    }

    const abortHandler = () => {
      if (closedByCaller) return;
      closedByCaller = true;
      abortedBySignal = true;
      watchAbort.abort(
        opts?.signal ? createAbortError(opts.signal) : new Error("Watch aborted"),
      );
      stopConns();
    };
    if (opts?.signal) {
      if (opts.signal.aborted) {
        closedByCaller = true;
        abortedBySignal = true;
        watchAbort.abort(createAbortError(opts.signal));
      } else {
        opts.signal.addEventListener("abort", abortHandler, { once: true });
      }
    }

    const cleanupSignal = () => {
      this.activeWatchers.delete(onClientClose);
      if (opts?.signal) {
        opts.signal.removeEventListener("abort", abortHandler);
      }
    };

    const dialDedicatedWatch = async (
      currentResume: string | null,
      onSubFrame: (kind: number, payload: Buffer) => void,
      onClosed: (err?: Error) => void,
    ): Promise<void> => {
      this.validateCredentials();
      const tlsOptions = this.buildTLSOptions();
      let lastErr: unknown;

      for (let attempt = 0; attempt <= this.wakeRetryAttempts; attempt++) {
        if (this.closed || closedByCaller || watchAbort.signal.aborted) {
          throw opts?.signal?.aborted
            ? createAbortError(opts.signal)
            : new LunaDBConnectionError(
                this.closed ? "Client closed" : "Change stream closed",
              );
        }
        const conn = new LunaDBConnection();
        inFlightConn = conn;
        let streamStarted = false;
        try {
          await conn.connect(
            tlsOptions,
            this.username,
            this.password,
            this.connectTimeoutMs,
            () => {
              if (inFlightConn === conn) inFlightConn = null;
              if (activeConn === conn) activeConn = null;
              if (streamStarted) {
                onClosed();
              }
            },
            { ...opts, signal: watchAbort.signal },
            {
              token: this.token || undefined,
              database: this.targetDatabase || undefined,
            },
          );
        } catch (err: unknown) {
          if (inFlightConn === conn) inFlightConn = null;
          lastErr = err;
          if (
            err instanceof LunaDBError &&
            err.code === ERR_ENDPOINT_WAKING &&
            attempt < this.wakeRetryAttempts &&
            !this.closed &&
            !closedByCaller &&
            !watchAbort.signal.aborted
          ) {
            await sleepWithSignal(100, attempt, watchAbort.signal);
            continue;
          }
          throw err instanceof Error
            ? err
            : new LunaDBConnectionError(String(err));
        }

        const wireOpts: Record<string, any> = {};
        if (opts?.collections?.length) wireOpts.collections = opts.collections;
        if (opts?.operations?.length) wireOpts.operations = opts.operations;
        if (currentResume) {
          wireOpts.resume_after = currentResume;
        } else if (opts?.startAtLsn && opts.startAtLsn > 0) {
          wireOpts.start_at_lsn = Long.fromNumber(opts.startAtLsn);
        }
        if (opts?.fullDocument) wireOpts.full_document = opts.fullDocument;
        if (opts?.heartbeatMs && opts.heartbeatMs > 0) {
          wireOpts.heartbeat_ms = opts.heartbeatMs;
        }
        if (opts?.maxAwaitMs && opts.maxAwaitMs > 0) {
          wireOpts.max_await_ms = opts.maxAwaitMs;
        }

        const watchPayload = this.serializeBSON(wireOpts);
        const watchFrame = buildFrame(
          CMD_WATCH,
          bytesArg(watchPayload, "watch_options"),
        );

        conn.armWatchUpgrade(
          (ackData) => {
            if (closedByCaller || this.closed || watchAbort.signal.aborted) {
              if (inFlightConn === conn) inFlightConn = null;
              conn.close(
                new LunaDBConnectionError(
                  this.closed ? "Client closed" : "Change stream closed",
                ),
              );
              return;
            }
            if (inFlightConn === conn) inFlightConn = null;
            activeConn = conn;
            streamStarted = true;
            if (ackData.length > 0) {
              const ack = this.deserializeBSON<{ resume_token?: string }>(
                ackData,
              );
              if (
                typeof ack.resume_token === "string" &&
                ack.resume_token.length > 0
              ) {
                resumeToken = ack.resume_token;
              }
            }
            resolveReady();
          },
          onSubFrame,
        );
        let res: CommandResponse;
        try {
          res = await conn.sendFrame(watchFrame, {
            timeoutMs: opts?.timeoutMs ?? this.defaultRequestTimeoutMs,
            signal: watchAbort.signal,
          });
        } catch (err) {
          streamStarted = false;
          if (inFlightConn === conn) inFlightConn = null;
          if (activeConn === conn) activeConn = null;
          conn.close();
          throw err;
        }

        if (res.status !== STATUS_OK) {
          streamStarted = false;
          if (inFlightConn === conn) inFlightConn = null;
          if (activeConn === conn) activeConn = null;
          const srvErr = parseServerError(res.status, res.message, res.data);
          conn.close(srvErr);
          throw srvErr;
        }
        if (closedByCaller || this.closed || watchAbort.signal.aborted) {
          streamStarted = false;
          if (inFlightConn === conn) inFlightConn = null;
          if (activeConn === conn) activeConn = null;
          const closeErr = opts?.signal?.aborted
            ? createAbortError(opts.signal)
            : new LunaDBConnectionError(
                this.closed ? "Client closed" : "Change stream closed",
              );
          conn.close(closeErr);
          throw closeErr;
        }
        return;
      }
      throw lastErr instanceof Error
        ? lastErr
        : new LunaDBConnectionError(String(lastErr));
    };

    const stream = new ReadableStream<ChangeEvent<T>>({
      start: (controller) => {
        let reconnectAttempt = 0;
        let settled = false;

        const finishClose = () => {
          if (settled) return;
          settled = true;
          resolveReady();
          cleanupSignal();
          stopConns();
          try {
            controller.close();
          } catch {
            // already closed
          }
        };

        const finishError = (err: unknown) => {
          if (settled) return;
          settled = true;
          rejectReady(err);
          cleanupSignal();
          stopConns();
          try {
            controller.error(err);
          } catch {
            // already errored
          }
        };

        const connectLoop = async (): Promise<void> => {
          if (closedByCaller || this.closed) {
            if (abortedBySignal) {
              finishError(
                opts?.signal
                  ? createAbortError(opts.signal)
                  : watchAbort.signal.reason,
              );
            } else if (closedByCaller) {
              finishClose();
            } else {
              finishError(new LunaDBConnectionError("Client closed"));
            }
            return;
          }

          let terminalError: LunaDBError | null = null;
          let awaitCompleted = false;

          try {
            await dialDedicatedWatch(
              resumeToken,
              (kind, payload) => {
                if (settled || closedByCaller) return;
                if (kind === WATCH_FRAME_EVENT) {
                  reconnectAttempt = 0;
                  const ev = this.deserializeBSON<ChangeEvent<T>>(payload);
                  ev.term = Number(ev.term ?? 1);
                  ev.lsn = Number(ev.lsn ?? 0);
                  if (typeof ev.id === "string" && ev.id.length > 0) {
                    resumeToken = ev.id;
                  }
                  controller.enqueue(ev);
                } else if (kind === WATCH_FRAME_HEARTBEAT) {
                  reconnectAttempt = 0;
                  if (payload.length > 0) {
                    const hb = this.deserializeBSON<{ resume_token?: string }>(
                      payload,
                    );
                    if (
                      typeof hb.resume_token === "string" &&
                      hb.resume_token.length > 0
                    ) {
                      resumeToken = hb.resume_token;
                    }
                  }
                } else if (kind === WATCH_FRAME_END) {
                  const endDoc =
                    payload.length > 0
                      ? this.deserializeBSON<{
                          code?: string;
                          message?: string;
                          retryable?: boolean;
                          details?: Record<string, any>;
                        }>(payload)
                      : {};
                  if (
                    typeof endDoc.details?.resume_token === "string" &&
                    endDoc.details.resume_token.length > 0
                  ) {
                    resumeToken = endDoc.details.resume_token;
                  }
                  if (endDoc.code === "WATCH_AWAIT_COMPLETED") {
                    awaitCompleted = true;
                    finishClose();
                    return;
                  }
                  terminalError = new LunaDBError(
                    STATUS_ERROR,
                    endDoc.message ?? endDoc.code ?? "Watch stream ended",
                    {
                      code: endDoc.code,
                      retryable: Boolean(endDoc.retryable),
                      details: endDoc.details,
                    },
                  );
                  stopConns();
                }
              },
              () => {
                if (settled || awaitCompleted) {
                  if (!settled) finishClose();
                  return;
                }
                if (abortedBySignal) {
                  finishError(
                    opts?.signal
                      ? createAbortError(opts.signal)
                      : watchAbort.signal.reason,
                  );
                  return;
                }
                if (closedByCaller) {
                  finishClose();
                  return;
                }
                const canRetry =
                  autoReconnect &&
                  reconnectAttempt < maxReconnects &&
                  (!terminalError || terminalError.retryable) &&
                  !this.closed;
                if (canRetry) {
                  const attemptNum = reconnectAttempt++;
                  sleepWithSignal(120, attemptNum, watchAbort.signal)
                    .then(() => connectLoop())
                    .catch((e) => {
                      if (closedByCaller && !abortedBySignal) {
                        finishClose();
                      } else {
                        finishError(e);
                      }
                    });
                  return;
                }
                if (terminalError) {
                  finishError(terminalError);
                } else {
                  finishError(
                    new LunaDBConnectionError(
                      this.closed
                        ? "Client closed"
                        : "Change stream disconnected unexpectedly",
                    ),
                  );
                }
              },
            );
          } catch (err: any) {
            if (abortedBySignal) {
              finishError(
                opts?.signal
                  ? createAbortError(opts.signal)
                  : watchAbort.signal.reason,
              );
              return;
            }
            if (closedByCaller) {
              finishClose();
              return;
            }
            const isRetryable =
              autoReconnect &&
              reconnectAttempt < maxReconnects &&
              !(
                err instanceof LunaDBError &&
                err.code &&
                !err.retryable
              ) &&
              !abortedBySignal &&
              !this.closed;
            if (isRetryable) {
              const attemptNum = reconnectAttempt++;
              try {
                await sleepWithSignal(120, attemptNum, watchAbort.signal);
                await connectLoop();
                return;
              } catch (abErr) {
                if (closedByCaller && !abortedBySignal) {
                  finishClose();
                } else {
                  finishError(abErr);
                }
                return;
              }
            }
            finishError(err);
          }
        };

        void connectLoop();
      },
      cancel: () => {
        closedByCaller = true;
        cleanupSignal();
        watchAbort.abort(new LunaDBConnectionError("Change stream closed"));
        stopConns();
      },
    });

    return {
      stream,
      ready: readyPromise,
      get lastResumeToken() {
        return resumeToken;
      },
      async close(): Promise<void> {
        closedByCaller = true;
        cleanupSignal();
        watchAbort.abort(new LunaDBConnectionError("Change stream closed"));
        stopConns();
        try {
          await stream.cancel();
        } catch {
          // ignore if locked by active reader; underlying socket close finishes reader cleanly
        }
      },
      async *[Symbol.asyncIterator](): AsyncGenerator<
        ChangeEvent<T>,
        void,
        undefined
      > {
        const reader = stream.getReader();
        try {
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            yield value;
          }
        } finally {
          try {
            await reader.cancel();
          } catch {
            // ignore
          }
          reader.releaseLock();
        }
      },
    };
  }
}

async function sleepWithSignal(
  baseMs: number,
  attempt: number,
  signal?: AbortSignal,
): Promise<void> {
  const delay = baseMs * (1 << Math.min(attempt, 6));
  const jitter = Math.floor(Math.random() * Math.max(1, delay / 2));
  const ms = delay + jitter;
  if (signal?.aborted) {
    throw createAbortError(signal);
  }
  await new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(createAbortError(signal!));
    };
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}

export default LunaDBClient;
