/**
 * Lightweight pure-ESM HTTP/2 Edge client for LunaDB v3.3.0.
 * Zero Node.js built-in imports (no node:tls, node:net, node:fs, node:buffer):
 * 100% compatible with Cloudflare Workers, Vercel Edge, Deno Deploy, Bun, browsers, and Node 20+.
 */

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

export type HttpReadPreference = "primary" | "secondaryPreferred";

export type HttpChangeOperationType =
  | "insert"
  | "update"
  | "delete"
  | "collection_drop";

export interface HttpUpdateDescription {
  updated_fields?: Record<string, any>;
  removed_fields?: string[];
}

export interface HttpChangeEvent<T = any> {
  id: string;
  operation_type: HttpChangeOperationType;
  cluster_id: string;
  term: number;
  lsn: number;
  timestamp: string;
  collection: string;
  document_key?: string;
  full_document?: T;
  update_description?: HttpUpdateDescription;
}

export interface HttpWatchOptions extends HttpOperationOptions {
  collections?: string[];
  operations?: HttpChangeOperationType[];
  resumeAfter?: string;
  startAtLsn?: number;
  fullDocument?: "default" | "always" | "omit";
  heartbeatMs?: number;
  maxAwaitMs?: number;
  format?: "ndjson" | "sse";
  autoReconnect?: boolean;
  maxReconnectAttempts?: number;
}

export const MAX_DELETE_KEYS_COUNT = 65_000;

export interface LunaDBEdgeChangeStream<T = any>
  extends AsyncIterable<HttpChangeEvent<T>> {
  readonly stream: ReadableStream<HttpChangeEvent<T>>;
  readonly ready: Promise<void>;
  readonly lastResumeToken: string | null;
  close(): Promise<void>;
}

export interface LunaDBHttpClientOptions {
  /** Base URL of the LunaDB HTTP/2 Edge gateway (e.g. "https://ep-abc123.us-east-1.lunadb.cloud"). */
  baseUrl: string;
  /** Optional username for Fast-Auth token exchange (/v1/auth/token) or Basic Auth. */
  username?: string;
  /** Optional password for Fast-Auth token exchange (/v1/auth/token) or Basic Auth. */
  password?: string;
  /** Optional pre-issued HMAC-SHA256 Bearer session token. */
  token?: string;
  /** Default token TTL requested when calling authenticate() (seconds, default 300). */
  tokenTtlSeconds?: number;
  /** Default per-request timeout in milliseconds (default 15000). */
  defaultTimeoutMs?: number;
  /** Bounded retries when a Scale-to-Zero endpoint returns 503 ERR_ENDPOINT_WAKING (default 2; 0 disables). */
  maxWakeRetries?: number;
  /** Custom fetch implementation (defaults to globalThis.fetch). */
  fetch?: typeof globalThis.fetch;
  /** Default causal read routing preference ("primary" default; "secondaryPreferred" enables causal replica reads). */
  readPreference?: HttpReadPreference;
  /** Optional target endpoint ID sent via X-LunaDB-Endpoint header on all requests. */
  endpoint?: string;
  /** When true, preserves JSON integers outside Number.MAX_SAFE_INTEGER as native bigint (requires runtime JSON.parse source context or fallback). */
  useBigInt64?: boolean;
}

export interface HttpOperationOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
  maxWakeRetries?: number;
  readPreference?: HttpReadPreference;
  minLsn?: number;
}

export interface HttpTextSearchClause {
  query: string;
  index?: string;
  operator?: "or" | "and";
  phrases?: string[];
  min_score?: number;
}

export interface HttpVectorSearchClause {
  field?: string;
  index?: string;
  vector: number[];
  k: number;
  ef_search?: number;
  max_distance?: number;
}

export interface HttpFullTextIndexOptions {
  language?: "none" | "en" | "es";
  weights?: Record<string, number>;
  preserve_enie?: boolean;
  k1?: number;
  b?: number;
}

export interface HttpVectorIndexOptions {
  dimensions: number;
  metric: "cosine" | "dot" | "l2";
  quantization?: "int8" | "float16" | "float32";
  m?: number;
  ef_construction?: number;
}

export interface HttpIndexSpec {
  id?: number;
  name?: string;
  type?: "btree" | "fulltext" | "vector";
  fields: Array<{ field: string; direction?: "asc" | "desc" }>;
  unique?: boolean;
  unique_nulls_distinct?: boolean;
  partial_filter?: Record<string, any>;
  ttl_seconds?: number;
  include?: string[];
  multikey?: boolean;
  has_ci?: boolean;
  fulltext?: HttpFullTextIndexOptions;
  vector?: HttpVectorIndexOptions;
  state?: string;
}

export interface HttpLookupClause {
  from: string;
  localField: string;
  foreignField: string;
  as: string;
  filter?: Record<string, any>;
  projection?: string[];
  order_by?: Array<{ field: string; direction: "asc" | "desc" }>;
  limit?: number;
  lookups?: HttpLookupClause[];
}

export interface HttpPropertySchema {
  type?: string;
  min?: number;
  max?: number;
  enum?: any[];
  dimensions?: number;
}

export interface HttpCollectionSchema {
  mode?: "strict" | "warn";
  required?: string[];
  properties?: Record<string, HttpPropertySchema>;
  additional_properties?: boolean;
}

export interface HttpRollupMetricSpec {
  alias: string;
  func: "count" | "sum" | "avg" | "min" | "max";
  field: string;
}

export interface HttpRollupSpec {
  id?: number;
  name: string;
  group_by?: string[];
  metrics: HttpRollupMetricSpec[];
  partial_filter?: Record<string, any>;
  support_index_ids?: Record<string, number>;
  owned_support_indexes?: string[];
  state?: "building" | "ready";
  created_at?: string;
}

export interface HttpRollupQueryRequest {
  filter?: Record<string, any>;
  having?: Record<string, any>;
  order_by?: Array<{ field: string; direction: "asc" | "desc" }>;
  limit?: number;
  offset?: number;
  min_lsn?: number;
  read_preference?: HttpReadPreference;
}

export interface HttpQuery {
  filter?: Record<string, any>;
  search?: HttpTextSearchClause;
  vector_search?: HttpVectorSearchClause;
  order_by?: Array<{ field: string; direction: "asc" | "desc" }>;
  limit?: number;
  offset?: number;
  count?: boolean;
  aggregations?: Record<string, any>;
  group_by?: string[];
  having?: Record<string, any>;
  distinct?: string;
  projection?: string[];
  lookups?: HttpLookupClause[];
  explain?: boolean;
  after_cursor?: string;
  max_time_ms?: number;
  allow_disk_use?: boolean;
  min_lsn?: number;
  read_preference?: HttpReadPreference;
}

export interface HttpQueryPageResult<T = any> {
  results: T;
  nextCursor: string | null;
}

export interface HttpGetResult<T = any> {
  found: boolean;
  value: T | null;
}

export interface HttpMGetResult<T = any> {
  documents: Record<string, T>;
  results: Array<{ _id: string; doc: T }>;
  missing: string[];
}

export interface HttpTokenResult {
  token: string;
  username: string;
  expiresAt: string;
}

export interface HttpAnalyzeResult {
  collection: string;
  analyzedIndexes: number;
  estimatedDocCount: number;
}

export interface HttpMutationResult {
  message: string;
  failedKeys?: string[];
  commitLsn?: number;
}

export interface HttpIndexListResult {
  indexes: string[];
  indexSpecs: Array<HttpIndexSpec & Record<string, any>>;
}

export interface HttpAtomicUpdateOperators<T = Record<string, any>> {
  $set?: Partial<T> & Record<string, any>;
  $unset?: Record<string, 1 | true | "">;
  $inc?: Record<string, number>;
  $min?: Record<string, any>;
  $max?: Record<string, any>;
  $push?: Record<string, any | { $each: any[]; $slice?: number }>;
  $addToSet?: Record<string, any | { $each: any[] }>;
  $pull?: Record<string, any>;
}

export interface HttpMutateOptions extends HttpOperationOptions {
  condition?: Record<string, any>;
  upsert?: boolean;
  returnDocument?: "after" | "before" | "none";
}

export interface HttpMutateResult<T = any> {
  matched: boolean;
  modified: boolean;
  upserted: boolean;
  exists: boolean;
  key: string;
  commitLsn?: number;
  value: T | null;
}

function normalizeHttpPatchToMutateUpdate(patch: Record<string, any>): Record<string, any> {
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

export class LunaDBHttpError extends Error {
  public readonly httpStatus: number;
  public readonly code: string;
  public readonly retryable: boolean;
  public readonly details?: Record<string, any>;

  constructor(
    httpStatus: number,
    code: string,
    message: string,
    retryable = false,
    details?: Record<string, any>,
  ) {
    super(`${code} (HTTP ${httpStatus}): ${message}`);
    this.name = "LunaDBHttpError";
    this.httpStatus = httpStatus;
    this.code = code;
    this.retryable = retryable;
    this.details = details;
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

function encodeBase64Utf8(str: string): string {
  const bytes = new TextEncoder().encode(str);
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]);
  }
  return btoa(bin);
}

function createHttpAbortError(signal: AbortSignal): Error {
  if (signal.reason instanceof Error) {
    return signal.reason;
  }
  const err = new Error(
    typeof signal.reason === "string" ? signal.reason : "Operation was aborted",
  );
  err.name = "AbortError";
  return err;
}

async function sleepWakeBackoff(
  attempt: number,
  maxDelayMs: number,
  signal?: AbortSignal,
): Promise<void> {
  if (signal?.aborted) {
    throw createHttpAbortError(signal);
  }
  const base = 150 * (1 << Math.min(attempt, 4));
  const jitter = Math.floor(Math.random() * 50);
  const waitMs = Math.max(10, Math.min(base + jitter, maxDelayMs));
  await new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(createHttpAbortError(signal!));
    };
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, waitMs);
    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}

function stringifyJsonWithBigInt(value: any): string {
  const rawJsonFn = (JSON as any).rawJSON;
  if (typeof rawJsonFn === "function") {
    return JSON.stringify(value, (_k, v) => (typeof v === "bigint" ? rawJsonFn(v.toString()) : v));
  }
  const tokens: Array<{ marker: string; raw: string }> = [];
  let seq = 0;
  const serialized = JSON.stringify(value, (_k, v) => {
    if (typeof v === "bigint") {
      const marker = `__LUNADB_BIGINT_${seq++}_${Math.random().toString(36).slice(2)}__`;
      tokens.push({ marker, raw: v.toString() });
      return marker;
    }
    return v;
  });
  let out = serialized;
  for (const t of tokens) {
    out = out.replace(`"${t.marker}"`, t.raw);
  }
  return out;
}

function parseJsonWithOptionalBigInt(text: string, useBigInt64: boolean): any {
  if (!useBigInt64) {
    return JSON.parse(text);
  }
  // Prefer ES2024 JSON.parse reviver source context (Node 21+, Deno, Bun, CF Workers).
  let hasSourceCtx = false;
  try {
    JSON.parse("1", (_k, _v, ctx?: { source?: string }) => {
      if (ctx && typeof ctx.source === "string") {
        hasSourceCtx = true;
      }
      return _v;
    });
  } catch {
    hasSourceCtx = false;
  }
  if (hasSourceCtx) {
    return JSON.parse(text, (_k, v, ctx?: { source?: string }) => {
      if (
        typeof v === "number" &&
        ctx &&
        typeof ctx.source === "string" &&
        /^-?\d+$/.test(ctx.source) &&
        !Number.isSafeInteger(v)
      ) {
        return BigInt(ctx.source);
      }
      return v;
    });
  }
  // Pure-JS fallback for Node 20.x: quote unsafe bare integer tokens outside JSON strings before JSON.parse,
  // tracking their marker so exact BigInt values survive without float64 truncation.
  const quoted = text.replace(
    /"(?:\\.|[^"\\])*"|(-?\d+)(?![.eE\d])/g,
    (match, intTok?: string) => {
      if (!intTok) return match;
      const n = Number(intTok);
      if (Number.isSafeInteger(n)) return match;
      return `"__LUNADB_BI__:${intTok}"`;
    },
  );
  return JSON.parse(quoted, (_k, v) => {
    if (typeof v === "string" && v.startsWith("__LUNADB_BI__:")) {
      const numStr = v.slice("__LUNADB_BI__:".length);
      if (/^-?\d+$/.test(numStr)) {
        return BigInt(numStr);
      }
    }
    return v;
  });
}

export class LunaDBHttpClient {
  private readonly baseUrl: string;
  private readonly username?: string;
  private readonly password?: string;
  private readonly tokenTtlSeconds: number;
  private readonly defaultTimeoutMs: number;
  private readonly defaultMaxWakeRetries: number;
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly endpoint?: string;
  private readonly useBigInt64: boolean;
  private bearerToken: string | null;
  private defaultReadPreference: HttpReadPreference;
  private lastSeenWriteLsn = 0;

  constructor(options: LunaDBHttpClientOptions) {
    if (!options?.baseUrl) {
      throw new Error("LunaDBHttpClient requires a non-empty baseUrl");
    }
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.username = options.username;
    this.password = options.password;
    this.bearerToken = options.token ?? null;
    this.tokenTtlSeconds = options.tokenTtlSeconds ?? 300;
    this.defaultTimeoutMs = options.defaultTimeoutMs ?? 15_000;
    this.defaultMaxWakeRetries = Math.max(0, Math.floor(options.maxWakeRetries ?? 2));
    this.defaultReadPreference =
      options.readPreference === "secondaryPreferred" ? "secondaryPreferred" : "primary";
    this.endpoint = options.endpoint?.trim() || undefined;
    this.useBigInt64 = Boolean(options.useBigInt64);
    this.fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof this.fetchImpl !== "function") {
      throw new Error("No standard fetch implementation available in this runtime");
    }
  }

  public sessionLsn(): number {
    return this.lastSeenWriteLsn;
  }

  public observeLsn(lsn: number): void {
    if (Number.isFinite(lsn) && lsn > this.lastSeenWriteLsn) {
      this.lastSeenWriteLsn = Math.floor(lsn);
    }
  }

  public get readPreference(): HttpReadPreference {
    return this.defaultReadPreference;
  }

  public setReadPreference(pref: HttpReadPreference): void {
    this.defaultReadPreference = pref === "secondaryPreferred" ? "secondaryPreferred" : "primary";
  }

  public get token(): string | null {
    return this.bearerToken;
  }

  public setToken(token: string | null): void {
    this.bearerToken = token;
  }

  private buildAuthHeader(): string {
    if (this.bearerToken) {
      return `Bearer ${this.bearerToken}`;
    }
    if (this.username && this.password) {
      return `Basic ${encodeBase64Utf8(`${this.username}:${this.password}`)}`;
    }
    throw new LunaDBHttpError(401, "ERR_AUTH_MISSING", "No token or username/password configured");
  }

  private async requestJson<T = any>(
    path: string,
    method: "GET" | "POST" | "PATCH" | "DELETE",
    body?: Record<string, any>,
    requireAuth: boolean = true,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const totalBudgetMs = opts?.timeoutMs ?? this.defaultTimeoutMs;
    const deadlineMs = totalBudgetMs > 0 ? Date.now() + totalBudgetMs : 0;
    const maxWakeRetries = Math.max(
      0,
      Math.floor(opts?.maxWakeRetries ?? this.defaultMaxWakeRetries),
    );
    const isReadReq =
      path === "/v1/query" ||
      (path.startsWith("/v1/collections/") &&
        (path.endsWith("/mget") ||
          (path.includes("/rollups/") && path.endsWith("/query")))) ||
      (path === "/v1/rpc" &&
        (body?.op === "get" || body?.op === "mget" || body?.op === "query"));
    let wireBody = body;
    if (isReadReq && body !== undefined && opts?.readPreference === "primary") {
      const nextBody: Record<string, any> = { ...body };
      if (body.query && typeof body.query === "object" && !Array.isArray(body.query)) {
        nextBody.query = {
          ...body.query,
          read_preference: "primary",
        };
        if ("read_preference" in body) {
          nextBody.read_preference = "primary";
        }
      } else if (
        (path.includes("/rollups/") && path.endsWith("/query")) ||
        "read_preference" in body
      ) {
        nextBody.read_preference = "primary";
      }
      wireBody = nextBody;
    }
    const serializedBody = wireBody !== undefined ? stringifyJsonWithBigInt(wireBody) : undefined;
    let reauthed = false;

    for (let attempt = 0; attempt <= maxWakeRetries; attempt++) {
      if (opts?.signal?.aborted) {
        throw createHttpAbortError(opts.signal);
      }

      const headers: Record<string, string> = {
        Accept: "application/json",
      };
      if (this.endpoint) {
        headers["X-LunaDB-Endpoint"] = this.endpoint;
      }
      if (serializedBody !== undefined) {
        headers["Content-Type"] = "application/json";
      }
      const usedBearer = requireAuth && Boolean(this.bearerToken);
      const sentToken = this.bearerToken;
      if (requireAuth) {
        headers["Authorization"] = this.buildAuthHeader();
      }
      if (isReadReq) {
        const qObj = wireBody?.query as Record<string, any> | undefined;
        const rawPref = qObj?.read_preference ?? wireBody?.read_preference;
        const bodyPref: HttpReadPreference | undefined =
          rawPref === "primary" || rawPref === "secondaryPreferred"
            ? rawPref
            : undefined;
        const bodyMin =
          typeof qObj?.min_lsn === "number"
            ? qObj.min_lsn
            : typeof wireBody?.min_lsn === "number"
              ? wireBody.min_lsn
              : undefined;
        const effPref: HttpReadPreference =
          opts?.readPreference ??
          bodyPref ??
          this.defaultReadPreference;
        const effMin =
          opts?.minLsn ??
          bodyMin ??
          (effPref === "secondaryPreferred" ? this.lastSeenWriteLsn : 0);
        if (effPref === "secondaryPreferred") {
          headers["X-LunaDB-Read-Preference"] = "secondaryPreferred";
        } else if (opts?.readPreference === "primary") {
          headers["X-LunaDB-Read-Preference"] = "primary";
        }
        if (effMin > 0) {
          headers["X-LunaDB-Min-LSN"] = String(Math.floor(effMin));
        }
      }

      let attemptTimeoutMs = 0;
      if (deadlineMs > 0) {
        attemptTimeoutMs = deadlineMs - Date.now();
        if (attemptTimeoutMs <= 0) {
          throw new LunaDBHttpError(
            504,
            ERR_TIMEOUT,
            `HTTP request timed out after ${totalBudgetMs}ms`,
            true,
          );
        }
      }

      const ac = new AbortController();
      let timer: ReturnType<typeof setTimeout> | null = null;
      const onExtAbort = () => ac.abort(opts?.signal?.reason);

      if (opts?.signal) {
        opts.signal.addEventListener("abort", onExtAbort, { once: true });
      }
      if (attemptTimeoutMs > 0) {
        timer = setTimeout(() => {
          ac.abort(
            new LunaDBHttpError(
              504,
              ERR_TIMEOUT,
              `HTTP request timed out after ${totalBudgetMs}ms`,
              true,
            ),
          );
        }, attemptTimeoutMs);
      }

      try {
        const resp = await this.fetchImpl(`${this.baseUrl}${path}`, {
          method,
          headers,
          body: serializedBody,
          signal: ac.signal,
        });

        const lsnHdr = resp.headers?.get?.("x-lunadb-lsn");
        if (lsnHdr) {
          const parsedLsn = Number(lsnHdr);
          if (Number.isFinite(parsedLsn) && parsedLsn > 0) {
            this.observeLsn(parsedLsn);
          }
        }
        const rawText = await resp.text();
        let parsed: Record<string, any> = {};
        if (resp.ok && resp.status !== 202) {
          try {
            const val = rawText.trim() ? JSON.parse(rawText) : {};
            if (!val || typeof val !== "object" || Array.isArray(val)) {
              throw new Error("Expected JSON object response");
            }
            parsed = val as Record<string, any>;
          } catch (parseErr) {
            throw new LunaDBHttpError(
              502,
              "ERR_UPSTREAM_DECODE",
              `Failed to decode JSON response from upstream: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`,
              true,
            );
          }
        } else if (rawText.trim()) {
          try {
            const val = parseJsonWithOptionalBigInt(rawText, this.useBigInt64);
            if (val && typeof val === "object" && !Array.isArray(val)) {
              parsed = val as Record<string, any>;
            }
          } catch {
            parsed = {};
          }
        }
        if (typeof parsed.commit_lsn === "number" && parsed.commit_lsn > 0) {
          this.observeLsn(parsed.commit_lsn);
        }
        if (!resp.ok || resp.status === 202 || parsed.ok === false) {
          const is202 = resp.status === 202;
          const httpErr = new LunaDBHttpError(
            resp.status,
            typeof parsed.code === "string" && parsed.code
              ? parsed.code
              : is202
                ? ERR_ENDPOINT_WAKING
                : "ERR_HTTP",
            typeof parsed.error === "string" && parsed.error
              ? parsed.error
              : is202
                ? (resp.statusText || "Endpoint is waking up")
                : resp.statusText,
            is202 ? true : Boolean(parsed.retryable),
            parsed.details && typeof parsed.details === "object" ? parsed.details : undefined,
          );
          if (
            requireAuth &&
            usedBearer &&
            !reauthed &&
            resp.status === 401 &&
            httpErr.code === ERR_AUTH_INVALID &&
            Boolean(this.username && this.password)
          ) {
            reauthed = true;
            if (this.bearerToken === sentToken) {
              this.bearerToken = null;
            }
            await this.authenticate(this.tokenTtlSeconds, opts);
            attempt--;
            continue;
          }
          if ((httpErr.code === ERR_ENDPOINT_WAKING || is202) && attempt < maxWakeRetries) {
            const remaining = deadlineMs > 0 ? deadlineMs - Date.now() : 2_000;
            if (remaining > 20) {
              await sleepWakeBackoff(attempt, remaining - 10, opts?.signal);
              continue;
            }
          }
          throw httpErr;
        }
        return parsed as T;
      } finally {
        if (timer) clearTimeout(timer);
        if (opts?.signal) {
          opts.signal.removeEventListener("abort", onExtAbort);
        }
      }
    }

    throw new LunaDBHttpError(503, ERR_ENDPOINT_WAKING, "Endpoint is still waking up", true);
  }

  /** Exchanges username/password for a fast HMAC-SHA256 Bearer session token and stores it on this client. */
  public async authenticate(
    ttlSeconds: number = this.tokenTtlSeconds,
    opts?: HttpOperationOptions,
  ): Promise<HttpTokenResult> {
    if (!this.username || !this.password) {
      throw new LunaDBHttpError(400, "ERR_AUTH_MISSING", "username and password are required for authenticate()");
    }
    const res = await this.requestJson<{
      token: string;
      username: string;
      expires_at: string;
    }>(
      "/v1/auth/token",
      "POST",
      { username: this.username, password: this.password, ttl_seconds: ttlSeconds },
      false,
      opts,
    );
    this.bearerToken = res.token;
    return {
      token: res.token,
      username: res.username,
      expiresAt: res.expires_at,
    };
  }

  public async rpc<T = any>(
    payload: Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    return this.requestJson<T>("/v1/rpc", "POST", payload, true, opts);
  }

  public async health(
    opts?: HttpOperationOptions,
  ): Promise<{ status: string; version: string; role: string; cluster_id?: string; term?: number }> {
    return this.requestJson("/v1/health", "GET", undefined, false, opts);
  }

  public async collectionList(opts?: HttpOperationOptions): Promise<string[]> {
    const res = await this.requestJson<{ collections?: string[] }>("/v1/rpc", "POST", { op: "collection_list" }, true, opts);
    return res.collections ?? [];
  }

  public async collectionCreate(collection: string, opts?: HttpOperationOptions): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "collection_create", collection }, true, opts);
  }

  public async collectionDelete(collection: string, opts?: HttpOperationOptions): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "collection_delete", collection }, true, opts);
  }

  public async collectionItemGet<T = any>(
    collection: string,
    key: string,
    opts?: HttpOperationOptions,
  ): Promise<HttpGetResult<T>> {
    const res = await this.requestJson<{ found: boolean; value?: T }>(
      "/v1/rpc",
      "POST",
      { op: "get", collection, key },
      true,
      opts,
    );
    return { found: Boolean(res.found), value: res.found ? (res.value ?? null) : null };
  }

  public async collectionItemGetMany<T = any>(
    collection: string,
    keys: string[],
    opts?: HttpOperationOptions,
  ): Promise<HttpMGetResult<T>> {
    if (keys.length > 10_000) {
      throw new RangeError(`mget keys count (${keys.length}) exceeds maximum allowed limit (10000)`);
    }
    const path = `/v1/collections/${encodeURIComponent(collection)}/mget`;
    const res = await this.requestJson<{
      documents?: Record<string, T>;
      results?: Array<{ _id: string; doc: T }>;
      missing?: string[];
    }>(path, "POST", { keys }, true, opts);
    return {
      documents: res.documents ?? {},
      results: Array.isArray(res.results) ? res.results : [],
      missing: Array.isArray(res.missing) ? res.missing : [],
    };
  }

  public async rollupCreate(
    collection: string,
    spec: HttpRollupSpec,
    opts?: HttpOperationOptions,
  ): Promise<HttpRollupSpec> {
    const path = `/v1/collections/${encodeURIComponent(collection)}/rollups`;
    const res = await this.requestJson<{ rollup: HttpRollupSpec }>(
      path,
      "POST",
      spec as unknown as Record<string, any>,
      true,
      opts,
    );
    return res.rollup;
  }

  public async rollupList(
    collection: string,
    opts?: HttpOperationOptions,
  ): Promise<HttpRollupSpec[]> {
    const path = `/v1/collections/${encodeURIComponent(collection)}/rollups`;
    const res = await this.requestJson<{ rollups?: HttpRollupSpec[] }>(
      path,
      "GET",
      undefined,
      true,
      opts,
    );
    return Array.isArray(res.rollups) ? res.rollups : [];
  }

  public async rollupDelete(
    collection: string,
    rollupName: string,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    const path = `/v1/collections/${encodeURIComponent(collection)}/rollups/${encodeURIComponent(rollupName)}`;
    await this.requestJson(path, "DELETE", undefined, true, opts);
  }

  public async rollupQuery<T = Record<string, any>>(
    collection: string,
    rollupName: string,
    req: HttpRollupQueryRequest = {},
    opts?: HttpOperationOptions,
  ): Promise<T[]> {
    const path = `/v1/collections/${encodeURIComponent(collection)}/rollups/${encodeURIComponent(rollupName)}/query`;
    const res = await this.requestJson<{ results?: T[] }>(
      path,
      "POST",
      req as unknown as Record<string, any>,
      true,
      opts,
    );
    return Array.isArray(res.results) ? res.results : [];
  }

  public async collectionItemSet<T = any>(
    collection: string,
    doc: T,
    key: string = "",
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const res = await this.requestJson<{ value: T }>(
      "/v1/rpc",
      "POST",
      { op: "set", collection, key, doc },
      true,
      opts,
    );
    return res.value;
  }

  public async collectionItemUpdate<T = any>(
    collection: string,
    key: string,
    patch: HttpAtomicUpdateOperators<T> | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const upd = normalizeHttpPatchToMutateUpdate(patch as Record<string, any>);
    const res = await this.collectionItemMutate<T>(collection, key, upd, {
      ...opts,
      returnDocument: "after",
    });
    if (!res.matched) {
      throw new LunaDBHttpError(404, ERR_NOT_FOUND, "document not found", false);
    }
    return res.value as T;
  }

  public async collectionItemSetMany<T extends Record<string, any> = any>(
    collection: string,
    docs: T[],
    opts?: HttpOperationOptions,
  ): Promise<HttpMutationResult> {
    const res = await this.rpc<{ message?: string; commit_lsn?: number }>(
      { op: "set_many", collection, docs },
      opts,
    );
    return {
      message: typeof res.message === "string" ? res.message : "",
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
    };
  }

  public async collectionItemUpdateMany<T = any>(
    collection: string,
    items: Array<{ _id: string; patch: Partial<T> | Record<string, any> }>,
    opts?: HttpOperationOptions,
  ): Promise<HttpMutationResult> {
    const res = await this.rpc<{
      message?: string;
      failed_keys?: string[];
      commit_lsn?: number;
    }>({ op: "update_many", collection, items }, opts);
    return {
      message: typeof res.message === "string" ? res.message : "",
      failedKeys: Array.isArray(res.failed_keys) ? res.failed_keys : undefined,
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
    };
  }

  public async collectionItemMutate<T = any>(
    collection: string,
    key: string,
    update: HttpAtomicUpdateOperators<T> | Record<string, any>,
    opts?: HttpMutateOptions,
  ): Promise<HttpMutateResult<T>> {
    const body: Record<string, any> = { update };
    if (opts?.condition) body.condition = opts.condition;
    if (opts?.upsert) body.upsert = true;
    if (opts?.returnDocument) body.return_document = opts.returnDocument;
    const basePath = `/v1/collections/${encodeURIComponent(collection)}/documents`;
    const path = key ? `${basePath}/${encodeURIComponent(key)}` : basePath;
    const res = await this.requestJson<{
      matched?: boolean;
      modified?: boolean;
      upserted?: boolean;
      exists?: boolean;
      key?: string;
      commit_lsn?: number;
      value?: T | null;
    }>(path, "PATCH", body, true, opts);
    return {
      matched: Boolean(res.matched),
      modified: Boolean(res.modified),
      upserted: Boolean(res.upserted),
      exists: Boolean(res.exists),
      key: typeof res.key === "string" ? res.key : key,
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
      value: res.value ?? null,
    };
  }

  public async collectionItemDelete(
    collection: string,
    key: string,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "delete", collection, key }, true, opts);
  }

  public async collectionItemDeleteMany(
    collection: string,
    keys: string[],
    opts?: HttpOperationOptions,
  ): Promise<HttpMutationResult> {
    if (keys.length > MAX_DELETE_KEYS_COUNT) {
      throw new RangeError(
        `collectionItemDeleteMany key count (${keys.length}) exceeds maximum limit (${MAX_DELETE_KEYS_COUNT})`,
      );
    }
    const res = await this.rpc<{ message?: string; commit_lsn?: number }>(
      { op: "delete_many", collection, keys },
      opts,
    );
    return {
      message: typeof res.message === "string" ? res.message : "",
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
    };
  }

  public async collectionUpdateWhere<T = any>(
    collection: string,
    query: HttpQuery | Record<string, any>,
    patch: Partial<T> | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<HttpMutationResult> {
    const res = await this.rpc<{ message?: string; commit_lsn?: number }>(
      { op: "update_where", collection, query, patch },
      opts,
    );
    return {
      message: typeof res.message === "string" ? res.message : "",
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
    };
  }

  public async collectionDeleteWhere(
    collection: string,
    query: HttpQuery | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<HttpMutationResult> {
    const res = await this.rpc<{ message?: string; commit_lsn?: number }>(
      { op: "delete_where", collection, query },
      opts,
    );
    return {
      message: typeof res.message === "string" ? res.message : "",
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
    };
  }

  public async collectionQuery<T = any>(
    collection: string,
    query: HttpQuery | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const page = await this.collectionQueryPage<T>(collection, query, opts);
    return page.results;
  }

  public async collectionQueryPage<T = any>(
    collection: string,
    query: HttpQuery | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<HttpQueryPageResult<T>> {
    const res = await this.requestJson<{ results?: T; next_cursor?: string }>(
      "/v1/query",
      "POST",
      { collection, query },
      true,
      opts,
    );
    return {
      results: (res.results ?? []) as T,
      nextCursor: typeof res.next_cursor === "string" && res.next_cursor.length > 0 ? res.next_cursor : null,
    };
  }

  public async collectionIndexCreateEx(
    collection: string,
    indexSpec: HttpIndexSpec | Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<HttpIndexSpec & Record<string, any>> {
    const res = await this.requestJson<{ index: HttpIndexSpec & Record<string, any> }>(
      "/v1/rpc",
      "POST",
      { op: "index_create_ex", collection, index_spec: indexSpec },
      true,
      opts,
    );
    return res.index;
  }

  public async collectionIndexList(
    collection: string,
    opts?: HttpOperationOptions,
  ): Promise<HttpIndexListResult> {
    const res = await this.rpc<{
      indexes?: string[];
      index_specs?: Array<HttpIndexSpec & Record<string, any>>;
    }>({ op: "index_list", collection }, opts);
    return {
      indexes: Array.isArray(res.indexes) ? res.indexes : [],
      indexSpecs: Array.isArray(res.index_specs) ? res.index_specs : [],
    };
  }

  public async collectionIndexDelete(
    collection: string,
    field: string,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    await this.rpc({ op: "index_delete", collection, field }, opts);
  }

  public async collectionSchemaSet(
    collection: string,
    schema: Record<string, any> | null,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "schema_set", collection, schema }, true, opts);
  }

  public async collectionSchemaGet(
    collection: string,
    opts?: HttpOperationOptions,
  ): Promise<HttpCollectionSchema | null> {
    try {
      const res = await this.requestJson<{ schema?: HttpCollectionSchema | null }>(
        "/v1/rpc",
        "POST",
        { op: "schema_get", collection },
        true,
        opts,
      );
      if (!res || res.schema == null) {
        return null;
      }
      return res.schema;
    } catch (err) {
      if (
        err instanceof LunaDBHttpError &&
        (err.httpStatus === 404 || err.code === ERR_NOT_FOUND)
      ) {
        return null;
      }
      throw err;
    }
  }

  public async collectionAnalyze(
    collection: string,
    opts?: HttpOperationOptions,
  ): Promise<HttpAnalyzeResult> {
    const raw = await this.requestJson<Record<string, any>>(
      "/v1/rpc",
      "POST",
      { op: "analyze", collection },
      true,
      opts,
    );
    return {
      collection:
        typeof raw.collection === "string" && raw.collection.length > 0
          ? raw.collection
          : collection,
      analyzedIndexes: Number(raw.analyzed_indexes ?? 0),
      estimatedDocCount: Number(raw.estimated_doc_count ?? 0),
    };
  }

  /**
   * Opens a real-time Edge HTTP/2 Change Stream (`/v1/watch` via SSE or NDJSON) using 100% pure
   * WHATWG Web Streams (`ReadableStream<HttpChangeEvent<T>>`) + `AsyncIterable` with zero `node:*` imports.
   */
  public watch<T = any>(opts?: HttpWatchOptions): LunaDBEdgeChangeStream<T> {
    const maxEventBytes = 16 * 1024 * 1024; // 16 MiB anti-OOM line cap
    let resumeToken: string | null = opts?.resumeAfter ?? null;
    let closedByCaller = false;
    let activeAbort: AbortController | null = null;
    const format = opts?.format ?? "sse";
    const autoReconnect = Boolean(opts?.autoReconnect);
    const maxReconnects =
      opts?.maxReconnectAttempts ?? (autoReconnect ? 5 : 0);

    const abortCurrent = () => {
      if (activeAbort) {
        const ac = activeAbort;
        activeAbort = null;
        ac.abort();
      }
    };

    let stopWakeFn: ((err?: Error) => void) | null = null;
    const triggerStopWake = (err?: Error) => {
      if (stopWakeFn) {
        const fn = stopWakeFn;
        stopWakeFn = null;
        fn(err);
      }
    };

    const watchAbort = new AbortController();
    let readySettled = false;
    let resolveReady!: () => void;
    let rejectReady!: (err: unknown) => void;
    const ready = new Promise<void>((res, rej) => {
      resolveReady = res;
      rejectReady = rej;
    });
    // Prevent unhandled rejection when callers iterate `for await` without explicitly awaiting `stream.ready`.
    ready.catch(() => undefined);
    const settleReadyOk = () => {
      if (!readySettled) {
        readySettled = true;
        resolveReady();
      }
    };
    const settleReadyErr = (err: unknown) => {
      if (!readySettled) {
        readySettled = true;
        rejectReady(err);
      }
    };

    const onExternalAbort = () => {
      closedByCaller = true;
      const reason = opts?.signal ? createHttpAbortError(opts.signal) : new Error("Watch aborted");
      watchAbort.abort(reason);
      abortCurrent();
      triggerStopWake(reason);
    };
    if (opts?.signal) {
      if (opts.signal.aborted) {
        closedByCaller = true;
        watchAbort.abort(createHttpAbortError(opts.signal));
      } else {
        opts.signal.addEventListener("abort", onExternalAbort, { once: true });
      }
    }
    const cleanupExternalSignal = () => {
      if (opts?.signal) {
        opts.signal.removeEventListener("abort", onExternalAbort);
      }
    };

    const sleepBackoff = async (attempt: number): Promise<void> => {
      const base = 120 * (1 << Math.min(attempt, 5));
      const jitter = Math.floor(Math.random() * 50);
      if (watchAbort.signal.aborted) {
        throw watchAbort.signal.reason instanceof Error
          ? watchAbort.signal.reason
          : new Error("Watch aborted");
      }
      await new Promise<void>((resolve, reject) => {
        const onAb = () => {
          clearTimeout(t);
          reject(
            watchAbort.signal.reason instanceof Error
              ? watchAbort.signal.reason
              : new Error("Watch aborted"),
          );
        };
        const t = setTimeout(() => {
          watchAbort.signal.removeEventListener("abort", onAb);
          resolve();
        }, base + jitter);
        watchAbort.signal.addEventListener("abort", onAb, { once: true });
      });
    };

    const openOnce = async (): Promise<Response> => {
      const maxWake = opts?.maxWakeRetries ?? this.defaultMaxWakeRetries;
      let reauthed = false;

      for (let wakeAttempt = 0; ; wakeAttempt++) {
        if (closedByCaller || watchAbort.signal.aborted) {
          throw watchAbort.signal.reason instanceof Error
            ? watchAbort.signal.reason
            : new Error("Watch aborted");
        }
        const usedToken = this.token;
        const headers: Record<string, string> = {
          Authorization: this.buildAuthHeader(),
          "Cache-Control": "no-cache",
        };
        if (this.endpoint) {
          headers["X-LunaDB-Endpoint"] = this.endpoint;
        }
        if (resumeToken) {
          headers["Last-Event-ID"] = resumeToken;
        }

        let url = `${this.baseUrl}/v1/watch`;
        let method = "GET";
        let body: string | undefined;

        if (format === "ndjson") {
          method = "POST";
          headers["Content-Type"] = "application/json";
          headers["Accept"] = "application/x-ndjson";
          const payload: Record<string, any> = {};
          if (opts?.collections?.length) payload.collections = opts.collections;
          if (opts?.operations?.length) payload.operations = opts.operations;
          if (resumeToken) {
            payload.resume_after = resumeToken;
          } else if (opts?.startAtLsn && opts.startAtLsn > 0) {
            payload.start_at_lsn = opts.startAtLsn;
          }
          if (opts?.fullDocument) payload.full_document = opts.fullDocument;
          if (opts?.heartbeatMs && opts.heartbeatMs > 0) {
            payload.heartbeat_ms = opts.heartbeatMs;
          }
          if (opts?.maxAwaitMs && opts.maxAwaitMs > 0) {
            payload.max_await_ms = opts.maxAwaitMs;
          }
          body = JSON.stringify(payload);
        } else {
          headers["Accept"] = "text/event-stream";
          const params = new URLSearchParams();
          if (opts?.collections?.length) {
            params.set("collections", opts.collections.join(","));
          }
          if (opts?.operations?.length) {
            params.set("operations", opts.operations.join(","));
          }
          if (resumeToken) {
            params.set("resume_after", resumeToken);
          } else if (opts?.startAtLsn && opts.startAtLsn > 0) {
            params.set("start_at_lsn", String(opts.startAtLsn));
          }
          if (opts?.fullDocument) params.set("full_document", opts.fullDocument);
          if (opts?.heartbeatMs && opts.heartbeatMs > 0) {
            params.set("heartbeat_ms", String(opts.heartbeatMs));
          }
          if (opts?.maxAwaitMs && opts.maxAwaitMs > 0) {
            params.set("max_await_ms", String(opts.maxAwaitMs));
          }
          const qs = params.toString();
          if (qs) url += `?${qs}`;
        }

        const ac = new AbortController();
        activeAbort = ac;
        const handshakeTimeoutMs = opts?.timeoutMs ?? this.defaultTimeoutMs;
        let handshakeTimer: ReturnType<typeof setTimeout> | null = null;
        if (handshakeTimeoutMs > 0) {
          handshakeTimer = setTimeout(() => {
            ac.abort(
              new LunaDBHttpError(
                504,
                ERR_TIMEOUT,
                `Watch handshake timed out after ${handshakeTimeoutMs}ms`,
                true,
              ),
            );
          }, handshakeTimeoutMs);
        }

        let resp: Response;
        try {
          resp = await this.fetchImpl(url, {
            method,
            headers,
            body,
            signal: ac.signal,
          });
        } catch (err) {
          if (activeAbort === ac) activeAbort = null;
          throw err;
        } finally {
          if (handshakeTimer) {
            clearTimeout(handshakeTimer);
            handshakeTimer = null;
          }
        }

        if (resp.ok && resp.status !== 202 && resp.body) {
          const hdrTok = resp.headers?.get?.("X-LunaDB-Resume-Token");
          if (hdrTok && hdrTok.trim().length > 0) {
            resumeToken = hdrTok.trim();
          }
          return resp;
        }

        if (activeAbort === ac) activeAbort = null;
        let parsed: any = null;
        try {
          const txt = await resp.text();
          parsed = txt ? JSON.parse(txt) : null;
        } catch {
          parsed = null;
        }

        if (
          resp.status === 401 &&
          usedToken &&
          !reauthed &&
          this.username &&
          this.password
        ) {
          reauthed = true;
          if (this.bearerToken === usedToken) this.bearerToken = null;
          await this.authenticate(undefined, { signal: watchAbort.signal, timeoutMs: opts?.timeoutMs });
          wakeAttempt--;
          continue;
        }

        const is202 = resp.status === 202;
        const httpErr = new LunaDBHttpError(
          resp.status,
          parsed?.code || (is202 ? ERR_ENDPOINT_WAKING : "ERR_HTTP"),
          parsed?.error || resp.statusText || (is202 ? "Endpoint is waking up" : `HTTP ${resp.status}`),
          is202 ? true : Boolean(parsed?.retryable),
          parsed?.details,
        );

        const isWaking =
          httpErr.code === ERR_ENDPOINT_WAKING ||
          ((resp.status === 202 || resp.status === 503) && httpErr.retryable);
        if (isWaking && wakeAttempt < maxWake) {
          await sleepBackoff(wakeAttempt);
          continue;
        }
        throw httpErr;
      }
    };

    const stream = new ReadableStream<HttpChangeEvent<T>>({
      start: async (controller) => {
        let reconnectAttempt = 0;
        let finished = false;

        const safeClose = () => {
          if (finished) return;
          finished = true;
          settleReadyErr(new Error("Watch closed"));
          cleanupExternalSignal();
          abortCurrent();
          try {
            controller.close();
          } catch {
            // already closed
          }
        };

        const safeError = (err: unknown) => {
          if (finished) return;
          finished = true;
          settleReadyErr(err);
          cleanupExternalSignal();
          abortCurrent();
          try {
            controller.error(err);
          } catch {
            // already errored
          }
        };

        let wakeReadWaiter: (() => void) | null = null;
        stopWakeFn = (err?: Error) => {
          if (wakeReadWaiter) {
            const w = wakeReadWaiter;
            wakeReadWaiter = null;
            w();
          }
          if (err) {
            safeError(err);
          } else {
            safeClose();
          }
        };

        while (!finished) {
          if (closedByCaller) {
            if (opts?.signal?.aborted) {
              safeError(
                opts.signal.reason instanceof Error
                  ? opts.signal.reason
                  : new Error("Watch aborted"),
              );
            } else {
              safeClose();
            }
            return;
          }

          let terminalEndErr: LunaDBHttpError | null = null;
          let awaitCompleted = false;

          try {
            const resp = await openOnce();
            settleReadyOk();
            const decoder = new TextDecoder();
            const reader = resp.body!.getReader();
            let buffer = "";
            let sseEvent = "message";
            let sseId = "";
            let sseDataLines: string[] = [];

            const dispatchSSEFrame = (): boolean => {
              if (sseId) {
                resumeToken = sseId;
              }
              if (sseDataLines.length === 0) {
                sseEvent = "message";
                sseId = "";
                return true;
              }
              const rawData = sseDataLines.join("\n");
              const evName = sseEvent;
              sseEvent = "message";
              sseId = "";
              sseDataLines = [];

              if (evName === "ready" || evName === "heartbeat") {
                reconnectAttempt = 0;
                try {
                  const meta = JSON.parse(rawData);
                  if (typeof meta?.resume_token === "string" && meta.resume_token) {
                    resumeToken = meta.resume_token;
                  }
                } catch {
                  // ignore non-JSON comment/heartbeat
                }
                return true;
              }
              if (evName === "end") {
                const endMeta = JSON.parse(rawData);
                if (
                  typeof endMeta?.details?.resume_token === "string" &&
                  endMeta.details.resume_token
                ) {
                  resumeToken = endMeta.details.resume_token;
                }
                if (endMeta?.code === "WATCH_AWAIT_COMPLETED") {
                  awaitCompleted = true;
                  return false;
                }
                const endCode = endMeta?.code || "ERR_WATCH_ENDED";
                const endStatus =
                  endCode === ERR_AUTH_INVALID
                    ? 401
                    : endCode === ERR_RESUME_TOKEN_EXPIRED
                      ? 410
                      : 503;
                terminalEndErr = new LunaDBHttpError(
                  endStatus,
                  endCode,
                  endMeta?.error || endMeta?.code || "Change stream ended",
                  Boolean(endMeta?.retryable),
                  endMeta?.details,
                );
                return false;
              }

              reconnectAttempt = 0;
              const parsedEv = parseJsonWithOptionalBigInt(rawData, this.useBigInt64) as HttpChangeEvent<T>;
              if (typeof parsedEv.id === "string" && parsedEv.id.length > 0) {
                resumeToken = parsedEv.id;
              }
              controller.enqueue(parsedEv);
              return true;
            };

            const dispatchNDJSONLine = (line: string): boolean => {
              const trimmed = line.trim();
              if (!trimmed) return true;
              const obj = parseJsonWithOptionalBigInt(trimmed, this.useBigInt64);
              if (obj && typeof obj.type === "string") {
                if (obj.type === "ready" || obj.type === "heartbeat") {
                  reconnectAttempt = 0;
                  if (typeof obj.resume_token === "string" && obj.resume_token) {
                    resumeToken = obj.resume_token;
                  }
                  return true;
                }
                if (obj.type === "end") {
                  if (
                    typeof obj.details?.resume_token === "string" &&
                    obj.details.resume_token
                  ) {
                    resumeToken = obj.details.resume_token;
                  }
                  if (obj.code === "WATCH_AWAIT_COMPLETED") {
                    awaitCompleted = true;
                    return false;
                  }
                  const endCode = obj.code || "ERR_WATCH_ENDED";
                  const endStatus =
                    endCode === ERR_AUTH_INVALID
                      ? 401
                      : endCode === ERR_RESUME_TOKEN_EXPIRED
                        ? 410
                        : 503;
                  terminalEndErr = new LunaDBHttpError(
                    endStatus,
                    endCode,
                    obj.error || obj.code || "Change stream ended",
                    Boolean(obj.retryable),
                    obj.details,
                  );
                  return false;
                }
              }
              reconnectAttempt = 0;
              const ev = obj as HttpChangeEvent<T>;
              if (typeof ev.id === "string" && ev.id.length > 0) {
                resumeToken = ev.id;
              }
              controller.enqueue(ev);
              return true;
            };

            let keepReading = true;
            try {
              while (keepReading && !closedByCaller && !finished) {
                const readResult = await new Promise<
                  ReadableStreamReadResult<Uint8Array> | null
                >((resolve, reject) => {
                  if (closedByCaller || finished) {
                    resolve(null);
                    return;
                  }
                  wakeReadWaiter = () => resolve(null);
                  reader.read().then(
                    (res) => {
                      if (wakeReadWaiter) wakeReadWaiter = null;
                      resolve(res);
                    },
                    (err) => {
                      if (wakeReadWaiter) wakeReadWaiter = null;
                      reject(err);
                    },
                  );
                });
                if (!readResult) {
                  break;
                }
                const { value, done } = readResult;
                if (done) {
                  buffer += decoder.decode();
                  break;
                }
                buffer += decoder.decode(value, { stream: true });
                if (buffer.length > maxEventBytes) {
                  throw new LunaDBHttpError(
                    413,
                    "ERR_PAYLOAD_TOO_LARGE",
                    `Watch event frame exceeded ${maxEventBytes} bytes limit`,
                    false,
                  );
                }

                let nlIdx: number;
                while ((nlIdx = buffer.indexOf("\n")) !== -1) {
                  let line = buffer.slice(0, nlIdx);
                  buffer = buffer.slice(nlIdx + 1);
                  if (line.endsWith("\r")) {
                    line = line.slice(0, -1);
                  }

                  if (format === "ndjson") {
                    if (!dispatchNDJSONLine(line)) {
                      keepReading = false;
                      break;
                    }
                  } else {
                    if (line === "") {
                      if (!dispatchSSEFrame()) {
                        keepReading = false;
                        break;
                      }
                    } else if (line.startsWith(":")) {
                      continue;
                    } else if (line.startsWith("event:")) {
                      sseEvent = line.slice(6).trim();
                    } else if (line.startsWith("id:")) {
                      sseId = line.slice(3).trim();
                    } else if (line.startsWith("data:")) {
                      sseDataLines.push(line.slice(5).trimStart());
                    }
                  }
                }
              }

              if (keepReading && !closedByCaller && buffer.trim().length > 0) {
                if (format === "ndjson") {
                  dispatchNDJSONLine(buffer);
                } else if (sseDataLines.length > 0) {
                  dispatchSSEFrame();
                }
              } else if (keepReading && !closedByCaller && format === "sse" && sseDataLines.length > 0) {
                dispatchSSEFrame();
              }
            } finally {
              try {
                await reader.cancel();
              } catch {
                // ignore
              }
              reader.releaseLock();
            }

            if (awaitCompleted || (closedByCaller && !opts?.signal?.aborted)) {
              safeClose();
              return;
            }
            if (terminalEndErr) {
              const errEnd: LunaDBHttpError = terminalEndErr;
              if (
                autoReconnect &&
                errEnd.retryable &&
                reconnectAttempt < maxReconnects &&
                !closedByCaller
              ) {
                await sleepBackoff(reconnectAttempt++);
                continue;
              }
              safeError(errEnd);
              return;
            }
            if (
              autoReconnect &&
              reconnectAttempt < maxReconnects &&
              !closedByCaller
            ) {
              await sleepBackoff(reconnectAttempt++);
              continue;
            }
            safeError(
              new LunaDBHttpError(
                503,
                "ERR_WATCH_DISCONNECTED",
                "Watch stream disconnected unexpectedly",
                true,
              ),
            );
            return;
          } catch (err: any) {
            if (closedByCaller && !opts?.signal?.aborted) {
              safeClose();
              return;
            }
            const nonRetryableLogical =
              err instanceof LunaDBHttpError && Boolean(err.code) && !err.retryable;
            if (
              autoReconnect &&
              !nonRetryableLogical &&
              reconnectAttempt < maxReconnects &&
              !opts?.signal?.aborted &&
              !closedByCaller
            ) {
              try {
                await sleepBackoff(reconnectAttempt++);
                continue;
              } catch (abErr) {
                safeError(abErr);
                return;
              }
            }
            safeError(err);
            return;
          }
        }
      },
      cancel: () => {
        closedByCaller = true;
        watchAbort.abort(new Error("Watch cancelled"));
        cleanupExternalSignal();
        abortCurrent();
        triggerStopWake();
      },
    });

    return {
      stream,
      ready,
      get lastResumeToken() {
        return resumeToken;
      },
      async close(): Promise<void> {
        closedByCaller = true;
        cleanupExternalSignal();
        abortCurrent();
        triggerStopWake();
        try {
          await stream.cancel();
        } catch {
          // ignore if locked by active reader
        }
      },
      async *[Symbol.asyncIterator](): AsyncGenerator<
        HttpChangeEvent<T>,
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

export default LunaDBHttpClient;
