/**
 * Lightweight pure-ESM HTTP/2 Edge client for LunaDB v2.1.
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
export const ERR_AUTH_INVALID = "ERR_AUTH_INVALID";
export const ERR_QUOTA_EXCEEDED = "ERR_QUOTA_EXCEEDED";
export const ERR_RATE_LIMITED = "ERR_RATE_LIMITED";
export const ERR_TENANT_SUSPENDED = "ERR_TENANT_SUSPENDED";
export const ERR_ENDPOINT_WAKING = "ERR_ENDPOINT_WAKING";
export const ERR_FENCED_PRIMARY = "ERR_FENCED_PRIMARY";
export const ERR_INVALID_UPDATE_OP = "ERR_INVALID_UPDATE_OP";
export const ERR_INVALID_UPDATE_PATH = "ERR_INVALID_UPDATE_PATH";
export const ERR_TYPE_MISMATCH = "ERR_TYPE_MISMATCH";
export const ERR_NUMERIC_OVERFLOW = "ERR_NUMERIC_OVERFLOW";
export const ERR_IMMUTABLE_FIELD = "ERR_IMMUTABLE_FIELD";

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
}

export interface HttpOperationOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
  maxWakeRetries?: number;
}

export interface HttpQueryPageResult<T = any> {
  results: T;
  nextCursor: string | null;
}

export interface HttpGetResult<T = any> {
  found: boolean;
  value: T | null;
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

  public isMVCCConflict(): boolean {
    return this.code === ERR_MVCC_CONFLICT;
  }

  public isUniqueViolation(): boolean {
    return this.code === ERR_UNIQUE_VIOLATION;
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

export class LunaDBHttpClient {
  private readonly baseUrl: string;
  private readonly username?: string;
  private readonly password?: string;
  private readonly tokenTtlSeconds: number;
  private readonly defaultTimeoutMs: number;
  private readonly defaultMaxWakeRetries: number;
  private readonly fetchImpl: typeof globalThis.fetch;
  private bearerToken: string | null;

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
    this.fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof this.fetchImpl !== "function") {
      throw new Error("No standard fetch implementation available in this runtime");
    }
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
    method: "GET" | "POST" | "PATCH",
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
    const serializedBody = body !== undefined ? JSON.stringify(body) : undefined;
    let reauthed = false;

    for (let attempt = 0; attempt <= maxWakeRetries; attempt++) {
      if (opts?.signal?.aborted) {
        throw createHttpAbortError(opts.signal);
      }

      const headers: Record<string, string> = {
        Accept: "application/json",
      };
      if (serializedBody !== undefined) {
        headers["Content-Type"] = "application/json";
      }
      const usedBearer = requireAuth && Boolean(this.bearerToken);
      const sentToken = this.bearerToken;
      if (requireAuth) {
        headers["Authorization"] = this.buildAuthHeader();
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

        const parsed = (await resp.json().catch(() => ({}))) as Record<string, any>;
        if (!resp.ok || parsed.ok === false) {
          const httpErr = new LunaDBHttpError(
            resp.status,
            typeof parsed.code === "string" ? parsed.code : "ERR_HTTP",
            typeof parsed.error === "string" ? parsed.error : resp.statusText,
            Boolean(parsed.retryable),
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
          if (httpErr.code === ERR_ENDPOINT_WAKING && attempt < maxWakeRetries) {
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
    const res = await this.requestJson<{ value: T }>(
      "/v1/rpc",
      "POST",
      { op: "update", collection, key, patch },
      true,
      opts,
    );
    return res.value;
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
      document?: T | null;
    }>(path, "PATCH", body, true, opts);
    return {
      matched: Boolean(res.matched),
      modified: Boolean(res.modified),
      upserted: Boolean(res.upserted),
      exists: Boolean(res.exists),
      key: typeof res.key === "string" ? res.key : key,
      commitLsn: typeof res.commit_lsn === "number" && res.commit_lsn > 0 ? res.commit_lsn : undefined,
      value: res.value ?? res.document ?? null,
    };
  }

  public async collectionItemDelete(
    collection: string,
    key: string,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "delete", collection, key }, true, opts);
  }

  public async collectionQuery<T = any>(
    collection: string,
    query: Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const page = await this.collectionQueryPage<T>(collection, query, opts);
    return page.results;
  }

  public async collectionQueryPage<T = any>(
    collection: string,
    query: Record<string, any>,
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
    indexSpec: Record<string, any>,
    opts?: HttpOperationOptions,
  ): Promise<Record<string, any>> {
    const res = await this.requestJson<{ index: Record<string, any> }>(
      "/v1/rpc",
      "POST",
      { op: "index_create_ex", collection, index_spec: indexSpec },
      true,
      opts,
    );
    return res.index;
  }

  public async collectionSchemaSet(
    collection: string,
    schema: Record<string, any> | null,
    opts?: HttpOperationOptions,
  ): Promise<void> {
    await this.requestJson("/v1/rpc", "POST", { op: "schema_set", collection, schema }, true, opts);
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
      analyzedIndexes: Number(
        raw.analyzedIndexes ?? raw.analyzed_indexes ?? 0,
      ),
      estimatedDocCount: Number(
        raw.estimatedDocCount ?? raw.estimated_doc_count ?? 0,
      ),
    };
  }
}

export default LunaDBHttpClient;
