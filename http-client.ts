/**
 * Lightweight pure-ESM HTTP/2 Edge client for LunaDB v2.0.
 * Zero Node.js built-in imports (no node:tls, node:net, node:fs, node:buffer):
 * 100% compatible with Cloudflare Workers, Vercel Edge, Deno Deploy, Bun, browsers, and Node 20+.
 */

export interface LunaDBHttpClientOptions {
  /** Base URL of the LunaDB HTTP/2 Edge gateway (e.g. "https://db.example.com:8443"). */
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
  /** Custom fetch implementation (defaults to globalThis.fetch). */
  fetch?: typeof globalThis.fetch;
}

export interface HttpOperationOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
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

export class LunaDBHttpError extends Error {
  public readonly httpStatus: number;
  public readonly code: string;
  public readonly retryable: boolean;

  constructor(httpStatus: number, code: string, message: string, retryable = false) {
    super(`${code} (HTTP ${httpStatus}): ${message}`);
    this.name = "LunaDBHttpError";
    this.httpStatus = httpStatus;
    this.code = code;
    this.retryable = retryable;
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

export class LunaDBHttpClient {
  private readonly baseUrl: string;
  private readonly username?: string;
  private readonly password?: string;
  private readonly tokenTtlSeconds: number;
  private readonly defaultTimeoutMs: number;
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
    method: "GET" | "POST",
    body?: Record<string, any>,
    requireAuth: boolean = true,
    opts?: HttpOperationOptions,
  ): Promise<T> {
    const headers: Record<string, string> = {
      Accept: "application/json",
    };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    if (requireAuth) {
      headers["Authorization"] = this.buildAuthHeader();
    }

    const timeoutMs = opts?.timeoutMs ?? this.defaultTimeoutMs;
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | null = null;
    const onExtAbort = () => ac.abort(opts?.signal?.reason);

    if (opts?.signal) {
      if (opts.signal.aborted) {
        ac.abort(opts.signal.reason);
      } else {
        opts.signal.addEventListener("abort", onExtAbort, { once: true });
      }
    }
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        ac.abort(new LunaDBHttpError(504, "ERR_TIMEOUT", `HTTP request timed out after ${timeoutMs}ms`, true));
      }, timeoutMs);
    }

    try {
      const resp = await this.fetchImpl(`${this.baseUrl}${path}`, {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: ac.signal,
      });

      const parsed = (await resp.json().catch(() => ({}))) as Record<string, any>;
      if (!resp.ok || parsed.ok === false) {
        throw new LunaDBHttpError(
          resp.status,
          typeof parsed.code === "string" ? parsed.code : "ERR_HTTP",
          typeof parsed.error === "string" ? parsed.error : resp.statusText,
          Boolean(parsed.retryable),
        );
      }
      return parsed as T;
    } finally {
      if (timer) clearTimeout(timer);
      if (opts?.signal) {
        opts.signal.removeEventListener("abort", onExtAbort);
      }
    }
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

  public async health(opts?: HttpOperationOptions): Promise<{ status: string; version: string; role: string }> {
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
    patch: Record<string, any>,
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
  ): Promise<{ analyzed_indexes: number }> {
    return this.requestJson("/v1/rpc", "POST", { op: "analyze", collection }, true, opts);
  }
}

export default LunaDBHttpClient;
