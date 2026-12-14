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
export class LunaDBHttpError extends Error {
    httpStatus;
    code;
    retryable;
    details;
    constructor(httpStatus, code, message, retryable = false, details) {
        super(`${code} (HTTP ${httpStatus}): ${message}`);
        this.name = "LunaDBHttpError";
        this.httpStatus = httpStatus;
        this.code = code;
        this.retryable = retryable;
        this.details = details;
    }
    isQuotaExceeded() {
        return this.code === ERR_QUOTA_EXCEEDED;
    }
    isRateLimited() {
        return this.code === ERR_RATE_LIMITED;
    }
    isTenantSuspended() {
        return this.code === ERR_TENANT_SUSPENDED;
    }
    isEndpointWaking() {
        return this.code === ERR_ENDPOINT_WAKING;
    }
    isFencedPrimary() {
        return this.code === ERR_FENCED_PRIMARY;
    }
    isMVCCConflict() {
        return this.code === ERR_MVCC_CONFLICT;
    }
    isUniqueViolation() {
        return this.code === ERR_UNIQUE_VIOLATION;
    }
}
function encodeBase64Utf8(str) {
    const bytes = new TextEncoder().encode(str);
    let bin = "";
    for (let i = 0; i < bytes.length; i++) {
        bin += String.fromCharCode(bytes[i]);
    }
    return btoa(bin);
}
function createHttpAbortError(signal) {
    if (signal.reason instanceof Error) {
        return signal.reason;
    }
    const err = new Error(typeof signal.reason === "string" ? signal.reason : "Operation was aborted");
    err.name = "AbortError";
    return err;
}
async function sleepWakeBackoff(attempt, maxDelayMs, signal) {
    if (signal?.aborted) {
        throw createHttpAbortError(signal);
    }
    const base = 150 * (1 << Math.min(attempt, 4));
    const jitter = Math.floor(Math.random() * 50);
    const waitMs = Math.max(10, Math.min(base + jitter, maxDelayMs));
    await new Promise((resolve, reject) => {
        const onAbort = () => {
            clearTimeout(timer);
            reject(createHttpAbortError(signal));
        };
        const timer = setTimeout(() => {
            if (signal)
                signal.removeEventListener("abort", onAbort);
            resolve();
        }, waitMs);
        if (signal) {
            signal.addEventListener("abort", onAbort, { once: true });
        }
    });
}
export class LunaDBHttpClient {
    baseUrl;
    username;
    password;
    tokenTtlSeconds;
    defaultTimeoutMs;
    defaultMaxWakeRetries;
    fetchImpl;
    bearerToken;
    constructor(options) {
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
    get token() {
        return this.bearerToken;
    }
    setToken(token) {
        this.bearerToken = token;
    }
    buildAuthHeader() {
        if (this.bearerToken) {
            return `Bearer ${this.bearerToken}`;
        }
        if (this.username && this.password) {
            return `Basic ${encodeBase64Utf8(`${this.username}:${this.password}`)}`;
        }
        throw new LunaDBHttpError(401, "ERR_AUTH_MISSING", "No token or username/password configured");
    }
    async requestJson(path, method, body, requireAuth = true, opts) {
        const totalBudgetMs = opts?.timeoutMs ?? this.defaultTimeoutMs;
        const deadlineMs = totalBudgetMs > 0 ? Date.now() + totalBudgetMs : 0;
        const maxWakeRetries = Math.max(0, Math.floor(opts?.maxWakeRetries ?? this.defaultMaxWakeRetries));
        const serializedBody = body !== undefined ? JSON.stringify(body) : undefined;
        let reauthed = false;
        for (let attempt = 0; attempt <= maxWakeRetries; attempt++) {
            if (opts?.signal?.aborted) {
                throw createHttpAbortError(opts.signal);
            }
            const headers = {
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
                    throw new LunaDBHttpError(504, ERR_TIMEOUT, `HTTP request timed out after ${totalBudgetMs}ms`, true);
                }
            }
            const ac = new AbortController();
            let timer = null;
            const onExtAbort = () => ac.abort(opts?.signal?.reason);
            if (opts?.signal) {
                opts.signal.addEventListener("abort", onExtAbort, { once: true });
            }
            if (attemptTimeoutMs > 0) {
                timer = setTimeout(() => {
                    ac.abort(new LunaDBHttpError(504, ERR_TIMEOUT, `HTTP request timed out after ${totalBudgetMs}ms`, true));
                }, attemptTimeoutMs);
            }
            try {
                const resp = await this.fetchImpl(`${this.baseUrl}${path}`, {
                    method,
                    headers,
                    body: serializedBody,
                    signal: ac.signal,
                });
                const parsed = (await resp.json().catch(() => ({})));
                if (!resp.ok || parsed.ok === false) {
                    const httpErr = new LunaDBHttpError(resp.status, typeof parsed.code === "string" ? parsed.code : "ERR_HTTP", typeof parsed.error === "string" ? parsed.error : resp.statusText, Boolean(parsed.retryable), parsed.details && typeof parsed.details === "object" ? parsed.details : undefined);
                    if (requireAuth &&
                        usedBearer &&
                        !reauthed &&
                        resp.status === 401 &&
                        httpErr.code === ERR_AUTH_INVALID &&
                        Boolean(this.username && this.password)) {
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
                return parsed;
            }
            finally {
                if (timer)
                    clearTimeout(timer);
                if (opts?.signal) {
                    opts.signal.removeEventListener("abort", onExtAbort);
                }
            }
        }
        throw new LunaDBHttpError(503, ERR_ENDPOINT_WAKING, "Endpoint is still waking up", true);
    }
    /** Exchanges username/password for a fast HMAC-SHA256 Bearer session token and stores it on this client. */
    async authenticate(ttlSeconds = this.tokenTtlSeconds, opts) {
        if (!this.username || !this.password) {
            throw new LunaDBHttpError(400, "ERR_AUTH_MISSING", "username and password are required for authenticate()");
        }
        const res = await this.requestJson("/v1/auth/token", "POST", { username: this.username, password: this.password, ttl_seconds: ttlSeconds }, false, opts);
        this.bearerToken = res.token;
        return {
            token: res.token,
            username: res.username,
            expiresAt: res.expires_at,
        };
    }
    async health(opts) {
        return this.requestJson("/v1/health", "GET", undefined, false, opts);
    }
    async collectionList(opts) {
        const res = await this.requestJson("/v1/rpc", "POST", { op: "collection_list" }, true, opts);
        return res.collections ?? [];
    }
    async collectionCreate(collection, opts) {
        await this.requestJson("/v1/rpc", "POST", { op: "collection_create", collection }, true, opts);
    }
    async collectionDelete(collection, opts) {
        await this.requestJson("/v1/rpc", "POST", { op: "collection_delete", collection }, true, opts);
    }
    async collectionItemGet(collection, key, opts) {
        const res = await this.requestJson("/v1/rpc", "POST", { op: "get", collection, key }, true, opts);
        return { found: Boolean(res.found), value: res.found ? (res.value ?? null) : null };
    }
    async collectionItemSet(collection, doc, key = "", opts) {
        const res = await this.requestJson("/v1/rpc", "POST", { op: "set", collection, key, doc }, true, opts);
        return res.value;
    }
    async collectionItemUpdate(collection, key, patch, opts) {
        const res = await this.requestJson("/v1/rpc", "POST", { op: "update", collection, key, patch }, true, opts);
        return res.value;
    }
    async collectionItemMutate(collection, key, update, opts) {
        const body = { update };
        if (opts?.condition)
            body.condition = opts.condition;
        if (opts?.upsert)
            body.upsert = true;
        if (opts?.returnDocument)
            body.return_document = opts.returnDocument;
        const basePath = `/v1/collections/${encodeURIComponent(collection)}/documents`;
        const path = key ? `${basePath}/${encodeURIComponent(key)}` : basePath;
        const res = await this.requestJson(path, "PATCH", body, true, opts);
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
    async collectionItemDelete(collection, key, opts) {
        await this.requestJson("/v1/rpc", "POST", { op: "delete", collection, key }, true, opts);
    }
    async collectionQuery(collection, query, opts) {
        const page = await this.collectionQueryPage(collection, query, opts);
        return page.results;
    }
    async collectionQueryPage(collection, query, opts) {
        const res = await this.requestJson("/v1/query", "POST", { collection, query }, true, opts);
        return {
            results: (res.results ?? []),
            nextCursor: typeof res.next_cursor === "string" && res.next_cursor.length > 0 ? res.next_cursor : null,
        };
    }
    async collectionIndexCreateEx(collection, indexSpec, opts) {
        const res = await this.requestJson("/v1/rpc", "POST", { op: "index_create_ex", collection, index_spec: indexSpec }, true, opts);
        return res.index;
    }
    async collectionSchemaSet(collection, schema, opts) {
        await this.requestJson("/v1/rpc", "POST", { op: "schema_set", collection, schema }, true, opts);
    }
    async collectionAnalyze(collection, opts) {
        const raw = await this.requestJson("/v1/rpc", "POST", { op: "analyze", collection }, true, opts);
        return {
            collection: typeof raw.collection === "string" && raw.collection.length > 0
                ? raw.collection
                : collection,
            analyzedIndexes: Number(raw.analyzedIndexes ?? raw.analyzed_indexes ?? 0),
            estimatedDocCount: Number(raw.estimatedDocCount ?? raw.estimated_doc_count ?? 0),
        };
    }
}
export default LunaDBHttpClient;
