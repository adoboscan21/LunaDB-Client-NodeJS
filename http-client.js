/**
 * Lightweight pure-ESM HTTP/2 Edge client for LunaDB v2.0.
 * Zero Node.js built-in imports (no node:tls, node:net, node:fs, node:buffer):
 * 100% compatible with Cloudflare Workers, Vercel Edge, Deno Deploy, Bun, browsers, and Node 20+.
 */
export class LunaDBHttpError extends Error {
    httpStatus;
    code;
    retryable;
    constructor(httpStatus, code, message, retryable = false) {
        super(`${code} (HTTP ${httpStatus}): ${message}`);
        this.name = "LunaDBHttpError";
        this.httpStatus = httpStatus;
        this.code = code;
        this.retryable = retryable;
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
export class LunaDBHttpClient {
    baseUrl;
    username;
    password;
    tokenTtlSeconds;
    defaultTimeoutMs;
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
        const headers = {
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
        let timer = null;
        const onExtAbort = () => ac.abort(opts?.signal?.reason);
        if (opts?.signal) {
            if (opts.signal.aborted) {
                ac.abort(opts.signal.reason);
            }
            else {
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
            const parsed = (await resp.json().catch(() => ({})));
            if (!resp.ok || parsed.ok === false) {
                throw new LunaDBHttpError(resp.status, typeof parsed.code === "string" ? parsed.code : "ERR_HTTP", typeof parsed.error === "string" ? parsed.error : resp.statusText, Boolean(parsed.retryable));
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
        return this.requestJson("/v1/rpc", "POST", { op: "analyze", collection }, true, opts);
    }
}
export default LunaDBHttpClient;
