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
export declare class LunaDBHttpError extends Error {
    readonly httpStatus: number;
    readonly code: string;
    readonly retryable: boolean;
    constructor(httpStatus: number, code: string, message: string, retryable?: boolean);
}
export declare class LunaDBHttpClient {
    private readonly baseUrl;
    private readonly username?;
    private readonly password?;
    private readonly tokenTtlSeconds;
    private readonly defaultTimeoutMs;
    private readonly fetchImpl;
    private bearerToken;
    constructor(options: LunaDBHttpClientOptions);
    get token(): string | null;
    setToken(token: string | null): void;
    private buildAuthHeader;
    private requestJson;
    /** Exchanges username/password for a fast HMAC-SHA256 Bearer session token and stores it on this client. */
    authenticate(ttlSeconds?: number, opts?: HttpOperationOptions): Promise<HttpTokenResult>;
    health(opts?: HttpOperationOptions): Promise<{
        status: string;
        version: string;
        role: string;
    }>;
    collectionList(opts?: HttpOperationOptions): Promise<string[]>;
    collectionCreate(collection: string, opts?: HttpOperationOptions): Promise<void>;
    collectionDelete(collection: string, opts?: HttpOperationOptions): Promise<void>;
    collectionItemGet<T = any>(collection: string, key: string, opts?: HttpOperationOptions): Promise<HttpGetResult<T>>;
    collectionItemSet<T = any>(collection: string, doc: T, key?: string, opts?: HttpOperationOptions): Promise<T>;
    collectionItemUpdate<T = any>(collection: string, key: string, patch: Record<string, any>, opts?: HttpOperationOptions): Promise<T>;
    collectionItemDelete(collection: string, key: string, opts?: HttpOperationOptions): Promise<void>;
    collectionQuery<T = any>(collection: string, query: Record<string, any>, opts?: HttpOperationOptions): Promise<T>;
    collectionQueryPage<T = any>(collection: string, query: Record<string, any>, opts?: HttpOperationOptions): Promise<HttpQueryPageResult<T>>;
    collectionIndexCreateEx(collection: string, indexSpec: Record<string, any>, opts?: HttpOperationOptions): Promise<Record<string, any>>;
    collectionSchemaSet(collection: string, schema: Record<string, any> | null, opts?: HttpOperationOptions): Promise<void>;
    collectionAnalyze(collection: string, opts?: HttpOperationOptions): Promise<{
        analyzed_indexes: number;
    }>;
}
export default LunaDBHttpClient;
