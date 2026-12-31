/**
 * Lightweight pure-ESM HTTP/2 Edge client for LunaDB v3.3.0.
 * Zero Node.js built-in imports (no node:tls, node:net, node:fs, node:buffer):
 * 100% compatible with Cloudflare Workers, Vercel Edge, Deno Deploy, Bun, browsers, and Node 20+.
 */
export declare const ERR_MVCC_CONFLICT = "ERR_MVCC_CONFLICT";
export declare const ERR_UNIQUE_VIOLATION = "ERR_UNIQUE_VIOLATION";
export declare const ERR_SCHEMA_VIOLATION = "ERR_SCHEMA_VIOLATION";
export declare const ERR_TIMEOUT = "ERR_TIMEOUT";
export declare const ERR_RESOURCE_EXHAUSTED = "ERR_RESOURCE_EXHAUSTED";
export declare const ERR_READ_ONLY_REPLICA = "ERR_READ_ONLY_REPLICA";
export declare const ERR_DISK_FULL = "ERR_DISK_FULL";
export declare const ERR_KEY_EXISTS = "ERR_KEY_EXISTS";
export declare const ERR_READ_ONLY_TX = "ERR_READ_ONLY_TX";
export declare const ERR_BAD_COMMAND = "ERR_BAD_COMMAND";
export declare const ERR_NOT_FOUND = "ERR_NOT_FOUND";
export declare const ERR_AUTH_INVALID = "ERR_AUTH_INVALID";
export declare const ERR_QUOTA_EXCEEDED = "ERR_QUOTA_EXCEEDED";
export declare const ERR_RATE_LIMITED = "ERR_RATE_LIMITED";
export declare const ERR_TENANT_SUSPENDED = "ERR_TENANT_SUSPENDED";
export declare const ERR_ENDPOINT_WAKING = "ERR_ENDPOINT_WAKING";
export declare const ERR_FENCED_PRIMARY = "ERR_FENCED_PRIMARY";
export declare const ERR_SYNC_QUORUM_UNAVAILABLE = "ERR_SYNC_QUORUM_UNAVAILABLE";
export declare const ERR_INVALID_UPDATE_OP = "ERR_INVALID_UPDATE_OP";
export declare const ERR_INVALID_UPDATE_PATH = "ERR_INVALID_UPDATE_PATH";
export declare const ERR_TYPE_MISMATCH = "ERR_TYPE_MISMATCH";
export declare const ERR_NUMERIC_OVERFLOW = "ERR_NUMERIC_OVERFLOW";
export declare const ERR_IMMUTABLE_FIELD = "ERR_IMMUTABLE_FIELD";
export declare const ERR_RESUME_TOKEN_EXPIRED = "ERR_RESUME_TOKEN_EXPIRED";
export declare const ERR_REPLICA_LAG_EXCEEDED = "ERR_REPLICA_LAG_EXCEEDED";
export type HttpReadPreference = "primary" | "secondaryPreferred";
export type HttpChangeOperationType = "insert" | "update" | "delete" | "collection_drop";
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
export declare const MAX_DELETE_KEYS_COUNT = 65000;
export interface LunaDBEdgeChangeStream<T = any> extends AsyncIterable<HttpChangeEvent<T>> {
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
    fields: Array<{
        field: string;
        direction?: "asc" | "desc";
    }>;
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
    order_by?: Array<{
        field: string;
        direction: "asc" | "desc";
    }>;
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
    order_by?: Array<{
        field: string;
        direction: "asc" | "desc";
    }>;
    limit?: number;
    offset?: number;
    min_lsn?: number;
    read_preference?: HttpReadPreference;
}
export interface HttpQuery {
    filter?: Record<string, any>;
    search?: HttpTextSearchClause;
    vector_search?: HttpVectorSearchClause;
    order_by?: Array<{
        field: string;
        direction: "asc" | "desc";
    }>;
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
    results: Array<{
        _id: string;
        doc: T;
    }>;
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
    $push?: Record<string, any | {
        $each: any[];
        $slice?: number;
    }>;
    $addToSet?: Record<string, any | {
        $each: any[];
    }>;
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
export declare class LunaDBHttpError extends Error {
    readonly httpStatus: number;
    readonly code: string;
    readonly retryable: boolean;
    readonly details?: Record<string, any>;
    constructor(httpStatus: number, code: string, message: string, retryable?: boolean, details?: Record<string, any>);
    isQuotaExceeded(): boolean;
    isRateLimited(): boolean;
    isTenantSuspended(): boolean;
    isEndpointWaking(): boolean;
    isFencedPrimary(): boolean;
    isSyncQuorumUnavailable(): boolean;
    isMVCCConflict(): boolean;
    isUniqueViolation(): boolean;
    isReplicaLagExceeded(): boolean;
}
export declare class LunaDBHttpClient {
    private readonly baseUrl;
    private readonly username?;
    private readonly password?;
    private readonly tokenTtlSeconds;
    private readonly defaultTimeoutMs;
    private readonly defaultMaxWakeRetries;
    private readonly fetchImpl;
    private readonly endpoint?;
    private readonly useBigInt64;
    private bearerToken;
    private defaultReadPreference;
    private lastSeenWriteLsn;
    constructor(options: LunaDBHttpClientOptions);
    sessionLsn(): number;
    observeLsn(lsn: number): void;
    get readPreference(): HttpReadPreference;
    setReadPreference(pref: HttpReadPreference): void;
    get token(): string | null;
    setToken(token: string | null): void;
    private buildAuthHeader;
    private requestJson;
    /** Exchanges username/password for a fast HMAC-SHA256 Bearer session token and stores it on this client. */
    authenticate(ttlSeconds?: number, opts?: HttpOperationOptions): Promise<HttpTokenResult>;
    rpc<T = any>(payload: Record<string, any>, opts?: HttpOperationOptions): Promise<T>;
    health(opts?: HttpOperationOptions): Promise<{
        status: string;
        version: string;
        role: string;
        cluster_id?: string;
        term?: number;
    }>;
    collectionList(opts?: HttpOperationOptions): Promise<string[]>;
    collectionCreate(collection: string, opts?: HttpOperationOptions): Promise<void>;
    collectionDelete(collection: string, opts?: HttpOperationOptions): Promise<void>;
    collectionItemGet<T = any>(collection: string, key: string, opts?: HttpOperationOptions): Promise<HttpGetResult<T>>;
    collectionItemGetMany<T = any>(collection: string, keys: string[], opts?: HttpOperationOptions): Promise<HttpMGetResult<T>>;
    rollupCreate(collection: string, spec: HttpRollupSpec, opts?: HttpOperationOptions): Promise<HttpRollupSpec>;
    rollupList(collection: string, opts?: HttpOperationOptions): Promise<HttpRollupSpec[]>;
    rollupDelete(collection: string, rollupName: string, opts?: HttpOperationOptions): Promise<void>;
    rollupQuery<T = Record<string, any>>(collection: string, rollupName: string, req?: HttpRollupQueryRequest, opts?: HttpOperationOptions): Promise<T[]>;
    collectionItemSet<T = any>(collection: string, doc: T, key?: string, opts?: HttpOperationOptions): Promise<T>;
    collectionItemUpdate<T = any>(collection: string, key: string, patch: HttpAtomicUpdateOperators<T> | Record<string, any>, opts?: HttpOperationOptions): Promise<T>;
    collectionItemSetMany<T extends Record<string, any> = any>(collection: string, docs: T[], opts?: HttpOperationOptions): Promise<HttpMutationResult>;
    collectionItemUpdateMany<T = any>(collection: string, items: Array<{
        _id: string;
        patch: Partial<T> | Record<string, any>;
    }>, opts?: HttpOperationOptions): Promise<HttpMutationResult>;
    collectionItemMutate<T = any>(collection: string, key: string, update: HttpAtomicUpdateOperators<T> | Record<string, any>, opts?: HttpMutateOptions): Promise<HttpMutateResult<T>>;
    collectionItemDelete(collection: string, key: string, opts?: HttpOperationOptions): Promise<void>;
    collectionItemDeleteMany(collection: string, keys: string[], opts?: HttpOperationOptions): Promise<HttpMutationResult>;
    collectionUpdateWhere<T = any>(collection: string, query: HttpQuery | Record<string, any>, patch: Partial<T> | Record<string, any>, opts?: HttpOperationOptions): Promise<HttpMutationResult>;
    collectionDeleteWhere(collection: string, query: HttpQuery | Record<string, any>, opts?: HttpOperationOptions): Promise<HttpMutationResult>;
    collectionQuery<T = any>(collection: string, query: HttpQuery | Record<string, any>, opts?: HttpOperationOptions): Promise<T>;
    collectionQueryPage<T = any>(collection: string, query: HttpQuery | Record<string, any>, opts?: HttpOperationOptions): Promise<HttpQueryPageResult<T>>;
    collectionIndexCreateEx(collection: string, indexSpec: HttpIndexSpec | Record<string, any>, opts?: HttpOperationOptions): Promise<HttpIndexSpec & Record<string, any>>;
    collectionIndexList(collection: string, opts?: HttpOperationOptions): Promise<HttpIndexListResult>;
    collectionIndexDelete(collection: string, field: string, opts?: HttpOperationOptions): Promise<void>;
    collectionSchemaSet(collection: string, schema: Record<string, any> | null, opts?: HttpOperationOptions): Promise<void>;
    collectionSchemaGet(collection: string, opts?: HttpOperationOptions): Promise<HttpCollectionSchema | null>;
    collectionAnalyze(collection: string, opts?: HttpOperationOptions): Promise<HttpAnalyzeResult>;
    /**
     * Opens a real-time Edge HTTP/2 Change Stream (`/v1/watch` via SSE or NDJSON) using 100% pure
     * WHATWG Web Streams (`ReadableStream<HttpChangeEvent<T>>`) + `AsyncIterable` with zero `node:*` imports.
     */
    watch<T = any>(opts?: HttpWatchOptions): LunaDBEdgeChangeStream<T>;
}
export default LunaDBHttpClient;
