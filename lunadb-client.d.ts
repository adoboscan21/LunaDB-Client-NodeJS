import tls from "node:tls";
import { Buffer } from "node:buffer";
import { Binary, Double, Int32, Long, Timestamp, type DeserializeOptions, type SerializeOptions } from "bson";
export { Binary, Double, Int32, Long, Timestamp };
export type { DeserializeOptions, SerializeOptions };
export declare const STATUS_OK = 1;
export declare const STATUS_NOT_FOUND = 2;
export declare const STATUS_ERROR = 3;
export declare const STATUS_BAD_COMMAND = 4;
export declare const STATUS_UNAUTHORIZED = 5;
export declare const STATUS_BAD_REQUEST = 6;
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
export type ReadPreference = "primary" | "secondaryPreferred";
export type ChangeOperationType = "insert" | "update" | "delete" | "collection_drop";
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
export declare const DEFAULT_PORT = 5876;
export declare const MAX_AUTH_FIELD_LEN = 1024;
export declare const MAX_TOKEN_FIELD_LEN = 4096;
export declare const MAX_BCRYPT_PASSWORD_BYTES = 72;
export declare const MAX_STRING_LEN: number;
export declare const MAX_BYTES_LEN: number;
export declare const MAX_DELETE_KEYS_COUNT = 100000;
export declare const MAX_MGET_KEYS = 10000;
export declare const MAX_TOTAL_PAYLOAD_LEN: number;
export declare function getStatusString(status: number): string;
/** Logical error returned by the LunaDB server (status != OK), enriched with v2 structured error metadata when available. */
export declare class LunaDBError extends Error {
    readonly statusCode: number;
    readonly status: string;
    readonly serverMessage: string;
    readonly code?: string;
    readonly retryable: boolean;
    readonly details?: Record<string, any>;
    constructor(statusCode: number, message: string, structured?: {
        code?: string;
        retryable?: boolean;
        details?: Record<string, any>;
    });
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
/** Network, socket, TLS, or closed-client/transaction transport error. */
export declare class LunaDBConnectionError extends Error {
    constructor(message: string, options?: ErrorOptions);
}
/** Timeout error during connection handshake, pool acquisition, or request I/O. */
export declare class LunaDBTimeoutError extends Error {
    constructor(message: string);
}
/** Wire framing or protocol limit violation error. */
export declare class LunaDBProtocolError extends Error {
    constructor(message: string);
}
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
    $push?: Record<string, any | {
        $each: any[];
        $slice?: number;
    }>;
    $addToSet?: Record<string, any | {
        $each: any[];
    }>;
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
/**
 * Parses a `lunadb://` or `lunadbs://` connection URI into `LunaDBClientOptions`.
 * Both schemes strictly enforce TLS 1.2+. Credentials and tokens are always redacted on errors.
 */
export declare function parseLunaDBURI(raw: string): LunaDBClientOptions;
declare class LunaDBConnection {
    socket: tls.TLSSocket | null;
    isClosed: boolean;
    authenticatedUser: string | null;
    negotiatedServerInfo: ServerInfo | null;
    lastUsedAt: number;
    private readonly rx;
    private activeRequest;
    private readonly sendQueue;
    private onCloseCallback;
    private connectAbort;
    private pendingWatchUpgrade;
    private watchSubFrameHandler;
    armWatchUpgrade(onAck: (data: Buffer) => void, onSubFrame: (kind: number, payload: Buffer) => void): void;
    connect(tlsOptions: tls.ConnectionOptions, username: string, password: string, connectTimeoutMs: number, onClosed: () => void, opts?: OperationOptions, v2Opts?: {
        token?: string;
        database?: string;
    }): Promise<void>;
    private handleClosed;
    private clearRequestHooks;
    private failAllPending;
    private tryProcessResponse;
    private readonly onSocketWriteDone;
    private dispatchActiveRequest;
    private pumpNext;
    sendFrame(frame: Buffer, opts?: {
        timeoutMs?: number;
        signal?: AbortSignal;
    }): Promise<CommandResponse>;
    close(reason?: Error): void;
}
export declare class Tx {
    private readonly client;
    private readonly conn;
    private closed;
    readonly id: string;
    constructor(client: LunaDBClient, conn: LunaDBConnection, txId: string);
    private abortLocal;
    private execute;
    /** Retrieves an item inside the transaction (Read-Your-Own-Writes). */
    collectionItemGet<T = any>(col: string, key: string, opts?: OperationOptions): Promise<GetResult<T>>;
    /** Batch-fetches multiple items within the transaction (Read-Your-Own-Writes). */
    collectionItemGetMany<T = any>(col: string, keys: string[], opts?: OperationOptions): Promise<MGetResult<T>>;
    collectionItemSet<T = any>(col: string, value: T, key?: string, opts?: OperationOptions): Promise<MutationResult<T>>;
    collectionItemSetMany<T extends Record<string, any> = any>(col: string, items: T[], opts?: OperationOptions): Promise<MutationResult>;
    collectionItemUpdate<T = any>(col: string, key: string, patch: Partial<T> | AtomicUpdateOperators<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult<T>>;
    collectionItemMutate<T = any>(col: string, key: string, update: AtomicUpdateOperators<T> | Partial<T> | Record<string, any>, opts?: MutateOptions): Promise<MutateResult<T>>;
    collectionItemUpdateMany<T = any>(col: string, items: Array<{
        _id: string;
        patch: Partial<T> | Record<string, any>;
    }>, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDelete(col: string, key: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDeleteMany(col: string, keys: string[], opts?: OperationOptions): Promise<MutationResult>;
    collectionQuery<T = any>(col: string, query: Query, opts?: OperationOptions): Promise<T>;
    /** Executes a structured query inside the transaction (Read-Your-Own-Writes). */
    collectionQueryPage<T = any>(col: string, query: Query, opts?: OperationOptions): Promise<QueryPageResult<T>>;
    collectionUpdateWhere<T = any>(col: string, query: Query, patch: Partial<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult>;
    collectionDeleteWhere(col: string, query: Query, opts?: OperationOptions): Promise<MutationResult>;
    rollback(opts?: OperationOptions): Promise<MutationResult>;
    commit(opts?: OperationOptions): Promise<MutationResult>;
}
export declare class LunaDBClient {
    private readonly host;
    private readonly port;
    private readonly targetDatabase;
    private readonly username;
    private password;
    private token;
    private readonly serverCertPath;
    private readonly inlineCA?;
    private readonly servername?;
    private readonly rejectUnauthorized;
    private readonly poolSize;
    private readonly maxIdleTimeMs;
    private readonly wakeRetryAttempts;
    private readonly connectTimeoutMs;
    readonly defaultRequestTimeoutMs: number;
    private readonly acquireTimeoutMs;
    private readonly bsonSerializeOptions;
    private readonly bsonDeserializeOptions;
    private cachedCA;
    private closed;
    private authenticated;
    private authedUser;
    private negotiatedServerInfo;
    private defaultReadPreference;
    private lastSeenWriteLsn;
    private readonly allConnections;
    private readonly inFlightDials;
    private readonly activeWatchers;
    private readonly idlePool;
    private readonly inUse;
    private readonly waiters;
    /** Creates a client from a `LunaDBClientOptions` object or a `lunadb://` / `lunadbs://` connection URI. */
    constructor(optionsOrUri: LunaDBClientOptions | string);
    /** Creates a `LunaDBClient` from a `lunadb://` or `lunadbs://` connection URI with optional overrides. */
    static fromURI(uri: string, overrides?: Partial<LunaDBClientOptions>): LunaDBClient;
    get database(): string;
    sessionLsn(): number;
    observeLsn(lsn: number): void;
    get readPreference(): ReadPreference;
    setReadPreference(pref: ReadPreference): void;
    get isAuthenticatedSession(): boolean;
    get authenticatedUser(): string | null;
    get serverInfo(): ServerInfo | null;
    markUnauthenticated(): void;
    /** @internal */
    serializeBSON(doc: Record<string, any>): Uint8Array;
    /** @internal */
    deserializeBSON<T = any>(buf: Buffer): T;
    private validateCredentials;
    private buildTLSOptions;
    connect(opts?: OperationOptions): Promise<void>;
    close(): void;
    private clearWaiterHooks;
    private settleWaiterResolve;
    private settleWaiterReject;
    private isIdleExpired;
    private dialFreshConnection;
    private onSocketClosed;
    private drainWaiters;
    private acquire;
    private acquireWithState;
    /** @internal Returns a healthy connection to the pool (idempotent per borrow). */
    release(conn: LunaDBConnection): void;
    /** @internal Closes and removes a broken connection from the pool and wakes waiters. */
    discardConnection(conn: LunaDBConnection): void;
    /** @internal */
    evictIdleUpTo(cutoffMs: number): void;
    private execute;
    begin(opts?: BeginOptions): Promise<Tx>;
    /**
     * Runs `fn` inside an MVCC Snapshot Isolation transaction with automatic commit, rollback on error,
     * and exponential jittered retry on `ERR_MVCC_CONFLICT`.
     */
    runInTx<T>(fn: (tx: Tx) => Promise<T>, opts?: RunInTxOptions): Promise<T>;
    collectionCreate(col: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionDelete(col: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionList(opts?: OperationOptions): Promise<string[]>;
    collectionIndexCreate(col: string, field: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionIndexDelete(col: string, field: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionIndexList(col: string, opts?: OperationOptions): Promise<string[] & {
        specs?: IndexSpec[];
    }>;
    collectionItemSet<T = any>(col: string, value: T, key?: string, opts?: OperationOptions): Promise<T>;
    collectionItemSetMany<T extends Record<string, any> = any>(col: string, items: T[], opts?: OperationOptions): Promise<MutationResult>;
    collectionItemUpdate<T = any>(col: string, key: string, patch: Partial<T> | AtomicUpdateOperators<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult<T>>;
    collectionItemMutate<T = any>(col: string, key: string, update: AtomicUpdateOperators<T> | Partial<T> | Record<string, any>, opts?: MutateOptions): Promise<MutateResult<T>>;
    collectionItemUpdateMany<T = any>(col: string, items: Array<{
        _id: string;
        patch: Partial<T> | Record<string, any>;
    }>, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemGet<T = any>(col: string, key: string, opts?: OperationOptions): Promise<GetResult<T>>;
    /** Batch-fetches up to MAX_MGET_KEYS documents over a single server snapshot. */
    collectionItemGetMany<T = any>(col: string, keys: string[], opts?: OperationOptions): Promise<MGetResult<T>>;
    /** Deletes a rollup and any owned MIN/MAX support indexes (CMD_ROLLUP_DELETE = 43). */
    rollupDelete(col: string, rollupName: string, opts?: OperationOptions): Promise<MutationResult>;
    /** Creates a synchronous ACID incremental rollup (CMD_ROLLUP_CREATE = 41). */
    rollupCreate(col: string, spec: RollupSpec, opts?: OperationOptions): Promise<RollupSpec>;
    /** Lists all rollups defined on a collection (CMD_ROLLUP_LIST = 42). */
    rollupList(col: string, opts?: OperationOptions): Promise<RollupSpec[]>;
    /** Queries a materialized rollup (CMD_ROLLUP_QUERY = 44). */
    rollupQuery<T = Record<string, any>>(col: string, rollupName: string, req?: RollupQueryRequest, opts?: OperationOptions): Promise<T[]>;
    collectionItemDelete(col: string, key: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDeleteMany(col: string, keys: string[], opts?: OperationOptions): Promise<MutationResult>;
    /** Streams all documents in a collection (root only). */
    collectionItemList<T = any>(col: string, opts?: OperationOptions): Promise<T[]>;
    collectionQuery<T = any>(col: string, query: Query, opts?: OperationOptions): Promise<T>;
    /** Executes a query and returns both decoded results and optional keyset pagination nextCursor. */
    collectionQueryPage<T = any>(col: string, query: Query, opts?: OperationOptions): Promise<QueryPageResult<T>>;
    collectionUpdateWhere<T = any>(col: string, query: Query, patch: Partial<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult>;
    collectionDeleteWhere(col: string, query: Query, opts?: OperationOptions): Promise<MutationResult>;
    /** Rotates targetUsername's password (root only). */
    changeUserPassword(targetUsername: string, newPassword: string, opts?: OperationOptions): Promise<MutationResult>;
    /** Creates a new RBAC user (requires root or explicit "_system": "write"). */
    userCreate(username: string, password: string, permissions: PermissionsMap, opts?: OperationOptions): Promise<MutationResult>;
    /** Replaces a non-root user's RBAC permissions map. */
    userUpdate(username: string, permissions: PermissionsMap, opts?: OperationOptions): Promise<MutationResult>;
    /** Deletes a non-root user and immediately invalidates their active sessions. */
    userDelete(username: string, opts?: OperationOptions): Promise<MutationResult>;
    /** Triggers an online non-blocking .tar.zst hot backup on the server (root only). */
    backup(opts?: OperationOptions): Promise<MutationResult>;
    /** Restores the server from a backup filename inside backups/ (root only). */
    restore(backupName: string, opts?: OperationOptions): Promise<MutationResult>;
    /** Creates an advanced index (UNIQUE, composite ASC/DESC, covering, multikey, partial, TTL). */
    collectionIndexCreateEx(col: string, spec: IndexSpec, opts?: OperationOptions): Promise<MutationResult<IndexSpec>>;
    /** Sets or clears (pass null) optional BSON schema validation on a collection. */
    collectionSchemaSet(col: string, schema: CollectionSchema | null, opts?: OperationOptions): Promise<MutationResult>;
    /** Retrieves the configured BSON schema for a collection, or null if none is set. */
    collectionSchemaGet(col: string, opts?: OperationOptions): Promise<CollectionSchema | null>;
    /** Computes and persists optimizer statistics (_stats) for a collection. */
    collectionAnalyze(col: string, opts?: OperationOptions): Promise<AnalyzeResult>;
    /** Triggers Pebble LSM compaction on a collection or the full DB when omitted (root only). */
    compact(col?: string, opts?: OperationOptions): Promise<MutationResult>;
    /** Issues a signed HMAC-SHA256 session token bound to the current user and auth generation. */
    issueAuthToken(ttlSeconds?: number, opts?: OperationOptions): Promise<TokenResult>;
    /**
     * Opens a dedicated, non-pooled L4 TLS Change Stream (CmdWatch = 39) exposing both a standard
     * WHATWG ReadableStream<ChangeEvent<T>> and AsyncIterable (`for await (const ev of client.watch())`).
     */
    watch<T = any>(opts?: WatchOptions): LunaDBChangeStream<T>;
}
export default LunaDBClient;
