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
export declare const MAX_AUTH_FIELD_LEN = 1024;
export declare const MAX_BCRYPT_PASSWORD_BYTES = 72;
export declare const MAX_STRING_LEN: number;
export declare const MAX_BYTES_LEN: number;
export declare const MAX_DELETE_KEYS_COUNT = 100000;
export declare const MAX_TOTAL_PAYLOAD_LEN: number;
export declare function getStatusString(status: number): string;
/** Logical error returned by the LunaDB server (status != OK). */
export declare class LunaDBError extends Error {
    readonly statusCode: number;
    readonly status: string;
    readonly serverMessage: string;
    constructor(statusCode: number, message: string);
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
export interface MutationResult<T = any> {
    /** Server response message (kept in PascalCase for backwards compatibility). */
    Message: string;
    /** Lowercase alias of Message. */
    message: string;
    /** Decoded BSON document returned by commands such as update or Tx set, when present. */
    data?: T;
    /** Failed keys returned by collectionItemUpdateMany when partial failures occur. */
    failedKeys?: string[];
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
}
export interface Query {
    filter?: Record<string, any>;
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
}
export type PermissionsMap = Record<string, "read" | "write">;
export interface OperationOptions {
    timeoutMs?: number;
    signal?: AbortSignal;
}
export interface LunaDBClientOptions {
    host: string;
    port: number;
    username?: string;
    password?: string;
    serverCertPath?: string | null;
    ca?: string | Buffer | Array<string | Buffer>;
    servername?: string;
    rejectUnauthorized?: boolean;
    poolSize?: number;
    connectTimeoutMs?: number;
    requestTimeoutMs?: number;
    acquireTimeoutMs?: number;
    bsonSerializeOptions?: SerializeOptions;
    bsonDeserializeOptions?: DeserializeOptions;
}
declare class LunaDBConnection {
    socket: tls.TLSSocket | null;
    isClosed: boolean;
    authenticatedUser: string | null;
    private readonly rx;
    private activeRequest;
    private readonly sendQueue;
    private onCloseCallback;
    private connectAbort;
    connect(tlsOptions: tls.ConnectionOptions, username: string, password: string, connectTimeoutMs: number, onClosed: () => void, opts?: OperationOptions): Promise<void>;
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
    collectionItemSet<T = any>(col: string, value: T, key?: string, opts?: OperationOptions): Promise<MutationResult<T>>;
    collectionItemSetMany<T extends Record<string, any> = any>(col: string, items: T[], opts?: OperationOptions): Promise<MutationResult>;
    collectionItemUpdate<T = any>(col: string, key: string, patch: Partial<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemUpdateMany<T = any>(col: string, items: Array<{
        _id: string;
        patch: Partial<T> | Record<string, any>;
    }>, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDelete(col: string, key: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDeleteMany(col: string, keys: string[], opts?: OperationOptions): Promise<MutationResult>;
    collectionUpdateWhere<T = any>(col: string, query: Query, patch: Partial<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult>;
    collectionDeleteWhere(col: string, query: Query, opts?: OperationOptions): Promise<MutationResult>;
    rollback(opts?: OperationOptions): Promise<MutationResult>;
    commit(opts?: OperationOptions): Promise<MutationResult>;
}
export declare class LunaDBClient {
    private readonly host;
    private readonly port;
    private readonly username;
    private password;
    private readonly serverCertPath;
    private readonly inlineCA?;
    private readonly servername?;
    private readonly rejectUnauthorized;
    private readonly poolSize;
    private readonly connectTimeoutMs;
    readonly defaultRequestTimeoutMs: number;
    private readonly acquireTimeoutMs;
    private readonly bsonSerializeOptions;
    private readonly bsonDeserializeOptions;
    private cachedCA;
    private closed;
    private authenticated;
    private authedUser;
    private readonly allConnections;
    private readonly inFlightDials;
    private readonly idlePool;
    private readonly inUse;
    private readonly waiters;
    /** Options-object constructor (recommended). */
    constructor(options: LunaDBClientOptions);
    /** Legacy positional constructor (kept for backwards compatibility). */
    constructor(host: string, port: number, username?: string, password?: string, serverCertPath?: string | null, rejectUnauthorized?: boolean, poolSize?: number);
    get isAuthenticatedSession(): boolean;
    get authenticatedUser(): string | null;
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
    private dialFreshConnection;
    private onSocketClosed;
    private drainWaiters;
    private acquire;
    /** @internal Returns a healthy connection to the pool (idempotent per borrow). */
    release(conn: LunaDBConnection): void;
    /** @internal Closes and removes a broken connection from the pool and wakes waiters. */
    discardConnection(conn: LunaDBConnection): void;
    private execute;
    begin(opts?: OperationOptions): Promise<Tx>;
    collectionCreate(col: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionDelete(col: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionList(opts?: OperationOptions): Promise<string[]>;
    collectionIndexCreate(col: string, field: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionIndexDelete(col: string, field: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionIndexList(col: string, opts?: OperationOptions): Promise<string[]>;
    collectionItemSet<T = any>(col: string, value: T, key?: string, opts?: OperationOptions): Promise<T>;
    collectionItemSetMany<T extends Record<string, any> = any>(col: string, items: T[], opts?: OperationOptions): Promise<MutationResult>;
    collectionItemUpdate<T = any>(col: string, key: string, patch: Partial<T> | Record<string, any>, opts?: OperationOptions): Promise<MutationResult<T>>;
    collectionItemUpdateMany<T = any>(col: string, items: Array<{
        _id: string;
        patch: Partial<T> | Record<string, any>;
    }>, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemGet<T = any>(col: string, key: string, opts?: OperationOptions): Promise<GetResult<T>>;
    collectionItemDelete(col: string, key: string, opts?: OperationOptions): Promise<MutationResult>;
    collectionItemDeleteMany(col: string, keys: string[], opts?: OperationOptions): Promise<MutationResult>;
    /** Streams all documents in a collection (root only). */
    collectionItemList<T = any>(col: string, opts?: OperationOptions): Promise<T[]>;
    collectionQuery<T = any>(col: string, query: Query, opts?: OperationOptions): Promise<T>;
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
    /** Triggers an atomic cross-shard hot backup on the server (root only). */
    backup(opts?: OperationOptions): Promise<MutationResult>;
    /** Restores the server from a backup filename inside backups/ (root only). */
    restore(backupName: string, opts?: OperationOptions): Promise<MutationResult>;
}
export default LunaDBClient;
