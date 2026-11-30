export type RequestId = string | number | bigint;

export interface OpenOptions {
  /** Path to a `dimedb.toml` file (loads sibling `dimedb.lock` automatically if present). */
  schemaPath?: string;
  /** Inline `dimedb.toml` schema text (alternative to `schemaPath`). */
  schemaToml?: string;
  /** Optional inline `dimedb.lock` text when using `schemaToml`. */
  lockToml?: string;
  /** Optional path to a compiled `.wasm` rules module. */
  wasmPath?: string;
  /** Optional raw `.wasm` rules module bytes. */
  wasmBytes?: Uint8Array | Buffer;
  /** Size of each WAL file in bytes (default: 64 MiB). */
  logSize?: number;
  /** Retry window in milliseconds (requires UUIDv7 request IDs when set). */
  retryWindowMs?: number;
  /** Lookup window in milliseconds (defaults to `retryWindowMs`). */
  lookupWindowMs?: number;
  /** Maximum allowed clock skew for future UUIDv7 keys in milliseconds (default: 300_000). */
  keySkewMs?: number;
  /** Maximum on-disk database size in bytes before returning `disk_full`. */
  diskLimit?: number;
  /** Maximum total rows across all tables. */
  maxRows?: number;
  /** Maximum request IDs held in memory. */
  maxRequestIds?: number;
  /** Maximum operations per commit batch (1 disables group commit). */
  maxBatchOps?: number;
  /** Maximum waiters per commit batch (default: 16_384). */
  maxWaiters?: number;
  /** Maximum concurrent disk lookup workers (default: 4). */
  maxConcurrentLookups?: number;
  /** Wasmtime fuel budget per `check` call (default: 200_000). */
  fuelPerCheck?: number;
  /** Maximum Wasm linear memory in bytes (default: 16 MiB). */
  maxMemoryBytes?: number;
  /** Maximum writes emitted per Wasm `check` call (default: 1_024). */
  maxWritesPerCheck?: number;
  /** Maximum write payload bytes per Wasm `check` call (default: 1 MiB). */
  maxWriteBytesPerCheck?: number;
}

export type Outcome<R = Record<string, unknown>> =
  | { outcome: "done"; reply: R }
  | { outcome: "rejected"; reply: R }
  | { outcome: "id_conflict" }
  | { outcome: "key_expired" }
  | { outcome: "key_too_new" }
  | { outcome: "too_large" }
  | { outcome: "too_many_rows" }
  | { outcome: "too_many_ids" }
  | { outcome: "disk_full" }
  | { outcome: "unknown" };

export type LookupResult<R = Record<string, unknown>> =
  | { state: "applied"; reply: R }
  | { state: "not_applied"; retryable: boolean }
  | { state: "unknown" };

export interface ListOptions<K = unknown> {
  after?: K | null;
  limit?: number;
}

export interface ListResult<K = unknown, V = Record<string, unknown>> {
  rows: Array<{ key: K; row: V }>;
  next_cursor: K | null;
}

export interface FindOptions {
  limit?: number;
}

export interface FindResult<K = unknown, V = Record<string, unknown>> {
  rows: Array<{ key: K; row: V }>;
}

export interface EngineStats {
  batches: number;
  changes: number;
}

export interface BackupResult {
  files: number;
  bytes: number;
}

export interface SwapResult {
  compileUs: number;
  instantiateUs: number;
}

export declare function uuidv7(nowMs?: number): string;

export declare class DimeDB {
  static open(dir: string, options: OpenOptions): DimeDB;

  call<R = Record<string, unknown>>(
    command: string,
    requestId: RequestId,
    args?: Record<string, unknown>
  ): Promise<Outcome<R>>;

  callSync<R = Record<string, unknown>>(
    command: string,
    requestId: RequestId,
    args?: Record<string, unknown>
  ): Outcome<R>;

  lookup<R = Record<string, unknown>>(requestId: RequestId): Promise<LookupResult<R>>;

  lookupSync<R = Record<string, unknown>>(requestId: RequestId): LookupResult<R>;

  get<V = Record<string, unknown>>(table: string, key: unknown): V | null;

  list<K = unknown, V = Record<string, unknown>>(
    table: string,
    options?: ListOptions<K>
  ): ListResult<K, V>;

  find<K = unknown, V = Record<string, unknown>>(
    table: string,
    field: string,
    value: unknown,
    options?: FindOptions
  ): FindResult<K, V>;

  hotSwap(wasmBytes: Uint8Array | Buffer): SwapResult;

  backup(targetDir: string): BackupResult;

  publishedSeq(): number;

  stats(): EngineStats;

  isStopped(): boolean;

  close(): void;

  [Symbol.dispose](): void;
}
