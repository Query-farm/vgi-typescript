// Copyright 2025, 2026 Query Farm LLC - https://query.farm
// Storage for VGI function state.
// Provides shared state across worker processes for distributed execution.
// Port of vgi-python's vgi/function_storage.py.
//
// The interface is async so HTTP-backed implementations (Cloudflare DO,
// Azure SQL, etc.) can use fetch/network drivers without sync hacks.
// FunctionStorageSqlite wraps bun:sqlite's sync calls in resolved promises.

// FunctionStorageSqlite is the only thing in this module that needs Bun + node:*
// modules. Workers (Cloudflare workerd / browsers) should use
// FunctionStorageCfDo (HTTP-backed) instead — they never reach this class.
// We resolve all node:* and bun:* dependencies through indirect string
// variables that esbuild can't trace statically, so workerd bundles cleanly
// without nodejs_compat polyfills for paths we never run.
import { sealPayload, openPayload, type StorageSlot } from "./storage-seal.js";
import { wrapStorageFromEnv } from "./storage-blobs.js";

type Database = any;
const _BUN_SQLITE_MOD = "bun:sqlite";
const _NODE_OS_MOD = "node:os";
const _NODE_PATH_MOD = "node:path";
const _NODE_FS_MOD = "node:fs";
let _Database: any = null;
function _req(): any {
  const req: any = (import.meta as any).require ?? (globalThis as any).require ?? null;
  if (!req) {
    throw new Error(
      "FunctionStorageSqlite requires Node.js or Bun (bun:sqlite + node:os/path/fs). " +
        "Use FunctionStorageCfDo on non-Bun runtimes.",
    );
  }
  return req;
}
function _loadDatabase(): any {
  if (_Database) return _Database;
  try {
    _Database = _req()(_BUN_SQLITE_MOD).Database;
    return _Database;
  } catch (e: any) {
    throw new Error(
      `FunctionStorageSqlite: failed to load bun:sqlite — ${e?.message ?? e}`,
    );
  }
}
function _loadNodeIo(): {
  homedir: () => string;
  platform: () => string;
  join: (...parts: string[]) => string;
  mkdirSync: (path: string, opts?: any) => void;
} {
  const r = _req();
  return {
    homedir: r(_NODE_OS_MOD).homedir,
    platform: r(_NODE_OS_MOD).platform,
    join: r(_NODE_PATH_MOD).join,
    mkdirSync: r(_NODE_FS_MOD).mkdirSync,
  };
}

// ============================================================================
// Errors
// ============================================================================

export class UnknownInvocationError extends Error {
  constructor(message?: string | Uint8Array) {
    let text: string;
    if (message instanceof Uint8Array) {
      text =
        `Invocation ${hexEncode(message)} is not registered. ` +
        "Call queuePush first to register the invocation.";
    } else {
      text =
        message ??
        "Invocation is not registered. Call queuePush first to register the invocation.";
    }
    super(text);
    this.name = "UnknownInvocationError";
  }
}

function hexEncode(buf: Uint8Array): string {
  return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
}

// ============================================================================
// FunctionStorage interface
// ============================================================================

/**
 * Which slot of an execution's worker state a row occupies: a table-in-out
 * substream's client-minted `substream_id` (raw bytes), or -- only for a client
 * that sent none -- a numeric worker id, the process id (an int64 key). See
 * {@link BoundStorage.put}.
 */
export type WorkerStateKey = number | Uint8Array;

export interface FunctionStorage {
  /** Upsert `state` into the execution's worker-state slot `worker`. */
  workerPut(executionId: Uint8Array, worker: WorkerStateKey, state: Uint8Array): Promise<void>;
  /** Drain every worker-state slot of the execution, whatever its key. */
  workerCollect(executionId: Uint8Array): Promise<Uint8Array[]>;
  /** Read every worker-state slot without draining. A slot keyed by a
   *  numeric worker id reports that id; one keyed by bytes (a substream id)
   *  has none and reports 0. */
  workerScan(executionId: Uint8Array): Promise<Array<[number, Uint8Array]>>;
  queuePush(executionId: Uint8Array, items: Uint8Array[]): Promise<number>;
  queuePop(executionId: Uint8Array): Promise<Uint8Array | null>;
  queueClear(executionId: Uint8Array): Promise<number>;
  // --- Namespaced key/value state (scoped by execution_id) ---
  stateGet(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array): Promise<Uint8Array | null>;
  statePut(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array, value: Uint8Array): Promise<void>;
  /** Batched read: one value (or null) per key, in key order. One round trip
   *  on a remote backend. */
  stateGetMany(scopeId: Uint8Array, ns: Uint8Array, keys: Uint8Array[]): Promise<Array<Uint8Array | null>>;
  /** Batched atomic upsert of `(key, value)` pairs. One round trip on a remote
   *  backend; a no-op for an empty list. */
  statePutMany(scopeId: Uint8Array, ns: Uint8Array, items: Array<[Uint8Array, Uint8Array]>): Promise<void>;
  /** Optional: delete the given keys of one namespace, returning how many rows
   *  went. Missing keys are ignored. Every built-in backend implements it;
   *  {@link BoundStorage.stateDelete} refuses on a backend that does not. */
  stateDelete?(scopeId: Uint8Array, ns: Uint8Array, keys: Uint8Array[]): Promise<number>;
  // --- Append-only log (scoped by execution_id) ---
  stateAppend(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array, item: Uint8Array): Promise<number>;
  stateLogScan(
    scopeId: Uint8Array,
    ns: Uint8Array,
    key: Uint8Array,
    afterId?: number,
    limit?: number | null,
  ): Promise<Array<[number, Uint8Array]>>;
  /** Wipe all state + log rows for a scope across every namespace. */
  executionClear(scopeId: Uint8Array): Promise<number>;
  /** Optional cleanup hook. Implementations holding a connection should release it here. */
  close?(): Promise<void> | void;
  /**
   * Optional: a view of this backend routed to one attach shard. A backend
   * that partitions remotely (the Cloudflare DO, one Durable Object per
   * logical ATTACH) implements it; a local backend that needs no routing
   * omits it. {@link BoundStorage} calls it with the shard key the framework
   * derived from the request's authenticated attach (`att-<uuid hex>`), or
   * `""` when the call is not bound to an ATTACH.
   */
  forShard?(shardKey: string): FunctionStorage;
}

// FrameworkNS — namespaces the framework itself uses (mirrors Python's
// FrameworkNS enum). User code picks its own arbitrary namespace bytes.
export const FrameworkNS = {
  BUFFERING_INIT: textBytes("_vgi/buffering_init"),
  STREAMING_FINALIZE: textBytes("_vgi/streaming_finalize"),
  /** Aggregate group states (key = packIntKey(group_id)) and, at key
   *  packIntKey(-2), the sealed bind context. Same bytes as vgi-python. */
  AGGREGATE_STATE: textBytes("_vgi/aggregate_state"),
} as const;

function textBytes(s: string): Uint8Array {
  return new TextEncoder().encode(s);
}

/** Encode an int as 8-byte little-endian, matching Python's pack_int_key. */
export function packIntKey(i: number | bigint): Uint8Array {
  const buf = new ArrayBuffer(8);
  new DataView(buf).setBigInt64(0, BigInt(i), true);
  return new Uint8Array(buf);
}

// ============================================================================
// FunctionStorageSqlite
// ============================================================================

function getDefaultDbPath(): string {
  // VGI_WORKER_SQLITE_PATH=":memory:" picks an in-process backend used by
  // single-process test fixtures (notably the HTTP server fixture) to avoid
  // per-op WAL fsync cost. Mirrors vgi-python's same env var.
  const override = process.env.VGI_WORKER_SQLITE_PATH;
  if (override) return override;
  const { homedir, platform, join, mkdirSync } = _loadNodeIo();
  const home = homedir();
  const stateDir =
    platform() === "darwin"
      ? join(home, "Library", "Application Support", "vgi")
      : join(home, ".local", "state", "vgi");
  // Owner-only: the file holds other executions' in-flight state. Framework
  // context in it is sealed (./storage-seal.ts), user state is not.
  mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  return join(stateDir, "vgi_storage.db");
}

// Worker state rides the unified function_state table under a reserved
// namespace, keyed by the substream id (its raw bytes) or, for a client that
// sent none, the worker/process id (8-byte big-endian) — exactly the mapping
// the Cloudflare DO client uses, so both backends share one schema.
const NS_WORKER = new TextEncoder().encode("worker");

/** Encode an int64 worker id as an 8-byte big-endian state key. */
function int64Key(v: number): Uint8Array {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigInt64(0, BigInt(v), false);
  return b;
}

/** The state key for a worker-state slot: a substream id as-is, a numeric
 *  worker id as an int64. */
export function workerStateKey(worker: WorkerStateKey): Uint8Array {
  return typeof worker === "number" ? int64Key(worker) : worker;
}

function int64FromKey(b: Uint8Array): number {
  if (b.length !== 8) return 0;
  return Number(new DataView(b.buffer, b.byteOffset, 8).getBigInt64(0, false));
}

const BUSY_TIMEOUT_MS = 30000;
// Synchronous sleep for the constructor's lock-retry loop.
const _SLEEP_CELL = new Int32Array(new SharedArrayBuffer(4));

export class FunctionStorageSqlite implements FunctionStorage {
  readonly dbPath: string;
  private _db: Database;

  constructor(dbPath?: string) {
    this.dbPath = dbPath ?? getDefaultDbPath();
    // Persistent connection for the lifetime of this storage instance.
    // Bun is single-threaded, so one connection is the analogue of
    // Python's per-thread persistent connection. WAL still coordinates
    // writes across processes via file locking.
    const Db = _loadDatabase();
    this._db = new Db(this.dbPath);
    // busy_timeout must come first so every later statement waits for
    // another process's lock instead of failing at once with SQLITE_BUSY
    // ("database is locked") — several workers on one host routinely open
    // the same brand-new file at the same moment.
    this._db.exec(`PRAGMA busy_timeout=${BUSY_TIMEOUT_MS}`);
    this._setWal();
    this._db.exec("PRAGMA synchronous=NORMAL");
    this._db.exec("PRAGMA temp_store=MEMORY");
    this._db.exec("PRAGMA cache_size=-65536");
    // BEGIN IMMEDIATE takes the write lock up front (honouring busy_timeout),
    // so concurrent schema setup serializes instead of hitting the
    // read-to-write upgrade deadlock SQLite reports as an immediate BUSY.
    this._db.exec("BEGIN IMMEDIATE");
    try {
      this._ensureTables();
      this._db.exec("COMMIT");
    } catch (e) {
      try {
        this._db.exec("ROLLBACK");
      } catch {
        // No transaction left to roll back.
      }
      throw e;
    }
  }

  /**
   * Switch to WAL. Converting a fresh rollback-journal file needs an exclusive
   * lock, and when two connections attempt it together SQLite returns
   * SQLITE_BUSY without consulting the busy handler (waiting could deadlock),
   * so retry here until busy_timeout's worth of time has passed.
   */
  private _setWal(): void {
    const deadline = Date.now() + BUSY_TIMEOUT_MS;
    for (let delay = 5; ; delay = Math.min(delay * 2, 100)) {
      try {
        this._db.exec("PRAGMA journal_mode=WAL");
        return;
      } catch (e: any) {
        if (!String(e?.code ?? "").startsWith("SQLITE_BUSY") || Date.now() >= deadline) throw e;
        Atomics.wait(_SLEEP_CELL, 0, 0, delay);
      }
    }
  }

  close(): void {
    this._db.close();
  }

  private _ensureTables(): void {
    const db = this._db;
    // Self-heal an older on-disk DB to the unified minimal schema. The local
    // SQLite tier carries none of the DO's HTTP idempotency machinery and no
    // created_at, so drop any table left over with those columns; all of this
    // is ephemeral in-progress state, so dropping + recreating is safe.
    for (const [table, staleCol] of [
      ["function_state", "created_at"],
      ["function_state_log", "created_at"],
      ["work_queue", "created_at"],
    ] as const) {
      const info = db.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>;
      if (info.some((row) => row.name === staleCol)) {
        db.exec(`DROP TABLE IF EXISTS ${table}`);
      }
    }
    // Tables eliminated by the unified schema: worker collect now rides
    // function_state (ns=worker), and the queue carries no registration.
    for (const dead of ["global_state_storage", "worker_state", "invocation_registry", "init_storage"]) {
      db.exec(`DROP TABLE IF EXISTS ${dead}`);
    }

    // Unified schema — the same three tables every backend uses (the Durable
    // Object adds an HTTP-idempotency column layer on top).
    db.exec(`
      CREATE TABLE IF NOT EXISTS work_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        execution_id BLOB NOT NULL,
        work_item BLOB NOT NULL
      )
    `);
    db.exec(`
      CREATE INDEX IF NOT EXISTS idx_work_queue_execution
      ON work_queue(execution_id, id)
    `);
    // Composite-key K/V over (scope_id, ns, key): the single home for
    // per-execution / per-transaction / per-group / per-worker state.
    db.exec(`
      CREATE TABLE IF NOT EXISTS function_state (
        scope_id BLOB NOT NULL,
        ns BLOB NOT NULL,
        key BLOB NOT NULL,
        value BLOB NOT NULL,
        PRIMARY KEY (scope_id, ns, key)
      )
    `);
    // Append-only log keyed by (scope, ns, key); the AUTOINCREMENT id is the
    // globally-monotonic scan cursor.
    db.exec(`
      CREATE TABLE IF NOT EXISTS function_state_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_id BLOB NOT NULL,
        ns BLOB NOT NULL,
        key BLOB NOT NULL,
        value BLOB NOT NULL
      )
    `);
    db.exec(`
      CREATE INDEX IF NOT EXISTS idx_function_state_log_lookup
      ON function_state_log(scope_id, ns, key, id)
    `);
  }

  async stateGet(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array): Promise<Uint8Array | null> {
    const row = this._db
      .prepare("SELECT value FROM function_state WHERE scope_id = ? AND ns = ? AND key = ?")
      .get(bufferArg(scopeId), bufferArg(ns), bufferArg(key)) as { value: Uint8Array } | null;
    return row ? new Uint8Array(row.value) : null;
  }

  async statePut(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array, value: Uint8Array): Promise<void> {
    this._db
      .prepare(
        "INSERT OR REPLACE INTO function_state (scope_id, ns, key, value) VALUES (?, ?, ?, ?)",
      )
      .run(bufferArg(scopeId), bufferArg(ns), bufferArg(key), bufferArg(value));
  }

  async stateGetMany(scopeId: Uint8Array, ns: Uint8Array, keys: Uint8Array[]): Promise<Array<Uint8Array | null>> {
    if (keys.length === 0) return [];
    const stmt = this._db.prepare("SELECT value FROM function_state WHERE scope_id = ? AND ns = ? AND key = ?");
    const sid = bufferArg(scopeId);
    const nsb = bufferArg(ns);
    return keys.map((k) => {
      const row = stmt.get(sid, nsb, bufferArg(k)) as { value: Uint8Array } | null;
      return row ? new Uint8Array(row.value) : null;
    });
  }

  async statePutMany(scopeId: Uint8Array, ns: Uint8Array, items: Array<[Uint8Array, Uint8Array]>): Promise<void> {
    if (items.length === 0) return;
    const stmt = this._db.prepare(
      "INSERT OR REPLACE INTO function_state (scope_id, ns, key, value) VALUES (?, ?, ?, ?)",
    );
    const sid = bufferArg(scopeId);
    const nsb = bufferArg(ns);
    this._db.exec("BEGIN IMMEDIATE");
    try {
      for (const [k, v] of items) stmt.run(sid, nsb, bufferArg(k), bufferArg(v));
      this._db.exec("COMMIT");
    } catch (e) {
      this._db.exec("ROLLBACK");
      throw e;
    }
  }

  async stateDelete(scopeId: Uint8Array, ns: Uint8Array, keys: Uint8Array[]): Promise<number> {
    if (keys.length === 0) return 0;
    const stmt = this._db.prepare("DELETE FROM function_state WHERE scope_id = ? AND ns = ? AND key = ?");
    const sid = bufferArg(scopeId);
    const nsb = bufferArg(ns);
    let deleted = 0;
    this._db.exec("BEGIN IMMEDIATE");
    try {
      for (const k of keys) deleted += stmt.run(sid, nsb, bufferArg(k)).changes as number;
      this._db.exec("COMMIT");
    } catch (e) {
      this._db.exec("ROLLBACK");
      throw e;
    }
    return deleted;
  }

  async stateAppend(scopeId: Uint8Array, ns: Uint8Array, key: Uint8Array, item: Uint8Array): Promise<number> {
    const res = this._db
      .prepare("INSERT INTO function_state_log (scope_id, ns, key, value) VALUES (?, ?, ?, ?)")
      .run(bufferArg(scopeId), bufferArg(ns), bufferArg(key), bufferArg(item));
    return Number(res.lastInsertRowid);
  }

  async stateLogScan(
    scopeId: Uint8Array,
    ns: Uint8Array,
    key: Uint8Array,
    afterId: number = -1,
    limit: number | null = null,
  ): Promise<Array<[number, Uint8Array]>> {
    let sql =
      "SELECT id, value FROM function_state_log " +
      "WHERE scope_id = ? AND ns = ? AND key = ? AND id > ? ORDER BY id ASC";
    const args: any[] = [bufferArg(scopeId), bufferArg(ns), bufferArg(key), afterId];
    if (limit != null) {
      sql += " LIMIT ?";
      args.push(limit);
    }
    const rows = this._db.prepare(sql).all(...args) as Array<{ id: number; value: Uint8Array }>;
    return rows.map((r) => [Number(r.id), new Uint8Array(r.value)]);
  }

  async executionClear(scopeId: Uint8Array): Promise<number> {
    const eid = bufferArg(scopeId);
    let total = 0;
    total += (this._db.prepare("DELETE FROM function_state WHERE scope_id = ?").run(eid).changes as number);
    total += (this._db.prepare("DELETE FROM function_state_log WHERE scope_id = ?").run(eid).changes as number);
    return total;
  }

  // Worker state rides function_state under ns=worker, keyed by substream id
  // or worker id.

  async workerPut(
    executionId: Uint8Array,
    worker: WorkerStateKey,
    state: Uint8Array
  ): Promise<void> {
    this._db
      .prepare(
        "INSERT OR REPLACE INTO function_state (scope_id, ns, key, value) VALUES (?, ?, ?, ?)"
      )
      .run(bufferArg(executionId), bufferArg(NS_WORKER), bufferArg(workerStateKey(worker)), bufferArg(state));
  }

  async workerCollect(executionId: Uint8Array): Promise<Uint8Array[]> {
    const rows = this._db
      .prepare(
        "DELETE FROM function_state WHERE scope_id = ? AND ns = ? RETURNING value"
      )
      .all(bufferArg(executionId), bufferArg(NS_WORKER)) as Array<{ value: Uint8Array }>;
    return rows.map((row) => new Uint8Array(row.value));
  }

  async workerScan(executionId: Uint8Array): Promise<Array<[number, Uint8Array]>> {
    const rows = this._db
      .prepare(
        "SELECT key, value FROM function_state WHERE scope_id = ? AND ns = ?"
      )
      .all(bufferArg(executionId), bufferArg(NS_WORKER)) as Array<{
      key: Uint8Array;
      value: Uint8Array;
    }>;
    return rows.map((row) => [int64FromKey(new Uint8Array(row.key)), new Uint8Array(row.value)]);
  }

  async queuePush(executionId: Uint8Array, items: Uint8Array[]): Promise<number> {
    const eidBuf = bufferArg(executionId);
    this._db.exec("BEGIN");
    try {
      const insert = this._db.prepare(
        "INSERT INTO work_queue (execution_id, work_item) VALUES (?, ?)"
      );
      for (const item of items) {
        insert.run(eidBuf, bufferArg(item));
      }
      this._db.exec("COMMIT");
    } catch (e) {
      this._db.exec("ROLLBACK");
      throw e;
    }
    return items.length;
  }

  async queuePop(executionId: Uint8Array): Promise<Uint8Array | null> {
    // No registration: an empty or never-pushed queue both return null,
    // matching the Durable Object.
    const row = this._db
      .prepare(
        "DELETE FROM work_queue WHERE id = (" +
          "  SELECT id FROM work_queue WHERE execution_id = ? ORDER BY id ASC LIMIT 1" +
          ") RETURNING work_item"
      )
      .get(bufferArg(executionId)) as { work_item: Uint8Array } | null;

    return row ? new Uint8Array(row.work_item) : null;
  }

  async queueClear(executionId: Uint8Array): Promise<number> {
    return this._db
      .prepare("DELETE FROM work_queue WHERE execution_id = ?")
      .run(bufferArg(executionId)).changes;
  }
}

// ============================================================================
// BoundStorage
// ============================================================================

export class BoundStorage {
  private _storage: FunctionStorage;
  private _resolvedBase: FunctionStorage | null = null;
  private _executionId: Uint8Array;
  private _substreamId: Uint8Array | null;
  private _shardKey: string;

  /**
   * @param substreamId The table-in-out substream this storage serves -- the
   *   client-minted `InitRequest.substream_id`, identical across the
   *   substream's init, every tick and its finalize -- or `null` when the
   *   client sent none. Keys {@link put}.
   * @param shardKey The attach shard every call routes to: `att-<uuid hex>`,
   *   derived by the framework from the request's authenticated attach (see
   *   {@link shardKeyOf}), or `""` when the call is not bound to an ATTACH. A
   *   backend with `forShard` (the Cloudflare DO) routes on it; it is also part
   *   of every sealed framework payload's AAD.
   */
  constructor(
    storage: FunctionStorage,
    executionId: Uint8Array,
    substreamId: Uint8Array | null = null,
    shardKey: string = "",
  ) {
    // Resolved on first use, not here: `storage` is usually the lazy default
    // proxy, and touching it picks a backend (SQLite unless configured). Every
    // table function builds a BoundStorage, most never use it, and on workerd
    // the SQLite default throws -- so an eager forShard broke every Cloudflare
    // worker without storage configured.
    this._storage = storage;
    this._executionId = executionId;
    this._substreamId = substreamId;
    this._shardKey = shardKey;
  }

  private get _base(): FunctionStorage {
    if (this._resolvedBase == null) {
      const storage = this._storage;
      this._resolvedBase = typeof storage.forShard === "function" ? storage.forShard(this._shardKey) : storage;
    }
    return this._resolvedBase;
  }

  /** The attach shard this view routes to ("" when not bound to an ATTACH). */
  get shardKey(): string {
    return this._shardKey;
  }

  /** The execution (scope) id this view is bound to. */
  get executionId(): Uint8Array {
    return this._executionId;
  }

  /**
   * Upsert this substream's state into the execution's worker state, which
   * {@link collect} drains at finalize.
   *
   * One row per **substream**, keyed by its `substream_id`. Storage is
   * already scoped to the execution, and every connection of a fanned-out
   * scan shares that execution -- so the key has to tell those connections
   * apart. The process id only does when each connection is its own process;
   * under the launcher, TCP or HTTP one process serves many of them, and a
   * per-process key let them overwrite each other's state so finish()
   * undercounted. The pid remains only for a client that sends no
   * `substream_id`, which it keys as before. Mirrors vgi-python's
   * `TableInOutFunction.process` (072e543).
   */
  put(state: Uint8Array): Promise<void> {
    return this._base.workerPut(this._executionId, this._substreamId ?? process.pid, state);
  }

  collect(): Promise<Uint8Array[]> {
    return this._base.workerCollect(this._executionId);
  }

  workerScan(): Promise<Array<[number, Uint8Array]>> {
    return this._base.workerScan(this._executionId);
  }

  queuePush(items: Uint8Array[]): Promise<number> {
    return this._base.queuePush(this._executionId, items);
  }

  queuePop(): Promise<Uint8Array | null> {
    return this._base.queuePop(this._executionId);
  }

  queueClear(): Promise<number> {
    return this._base.queueClear(this._executionId);
  }

  stateGet(ns: Uint8Array, key: Uint8Array): Promise<Uint8Array | null> {
    return this._base.stateGet(this._executionId, ns, key);
  }

  statePut(ns: Uint8Array, key: Uint8Array, value: Uint8Array): Promise<void> {
    return this._base.statePut(this._executionId, ns, key, value);
  }

  /** Batched read, one value (or null) per key. One round trip remotely. */
  stateGetMany(ns: Uint8Array, keys: Uint8Array[]): Promise<Array<Uint8Array | null>> {
    return this._base.stateGetMany(this._executionId, ns, keys);
  }

  /** Batched atomic upsert. One round trip remotely. */
  statePutMany(ns: Uint8Array, items: Array<[Uint8Array, Uint8Array]>): Promise<void> {
    return this._base.statePutMany(this._executionId, ns, items);
  }

  /** Delete keys of one namespace; their values' blobs (when externalized)
   *  stay until the execution is cleared.
   *  @throws Error if the backend does not implement `stateDelete`. */
  stateDelete(ns: Uint8Array, keys: Uint8Array[]): Promise<number> {
    if (typeof this._base.stateDelete !== "function") {
      return Promise.reject(new Error("this FunctionStorage backend does not implement stateDelete"));
    }
    return this._base.stateDelete(this._executionId, ns, keys);
  }

  stateAppend(ns: Uint8Array, key: Uint8Array, item: Uint8Array): Promise<number> {
    return this._base.stateAppend(this._executionId, ns, key, item);
  }

  stateLogScan(
    ns: Uint8Array,
    key: Uint8Array,
    afterId: number = -1,
    limit: number | null = null,
  ): Promise<Array<[number, Uint8Array]>> {
    return this._base.stateLogScan(this._executionId, ns, key, afterId, limit);
  }

  executionClear(): Promise<number> {
    return this._base.executionClear(this._executionId);
  }

  // --- Sealed framework payloads (./storage-seal.ts) ---------------------
  // For framework context only (init requests, bind context): authenticated
  // encryption bound to (shard, execution, ns, key). `signingKey` is the
  // worker's HTTP signing key, or undefined (the host-local key is used).

  private _slot(ns: Uint8Array, key: Uint8Array): StorageSlot {
    return { shardKey: this._shardKey, scopeId: this._executionId, ns, key };
  }

  /** Seal `payload` to its slot, store it, and return the stored envelope. */
  async sealedPut(ns: Uint8Array, key: Uint8Array, payload: Uint8Array, signingKey: Uint8Array | undefined): Promise<Uint8Array> {
    const sealed = await sealPayload(payload, signingKey, this._slot(ns, key));
    await this.statePut(ns, key, sealed);
    return sealed;
  }

  /** Open an envelope from {@link sealedPut} for this slot (StoragePayloadError on failure). */
  openSealed(ns: Uint8Array, key: Uint8Array, sealed: Uint8Array, signingKey: Uint8Array | undefined): Promise<Uint8Array> {
    return openPayload(sealed, signingKey, this._slot(ns, key));
  }

  /** Read and open a sealed framework payload; null when the slot is empty. */
  async sealedGet(ns: Uint8Array, key: Uint8Array, signingKey: Uint8Array | undefined): Promise<Uint8Array | null> {
    const sealed = await this.stateGet(ns, key);
    return sealed == null ? null : this.openSealed(ns, key, sealed, signingKey);
  }

  static packIntKey(i: number | bigint): Uint8Array {
    return packIntKey(i);
  }
}

/**
 * The attach shard key the framework stamped on a request's bind call when it
 * opened the attach (`att-<uuid hex>`), or `""` when there is none.
 */
export function shardKeyOf(bindCall: { storage_shard_key?: string | null | undefined } | null | undefined): string {
  return bindCall?.storage_shard_key ?? "";
}

// ============================================================================
// Backend factory + lazy default storage
// ============================================================================

/**
 * Resolve the FunctionStorage backend from environment variables.
 *
 * Mirrors vgi-python's `_resolve_storage` in `vgi/function.py`.
 *
 * `VGI_WORKER_SHARED_STORAGE` selects the backend (default: `sqlite`):
 *   - `memory`        — `FunctionStorageSqlite` at `:memory:`. Process-local
 *                       with no cross-process coordination — single-process
 *                       deployments only. Ignores `VGI_WORKER_SQLITE_PATH`.
 *   - `sqlite`        — `FunctionStorageSqlite`. Honors `VGI_WORKER_SQLITE_PATH`
 *                       (including `:memory:`).
 *   - `cloudflare-do` — `FunctionStorageCfDo`. Requires `VGI_CF_DO_URL`;
 *                       optional `VGI_CF_DO_TOKEN` for bearer auth.
 *
 * The backend is wrapped in {@link ExternalizingStorage} (value envelope plus
 * blob-vendor externalization, `./storage-blobs.ts`) always for
 * `cloudflare-do`, and for any other backend with `VGI_STORAGE_EXTERNALIZE=1`;
 * see `wrapStorageFromEnv`.
 */
export function resolveStorageFromEnv(): FunctionStorage {
  const backend = (process.env.VGI_WORKER_SHARED_STORAGE ?? "sqlite").toLowerCase();
  if (backend === "memory") {
    return wrapStorageFromEnv(new FunctionStorageSqlite(":memory:"));
  }
  if (backend === "sqlite") {
    return wrapStorageFromEnv(new FunctionStorageSqlite());
  }
  if (backend === "cloudflare-do") {
    // Lazy require to avoid loading the CF client when sqlite is in use.
    const { FunctionStorageCfDo, MAX_VALUE_BYTES } = require("./storage-cf-do.js") as typeof import("./storage-cf-do.js");
    // Always enveloped (vendor or not) so every process writes one format.
    return wrapStorageFromEnv(FunctionStorageCfDo.fromEnv(), { maxValueBytes: MAX_VALUE_BYTES });
  }
  throw new Error(
    `Unknown VGI_WORKER_SHARED_STORAGE backend: '${backend}'. Supported: 'memory', 'sqlite', 'cloudflare-do'.`,
  );
}

// Module-level proxy that lazy-resolves the configured backend on first use.
// Importing this module no longer opens a SQLite connection — that happens
// the first time anyone touches a storage method. Matches Python's
// _DefaultStorageDescriptor lazy attribute pattern.
let _resolved: FunctionStorage | null = null;
function getDefaultStorage(): FunctionStorage {
  if (_resolved == null) _resolved = resolveStorageFromEnv();
  return _resolved;
}

/**
 * Override the default backend used by the `storage` singleton. Call once at
 * worker startup to inject a pre-built backend that env-driven selection can't
 * construct — notably a `FunctionStorageCfDo` wired to a Cloudflare
 * service-binding Fetcher (the binding lives on `env`, not `process.env`, and a
 * same-zone public-URL fetch is rejected with CF error 1042). Takes precedence
 * over `VGI_WORKER_SHARED_STORAGE`.
 *
 * A bare `FunctionStorageCfDo` is wrapped in {@link ExternalizingStorage}, as
 * the env-selected one is, so every process writes the same enveloped format;
 * the blob vendor comes from `VGI_BLOB_VENDOR_URL` in `process.env` when there
 * is one. On Cloudflare Workers, where the vendor's URL and token are `env`
 * bindings, wrap it yourself first --
 * `setStorage(wrapStorageFromEnv(cfDo, { maxValueBytes: MAX_VALUE_BYTES, env }))`
 * -- and it is used as given. Any other backend is used as given.
 */
export function setStorage(impl: FunctionStorage): void {
  _resolved =
    (impl as { storageKind?: string }).storageKind === "cloudflare-do"
      ? wrapStorageFromEnv(impl, { maxValueBytes: (impl as { maxValueBytes?: number }).maxValueBytes })
      : impl;
}

/** Default FunctionStorage instance. Backend is selected via env on first access. */
export const storage: FunctionStorage = new Proxy(
  {} as FunctionStorage,
  {
    get(_t, prop, _r) {
      const inst = getDefaultStorage() as any;
      const v = inst[prop];
      return typeof v === "function" ? v.bind(inst) : v;
    },
  },
);

// ============================================================================
// Helpers
// ============================================================================

/** bun:sqlite needs Buffer for blob params */
function bufferArg(data: Uint8Array): Buffer {
  return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
}
