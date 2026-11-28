# Migration guide

## 0.52.4 — Cloudflare workers without storage work again

No API change. Since 0.51.0 every table function call resolved the default
`FunctionStorage` when it built its `BoundStorage`, whether or not the function
used storage. On workerd that default is SQLite, which throws
("FunctionStorageSqlite requires Node.js or Bun"), so a Cloudflare worker that
never called `setStorage` failed its first query. The backend is now resolved
on the first storage call.

## 0.52.3 — compiled workers, direct S3/GCS storage, secret scopes

Requires the `@query-farm/vgi-rpc` ^0.30.3 peer. The wire protocol stays 3.4.

- Compiled workers (`bun build --compile`) build without the optional
  `@aws-sdk/client-s3`, `@aws-sdk/s3-request-presigner` and
  `@google-cloud/storage` packages; with them installed, the binary bundles
  them. 0.52.2 with vgi-rpc 0.30.2 failed with
  `Could not resolve: "@aws-sdk/client-s3"`.
- Direct S3/GCS storage (`VGI_STORAGE_BACKEND=s3|gcs`) works. In 0.52.2 the
  factory was tree-shaken out of the published dist, so those backends
  reported "is not available here"; it is now registered explicitly.
- Secret scopes follow DuckDB 2.0.1's authority boundary
  ([duckdb#28684](https://github.com/duckdb/duckdb/pull/28684)): an
  authority-only scope like `snmp://host` no longer covers
  `snmp://host:161` or `snmp://host2`, and `s3://bucket` no longer covers
  `s3://bucket-evil/`. Matching is tested against 3,025 vectors generated
  from DuckDB's C++.

## 0.52.2 — storage timeouts, direct S3/GCS storage, protocol negotiation

Requires the `@query-farm/vgi-rpc` ^0.30.2 peer (`storageFetch` and
`storageStallTimeoutMsFromEnv` are new exports). The wire protocol stays 3.4.

- Storage HTTP uses a 30 s connect timeout and a 30 s stall timeout, never a
  whole-transfer deadline, with 3 attempts
  (`VGI_RPC_STORAGE_STALL_TIMEOUT_SECONDS`).
- Self-hosted workers can store directly in object storage:
  `VGI_STORAGE_BACKEND` = `vendor` | `s3` | `gcs` | `none`, with
  `VGI_STORAGE_S3_*` / `VGI_STORAGE_GCS_*` (see the README). The optional
  `@aws-sdk/client-s3`, `@aws-sdk/s3-request-presigner` and
  `@google-cloud/storage` peers are needed only for those backends.
- Protocol version negotiation (PROTOCOL_VERSIONS_V1): workers advertise
  `VGI-Protocol-Versions` and refuse an unsupported version with
  `protocol_version_unsupported`.
- Haybarn 2.0.1rc3 is required for the 3.4 extension.

## 0.52.0 — vgi.v3 / 3.4.0 upload URLs v2

Requires the `@query-farm/vgi-rpc` ^0.30.0 peer.

Protocol 3.4.0 is a minor bump of `vgi.v3`; peers match exact major and minor,
so a 3.4 worker needs the 3.4 extension (and the reverse). The `vgi.v3` method
surface and hash are unchanged; what changed is vgi-rpc's client-upload path:

- `__upload_url__/init` takes `uploads: list<struct<size, sha256>>` (one entry
  per upload) instead of `count`, and returns `upload_headers` for each PUT.
  Workers advertise `VGI-Upload-URL-Support: 2`; a v1 (`true`) peer is refused.
- Request pointers must carry `vgi_rpc.location.sha256`; the worker verifies
  the uploaded bytes against it before decoding.
- A custom `UploadUrlProvider` passed to `serveVgiWorker` / `createVgiFetch`
  implements `generateUploadUrl(size, sha256Hex)` and may return `headers`
  (see vgi-rpc's large-payloads guide). The blob-vendor provider wired from
  `VGI_BLOB_VENDOR_URL` already does, through the sized `/v1/blobs/put`.

## 0.51.0 — FunctionStorage sharding, sealing and aggregate state

- **`FunctionStorage` gained `stateGetMany` / `statePutMany`** (required) and an
  optional `forShard(shardKey)`. A custom backend must implement the two batched
  methods; implement `forShard` only if it partitions by attach.
- **`BoundStorage` takes a fourth constructor argument, `shardKey`** (default
  `""`). Framework code passes `shardKeyOf(request.bind_call)`; user code that
  builds its own `BoundStorage` for a request should do the same, or its calls
  land on the anonymous shard on the Cloudflare DO.
- **`cloudflare-do` now works**: every call carries the attach's
  `att-<uuid hex>` shard (it used to send `""`, which the DO rejects with 400).
  A call bound to no ATTACH goes to `loc-anon`.
- **Framework payloads are sealed.** `FrameworkNS.BUFFERING_INIT` and the
  aggregate bind context are stored as sealed framework payload v1; values
  written by an older release do not open (`StoragePayloadError`). Executions
  are short-lived, so nothing needs migrating; do not mix releases inside one
  running query. The stored buffered init no longer carries the attach or
  transaction values (the process/combine requests do).
- **The buffered init is persisted by the init handler**, not by the function's
  `globalInit` (only the handler holds the signing key). A test that called
  `func.globalInit()` and then expected a `BUFFERING_INIT` row should call
  `persistBufferingInit(request, response, signingKey)`.
- **Aggregate state moved from `os.tmpdir()/vgi-agg` to `FunctionStorage`.**
  `VGI_AGG_STATE_DIR` is ignored, and `getExecutionState` / `setExecutionState`
  / `persistGroupStates` / `deleteExecutionState` are removed. Secret values are
  no longer written anywhere; as documented, `update` / `combine` / `finalize`
  (and `initialState` / `combine` when called from them) see empty `secrets` —
  only `onBind` sees them. The aggregate destructor now clears the whole
  execution, as vgi-python's does.
- **Seal key material** is the UTF-8 bytes of `VGI_SIGNING_KEY` as configured
  (the cross-SDK v1 rule), not the 32 hex-decoded bytes the state tokens use.
  `serveVgiWorker` / `createVgiWorkerFetch` do this for you (and now also accept
  `signingKey` as the hex string). A Cloudflare Worker calling `createVgiFetch`
  with decoded bytes should also pass `storageSealKey: env.VGI_SIGNING_KEY` so
  its payloads match other SDKs'; without it the decoded bytes are used.
- `aggregateHandlers(registry, signingKey?, attachSecretKey?, storageSealKey?)` and
  `tableBufferingHandlers(...)` — new optional arguments (wired by `buildVgiService`).
- The default SQLite state directory is created `0700`.

## Unreleased — vgi.v3 / 3.3.0 write path

Also part of protocol 3.3.0 (the version stays 3.3.0; the `vgi.v3` hash
changes, so the matching extension is required):

- **`catalog_table_scan_function_get` is removed.** `catalog_table_scan_branches_get`
  is the only scan-discovery RPC, and a worker must answer it. Nothing changes
  for catalog authors: `CatalogInterface.tableScanFunctionGet` keeps working,
  answered as a one-branch `tableScanBranchesGet` reply (the default). The
  client's `VgiClient.tableScanFunctionGet` is removed with the RPC; use the new
  `VgiClient.tableScanBranchesGet(attach, schemaPath, name, atUnit?, atValue?, tx?)`,
  which decodes the reply into `{ branches: ScanBranchInfo[], requiredExtensions }`
  (`decodeScanBranchesResult` is exported for raw replies).
- **`catalog_table_create` replies `created: bool`.** `CatalogInterface.tableCreate`
  may now return a boolean: return **`false` when `onConflict` is `IGNORE`
  (`IF NOT EXISTS`) and the table already existed**, leaving it unchanged.
  `true` or nothing means this call created it, so existing catalogs keep
  working, but one that returns nothing for an existing table makes
  `CREATE TABLE IF NOT EXISTS ... AS SELECT` insert its rows into that table.
  Anything but a boolean or nothing is refused. `VgiClient.tableCreate` now
  resolves to the `created` flag.
- **`write_options` carries only `result_mode`.** `on_conflict` and
  `on_conflict_columns` were removed from the batch: DuckDB rewrites every
  `INSERT ... ON CONFLICT` and `INSERT OR REPLACE` into a MERGE before the
  catalog sees it, so a write function only ever received `"throw"` and `[]`.
  `WriteOptions.onConflict` / `onConflictColumns` remain, deprecated, with
  those constant values. MERGE and `INSERT ... ON CONFLICT` on a VGI table are
  emulated by the extension, one write call per MERGE action (atomic only on a
  transactional attach, and they need a rowid).
- `encodeScanFunctionResult` / `decodeScanFunctionResult` are exported from the
  package root, for hand-written catalogs that inline a table's functions.

## Unreleased — vgi.v3 / 3.3.0 table function visibility

Protocol 3.3.0 is a minor bump of `vgi.v3`; peers match exact major and minor,
so this SDK requires the matching 3.3 VGI extension (upgrade both together).

- **`FunctionInfo.visibility`** (nullable utf8): `"public"` (also what
  null/absent means) or `"table_only"`. A `table_only` function is sent only so
  DuckDB knows the capabilities of a table's scan or write function
  (projection/filter pushdown, rowid, `has_finalize`, required secrets, ...);
  it is absent from `duckdb_functions()` and cannot be called from SQL.
  Exported as `FUNCTION_VISIBILITY_PUBLIC` / `FUNCTION_VISIBILITY_TABLE_ONLY`
  (type `FunctionVisibility`).
- **Every table scan and write function is now sent.** `ReadOnlyCatalogInterface`
  lists each function a `TableDescriptor` names (`function`, `insertFunction`,
  `updateFunction`, `deleteFunction`) even when no schema declares it in
  `functions`: such a function is listed in its table's schema. Previously an
  unlisted scan ran with every capability off (a rowid table failed with
  "Virtual columns require projection pushdown") and an unlisted write
  function lost `has_finalize`. Listing the scan in `functions` just to get its
  capabilities is no longer necessary.
- **User-visible: scans and write functions leave `duckdb_functions()`.** Write
  functions are always `table_only`, even when a schema also declares them. A
  table's scan is `table_only` unless the table sets the new
  **`exposeScan: true`** or a schema declares the function in `functions`
  (then it is public and callable, as before).
- **Hand-written `CatalogInterface` subclasses must list their tables'
  functions.** The 3.3 extension refuses (BinderException) a table whose scan
  or write function no listing carries, instead of silently scanning with
  every capability off. Return them from `schemaContentsFunctions`, built with
  the new `functionInfoFor(fn, schemaPath, FUNCTION_VISIBILITY_TABLE_ONLY)`
  (see `examples/versioned-tables-common.ts`). A `FunctionInfo` without
  `visibility` stays public.

## Unreleased — vgi.v3 / 3.2.0 filtered scan planning

Protocol 3.2.0 is a minor bump of `vgi.v3`; peers match exact major and minor,
so upgrade the VGI extension and workers together. A worker needs no code
changes unless it opts in. See the protocol spec,
[`docs/protocol/scan-planning.md`](https://github.com/Query-farm/vgi-python/blob/main/docs/protocol/scan-planning.md).

- **`scan_planning` on tables.** `TableDescriptor.scanPlanning` (and
  `TableInfo.scan_planning`) is `"bind"` (default, 3.1 behaviour) or
  `"filtered"`. A filtered table's client defers
  `catalog_table_scan_branches_get` until it has collected the query's
  predicates on that table. A filtered table declares `columns`, not a
  `function`: it must not inline `scan_function` (rejected when served, along
  with unknown values). A `TableInfo` without `scan_planning` is served as
  `"bind"`.
- **Planning hook.** `CatalogInterface.tableScanBranchesPlan(attach, schemaPath,
  name, atUnit, atValue, tx, pushdownFilters)` is now what the worker calls for
  every `catalog_table_scan_branches_get`. Its default ignores the filters and
  returns `tableScanBranchesGet`, so existing overrides keep working.
  `pushdownFilters` is a `ScanPlanningFilters` (or null when none were sent):
  `raw` holds the filter v2 snapshot bytes, `decode()` resolves the table's
  declared columns through `tableGet` and returns `PushdownFilters`, and
  `mayMatch(statistics)` returns false only when the predicates provably exclude
  every row a candidate (file, partition) with those min/max/null statistics
  could hold. `filtersMayMatch(decoded, statistics)` is the synchronous form.
  Every predicate is advisory; never drop a candidate that could match.
- **Zero branches** from `buildScanBranchesResult([])` means "no rows" for a
  filtered table (still an error for a `"bind"` table).
- **Branch statistics.** `ScanBranchInput.rowCount` (cardinality estimate) and
  `ScanBranchInput.columnStatistics` (`ColumnStatistics[]`, or a
  `serializeColumnStatistics` payload) let the client prune a branch whose
  statistics contradict the query. Statistics are conservative claims: omit a
  column rather than guess.
- **Exports.** The package root exports `ScanPlanningFilters`,
  `filtersMayMatch`, `validateScanPlanning`, `SCAN_PLANNING_BIND`,
  `SCAN_PLANNING_FILTERED`, `SCAN_PLANNING_MODES` and the `ScanPlanningMode` /
  `ScanCandidateStatistics` types; `./worker-cf` adds `buildScanBranchesResult`,
  `ScanPlanningFilters`, `filtersMayMatch` and the scan-planning constants.

## Unreleased — vgi.v3 constraint and column-expression fixes

- **Served nullability follows the constraint records.** A table is served with
  each Arrow field (descending into ordinary STRUCTs, never the `is_row_id`
  column) non-nullable exactly when a NOT_NULL or PRIMARY_KEY record names it.
  A non-nullable field no record names is now served nullable instead of
  failing; a record naming a nullable field serves it non-nullable. This applies
  to every serve path: descriptor tables, function-backed tables, `table_get`,
  `schema_contents_tables` and `catalog_contents`, for any `CatalogInterface`.
  `validateConstraintNullability` is deprecated (use `validateTableConstraints`).
- **Records are checked as DuckDB checks them at ATTACH**, with the table,
  constraint id and path in the error: owner table/schema, one-component schema
  paths, duplicate ids and (case-insensitive) declared names, ENFORCED + ALL_ROWS
  only, one PRIMARY KEY, resolvable paths (nested only for NOT_NULL), the native
  CHECK grammar (one numeric comparison over signed-integer/float columns and
  numeric literals), and foreign keys (same schema, MATCH SIMPLE, NO ACTION or
  RESTRICT, a referenced PRIMARY_KEY/UNIQUE record that exists).
  `constraintRecord()` refuses what it can check up front, including non-ENFORCED
  attestations and cross-schema foreign keys.
- **Constraint mutation.** DuckDB sends `ALTER TABLE ... SET/DROP NOT NULL` as
  `catalog_table_constraints_apply`. Implement `CatalogInterface.tableConstraintsApply`
  (and advertise `vgi.constraint.mutate.v1` from `catalogCapabilities()`). The
  default routes NOT NULL changes to the now-deprecated `tableNotNullSet` /
  `tableNotNullDrop`; such a catalog must serve the NOT_NULL records and rotate
  `definition_revision` itself.
- **Negotiation for custom catalogs.** `CatalogInterface.catalogCapabilities()`
  is advertised (and selected against the client's offer, with prerequisites)
  whenever `attach()` leaves `catalog_capabilities` unset. Use
  `constraintCapabilities({ create, mutate, enforce })` to build it.
- **CREATE TABLE with constraints** now reaches `tableCreate` as canonical
  `ConstraintDefinition` records when the catalog advertises
  `vgi.constraint.create.v1` + `vgi.constraint.enforce.v1`; the catalog must
  enforce each one. The example in-memory catalogs store no rows and still
  refuse constrained CREATE TABLE.
- **Generated columns** are checked against DuckDB's rules (VIRTUAL, nullable,
  boolean/signed-integer/utf8, the bounded scalar grammar). The legacy
  `generated_expression` key is translated to the canonical pair when served.
- **Defaults** from `TableDescriptor.defaults` are served as canonical
  `vgi.column.default.v1` for a string literal on a utf8 column or a boolean on
  a boolean column; numeric defaults keep the legacy `default` key, because
  DuckDB displays a canonical numeric default as a folded cast
  (`CAST(0 AS BIGINT)`) in `duckdb_columns()`.
- **Exports.** The package root, `./client` and `./worker-cf` export the record
  codecs: `encode`/`decodeCatalogCapabilities`, `catalogCapabilities`,
  `selectCatalogCapabilities`, `defaultClientCapabilities`,
  `encode`/`decodeSqlExpression` and `sqlExpression(sql, schemaPath)`,
  `generatedExpressionMetadata`, `defaultExpressionMetadata`,
  `canonicalIndex(...)`, `constraintRecord` / `readConstraintRecord`, the
  constraint change/snapshot/definition codecs, and the `MacroOverload` codec
  and type. `VgiClient.catalogAttach` sends `defaultClientCapabilities()` when no
  offer is given (pass `null` to send none).

## 0.47.0 — vgi.v3

This release adopts `vgi.v3` / `3.1.0`. Upgrade the VGI extension and worker SDKs
together; it cannot serve requests from a `vgi.v2` extension. Keep 0.46.x for
existing v2 installations. DuckDB 1.5 and 2.0 adapters can use the same v3 wire
contract; each adapter still determines which engine features it supports.

The combined contract adds raw column paths, canonical column-expression
payloads, nullable default schemas, macro overload families, column metadata,
typed catalog options and constraints, prepared-query parameter metadata,
scalar-projection negotiation, scan repeatability, and exact scan-distribution
metadata. Capabilities remain
provider-specific: adopting the records does not advertise every operation or
enable automatic whole-query pushdown.

Split-capable table functions may now return `keyValue`, `rangeIndex`, and
`columnBounds` on each `ScanSplit`, together with `keyGrouping`,
`rangePartitioning`, and `locations` on `PlanResult`. The package exports the
typed `FieldPath`, `TransformSpec`, `KeyGrouping`, `RangeKey`, and
`RangePartitioning` codecs used to construct the serialized plan-level values.
See `examples/splits.ts` (`split_partitioned`) for a complete identity-key and
range-partitioned producer. These are exact distribution claims: do not derive
them from approximate bounds or Hive directory names alone.

Use the exported generated records and schema codecs when implementing a custom
provider. Column expressions carry encoded SQL context rather than an untyped
string, macros describe overload families, and absence of a default schema is
preserved. Unsupported optional operations should retain their structured
decline behavior. The minimum RPC peer is `@query-farm/vgi-rpc` 0.29.2.

## 0.26.0 — the landing surface moved here from `@query-farm/vgi-rpc`

`GET {prefix}/` and `GET {prefix}/vgi-client.js` are now served by this package
rather than by `@query-farm/vgi-rpc`, and `LandingInfo` is exported from here.

### Why

vgi-rpc is generic RPC over Arrow. It depends on nothing in this package, yet it
vendored the shared `landing.html` — a page whose entire vocabulary is catalogs,
schemas, tables, functions and macros — together with a **compiled browser bundle
of this package's client**. That put a build artifact of the higher layer inside
the lower one, and cost every vgi-rpc consumer 911 KB of a 1269 KB bundle whether
or not they served a VGI page. vgi-rpc's bundle is 358 KB after the move.

vgi-python never had this problem: its landing surface is in `vgi/http/`, and
`vgi_rpc/http/` carries neither asset. The TypeScript port was the outlier.

### What to change

Nothing, if you use `serveVgiWorker` or `createVgiFetch` — they wire it up.

If you call `createHttpHandler` from `@query-farm/vgi-rpc` directly and passed
`landingInfo`, that option is gone. Contribute the surface instead:

```ts
import { createLandingRoutes } from "@query-farm/vgi";

const handler = createHttpHandler(protocol, {
  // ...
- landingInfo: { name: "my-worker", doc: "…", version: "1.0.0" },
+ extraRoutes: createLandingRoutes({ name: "my-worker", doc: "…", version: "1.0.0" }),
+ enableLandingPage: false,   // drop vgi-rpc's generic RPC-endpoint page
});
```

Import `LandingInfo` from `@query-farm/vgi` (or `@query-farm/vgi/worker-cf`)
rather than from `@query-farm/vgi-rpc`.

`extraRoutes` is generic and carries no VGI knowledge — it is a GET route hook
consulted after the OAuth browser-redirect branch and before the generic landing
page and the 404.

### Worth knowing: these routes are public without PKCE

vgi-rpc gates GET pages on `authenticate && pkceConfig`, and a non-browser caller
that fails auth falls through to page serving. So unless the worker configures the
OAuth PKCE flow, the landing page and the client bundle are served to anyone. This
is unchanged by the move — the surface sits exactly where it did — but it is easy
to assume otherwise. `vgi-rpc-python` is stricter and answers 401.

## 0.25.x → 0.26.0 — `createVgiFetch` requires `landingInfo`

`landingInfo` on `createVgiFetch` (`@query-farm/vgi/worker-cf`) is now
**required**, and omitting it throws at construction instead of type-checking.

### Why

It was optional, and the fallback was silent. A Cloudflare worker built without
it served vgi-rpc's generic "this is an RPC endpoint" placeholder at `GET /` —
about 2 KB, no catalog tree, no "Explore in Cupola" link, no `ATTACH` snippet —
and 404'd `GET /vgi-client.js`, the browser client that page imports to read the
catalog. The worker's RPC surface was completely fine, so nothing failed, no
test caught it, and the only symptom was a page that looked like a stub.
`vgi-open-meteo` shipped that way and nobody noticed until the page was opened
next to a vgi-python worker's.

`serveVgiWorker` was never exposed to this: it takes `name`/`doc`/`version` as
required options and builds `landingInfo` itself. The asymmetry between the two
entries was the whole bug, so the CF entry now demands the same information.

### What to change

```ts
const handler = createVgiFetch({
  protocol: { registry, catalogInterface },
  signingKey,
  prefix: "",
  serverId: "my-worker",
+ repositoryUrl: "https://github.com/me/my-worker",   // optional, linked from the page
+ landingInfo: {
+   name: "my-worker",
+   doc: "One line on what this worker serves.",
+   version: "1.0.0",
+ },
});
```

`name`, `doc`, and `version` are what the page's header and status document
show; `doc` should be a single line.

### Known issue this does not fix

On workerd the server stamps `X-VGI-Content-Encoding: gzip` (the Cloudflare edge
re-gzips a standard `Content-Encoding`, so the label has to move). The vendored
browser client bundle does not yet decode that header, so the landing page on a
Cloudflare-deployed worker renders but reports "Could not load worker metadata".
Fixing it means rebuilding the bundle in `vgi-web-frontend` and re-vendoring it
into `vgi-rpc-typescript` and `vgi-python`; it affects every CF-deployed VGI
worker regardless of language.

## 0.2.0 → 0.3.0 — peer dependencies

`@query-farm/apache-arrow` and `@query-farm/vgi-rpc` moved from regular
`dependencies` to **`peerDependencies`**. The SDK already bundles both as
`--external` (consumer-provided) in its build, so they were never meant to ship a
second, SDK-private copy.

### What changed for consumers

- **Install both peers directly**, at these ranges:

  ```bash
  npm install @query-farm/apache-arrow@^21.1.1 @query-farm/vgi-rpc@^0.7.5
  # or: bun add @query-farm/apache-arrow @query-farm/vgi-rpc
  ```

  (Plus `@query-farm/vgi` itself.) Most consumers already depend on these
  transitively; making them peers just makes the requirement explicit and
  guarantees a **single shared instance** of each.

- **Why this matters — the `vgi-rpc` `Protocol` clash.** When the SDK carried its
  own copy of `@query-farm/vgi-rpc` and a consumer *also* imported the package
  directly — e.g. calling `createHttpHandler` from their own HTTP entry — npm/bun
  could install two copies. That yields two separate `Protocol` type declarations,
  and TypeScript treats the two as incompatible, producing confusing "type X is not
  assignable to type X" compile errors at the boundary. A single peer-provided
  instance eliminates the duplicate-type error.

- **Action:** if you see duplicate-type errors around `Protocol`,
  `createHttpHandler`, or Arrow types after upgrading, dedupe — ensure exactly one
  copy of each peer is installed (`npm ls @query-farm/vgi-rpc @query-farm/apache-arrow`
  / `bun pm ls`).

This release has **no API or type-representation changes** — only the dependency
shape.

## 0.1.x → 0.2.0 — the type-handling break

A pre-1.0 breaking change standardizes how columnar values are represented as JS
values in and out of every function. The representation is now uniform across both
Arrow backends (arrow-js for Node/Bun, flechette for Workers/browser) and symmetric
across reads and writes: a value read from a column rebuilds into the same column.

See the **Type representations** section of the [README](./README.md) for the full
per-type table and the typed author API.

### What changed for consumers

- **`date32` / `date64` columns are now JS `Date` in *and* out by default.**
  Previously dates were inconsistent — a day-number went *in* but a `Date` came back
  *out*. Both directions are now `Date` under the default `rich` representation.
- **Reads return rich values.** `iterRows`, scalar `compute` inputs, and
  setting/secret reads all surface the `rich` value for their column type.
- **Non-date temporal types are lossless `bigint` raw units.** `time64`,
  `timestamp[s/ms/us/ns]`, and `duration[s/ms/us/ns]` are the exact `bigint` count in
  their declared unit — never a `Date`, never narrowed, no precision loss.
- **Decimals are unscaled `bigint`.** A `decimal(18, 2)` value of `123.45` is the
  bigint `12345n`. Apply the scale yourself; the precision/scale travel with the
  column type.
- **Codecs validate and throw.** Invalid or lossy input (non-integer where an integer
  is required, a `bigint` that overflows the declared width or the safe-integer range,
  an out-of-range `Date`, the wrong byte count for a `fixedSizeBinary`) raises a clear
  `codec[<type>]: …` `TypeError` at build time instead of corrupting the wire data.
- **Opt into `repr: 'raw'`** on `defineScalarFunction` for branded, unit-tagged raw
  units everywhere. In raw mode `date32`/`date64` are the plain day-number /
  ms-`bigint` (branded `Date32` / `Date64Ms`) rather than a `Date`.

### The common case: dates

```ts
// BEFORE (old, inconsistent): wrote a day-number, read back a Date.
returns: dateDay,
compute: () => [20000],                 // 20000 days since epoch

// AFTER (rich, default): write a Date, read a Date — symmetric.
returns: dateDay,
compute: () => [new Date("2024-10-19")],

// AFTER (raw): opt in to the branded day-number.
returns: dateDay,
repr: "raw",
compute: () => [asDate32(20000)],       // branded number, not a Date
```

### Checklist

1. Find every `date32` / `date64` column you write from a function and change
   day-numbers / ms-integers to `Date` (or set `repr: 'raw'` and wrap with
   `asDate32` / `asDate64Ms`).
2. Confirm `timestamp` / `time64` / `duration` producers emit `bigint` in the
   declared unit, and consumers read `bigint` (not `Date`).
3. Confirm decimal producers emit the **unscaled** integer as a `bigint`.
4. Run your tests — codec validation now throws on values it previously coerced.
