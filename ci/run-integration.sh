#!/usr/bin/env bash
# Copyright 2025, 2026 Query Farm LLC - https://query.farm
#
# Run the canonical Query-farm/vgi integration sqllogictest suite against the
# TypeScript (bun) example workers, using a prebuilt standalone
# `haybarn-unittest`. CI uses a matching development build; local standalone
# runs default to the signed community extension. See ci/README.md.
#
# Ported from vgi-go / vgi-python, which share this harness verbatim apart from
# the worker wiring. The TypeScript differences:
#   * The "worker binaries" are the `bin/vgi-example-*` bash wrappers that exec
#     `bun run examples/<entry>.ts`. HTTP is a SEPARATE entry point per catalog
#     (`bin/vgi-example-*-http-worker`) rather than a `--http` flag, so
#     boot_http_worker takes the http binary directly and passes no arguments.
#   * VGI_BUN_CONDITIONS selects the Arrow backend (unset = arrow-js,
#     "flechette" = flechette). It is read by the bin/ wrappers, so this script
#     only has to let it through the environment — CI runs the whole lane twice,
#     once per backend.
#   * There is no simple_writable / bad-protocol / bad-enum fixture worker in
#     the TypeScript port, so those tests skip via their `require-env` gates
#     (accounted for explicitly below — see EXPECTED_SKIP_REASONS).
#
# ── Why this exists (the bug it replaces) ────────────────────────────────────
# The previous integration job set LOCAL_EXTENSION_REPO to the community repo
# *globally*. `vgi` is not autoloadable, so it installed fine from there; but
# `httpfs` IS autoloadable, so DuckDB's CheckRequire took the autoinstall branch
# and issued `INSTALL httpfs FROM '<community repo>'`, which 404s. A failed
# `require` is a silent SKIP_TEST, and the per-file runner counted a skip as a
# pass. 261 of 286 test cases were skipping while CI reported "passed: 280".
# The fix, inherited from the sibling repos: scope the community repo to `vgi`
# only (rewriting each `require` into an explicit signed INSTALL+LOAD, deps FROM
# core) and *account for every skip* — see summarize_run below.
#
# Required environment:
#   VGI_SRC           path to a Query-farm/vgi checkout (contains test/sql/integration)
#   HAYBARN_UNITTEST  path to the haybarn-unittest binary
# Optional:
#   BIN_DIR           dir holding the worker wrappers (default: $REPO/bin)
#   TRANSPORT         http | stdio | launch | vendor | s3 (default: http)
#                     vendor = the http lane with everything externalized
#                     through a fake blob vendor, plus test/sql/external_storage
#                     (see "The vendor lane" below)
#                     s3 = the same lane and test files, unchanged, with the
#                     worker on direct S3 storage (VGI_STORAGE_BACKEND=s3)
#                     against an S3-compatible endpoint the caller runs:
#                     VGI_S3_LANE_ENDPOINT, VGI_S3_LANE_BUCKET,
#                     VGI_S3_LANE_ACCESS_KEY_ID, VGI_S3_LANE_SECRET_ACCESS_KEY
#                     (optional VGI_S3_LANE_SESSION_TOKEN, VGI_S3_LANE_CHECKSUM)
#   VGI_BUN_CONDITIONS  Arrow backend for the bun workers (unset | flechette)
#   EXTRA_EXCLUDES    extra integration-relative paths to drop from staging
#                     (space-separated; used for tests that are version-skewed
#                      against the *prebuilt* community extension)
#   MIN_EXECUTED      floor on executed test cases (default: per-transport, below)
#   RUNNER_LINKS_EXTENSIONS  1 uses the native runner's linked extensions and disables installs
#   PREPROCESS        1 (default) rewrites every `require` gate into a signed
#                     INSTALL+LOAD for the standalone runner; 0 leaves the gates
#                     alone (still injecting LOAD httpfs on the http lane) — use
#                     with a from-source `unittest`, which links the extensions
#                     statically and has no published build to install from
#   STAGE             scratch dir for the preprocessed test tree (default: mktemp)
set -uo pipefail

: "${VGI_SRC:?path to a Query-farm/vgi checkout}"
: "${HAYBARN_UNITTEST:?path to the haybarn-unittest binary}"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
BIN_DIR="${BIN_DIR:-$REPO/bin}"
STAGE="${STAGE:-$(mktemp -d)}"
TRANSPORT="${TRANSPORT:-http}"
PREPROCESS="${PREPROCESS:-1}"
if [ "${RUNNER_LINKS_EXTENSIONS:-0}" = "1" ]; then
  PREPROCESS=0
fi
INTEGRATION="$VGI_SRC/test/sql/integration"
[ -d "$INTEGRATION" ] || { echo "::error::no test/sql/integration under VGI_SRC=$VGI_SRC"; exit 1; }

# The example worker wrappers (they exec `bun run examples/<entry>.ts`).
WORKER="$BIN_DIR/vgi-example-worker"
HTTP_WORKER="$BIN_DIR/vgi-example-http-worker"
VERSIONED="$BIN_DIR/vgi-example-versioned-worker"
VERSIONED_HTTP="$BIN_DIR/vgi-example-versioned-http-worker"
VERSIONED_TABLES="$BIN_DIR/vgi-example-versioned-tables-worker"
VERSIONED_TABLES_HTTP="$BIN_DIR/vgi-example-versioned-tables-http-worker"
ATTACH_OPTIONS="$BIN_DIR/vgi-example-attach-options-worker"
ATTACH_OPTIONS_HTTP="$BIN_DIR/vgi-example-attach-options-http-worker"
SIMPLE_WRITABLE="$BIN_DIR/vgi-example-simple-writable-worker"
# The txfix writable-table / transaction-hook fixture (examples/writable-tx-worker.ts);
# its http wrapper adds --http.
WRITABLE_TX="$BIN_DIR/vgi-example-writable-tx-worker"
WRITABLE_TX_HTTP="$BIN_DIR/vgi-example-writable-tx-http-worker"

# database_worker/package.sh needs a real stdio executable even when the main
# integration lane attaches over HTTP. It uses the lane's Arrow backend.
if [ -z "${VGI_DATABASE_PACKAGE_WORKER:-}" ]; then
  export VGI_DATABASE_PACKAGE_WORKER="$WORKER"
fi
for b in "$WORKER" "$HTTP_WORKER" "$VERSIONED" "$VERSIONED_HTTP" \
         "$VERSIONED_TABLES" "$VERSIONED_TABLES_HTTP" \
         "$ATTACH_OPTIONS" "$ATTACH_OPTIONS_HTTP" "$WRITABLE_TX" "$WRITABLE_TX_HTTP"; do
  [ -x "$b" ] || { echo "::error::missing worker wrapper $b"; exit 1; }
done
command -v bun >/dev/null 2>&1 || { echo "::error::bun not on PATH (the workers exec it)"; exit 1; }

# ---------------------------------------------------------------------------
# Stage a preprocessed copy of the suite. preprocess-require.awk rewrites each
# `require <ext>` gate into a signed INSTALL+LOAD so the standalone runner
# (which links none of these extensions) can run them: `vgi` FROM community,
# everything else FROM core. On the http lane it also injects `LOAD httpfs`
# before each worker ATTACH, which the prebuilt binary needs before it can bind
# `ATTACH ... (TYPE vgi, LOCATION 'http://...')`.
# ---------------------------------------------------------------------------
#
# EXCLUDED holds integration-relative paths and is the single source of truth
# for "not in scope": a file that is not staged cannot run, and the runner is
# pointed at the staged tree with `--test-dir` (see below), so this list is the
# only place scope is decided.
# ---------------------------------------------------------------------------
# Out of scope on every lane (mirrors the Makefile's TEST_PATTERNS, same reasons):
#   writable/ — the opt-in generic writable catalog (VGI_WORKER_ENABLE_WRITABLE);
#     the TypeScript port has no fixture worker for it.
#   schema_reconcile.test — writable-style fixture, likewise not ported.
#   table_in_out/echo/nested_type_combinations.test — segfaults the prebuilt
#     standalone runner (a property of that C++ build, not the worker, which
#     passes it against a locally-built unittest). Same drop as vgi-go/-python.
#
# catalog/zero_count_bypass.test is NO LONGER excluded (removed 2026-08-21). The
# old reason ("broken upstream; its LIKE pattern matches set_kind=table AND
# set_kind=table_function ambiguously") correctly diagnosed a bug that has since
# been fixed centrally — the test now anchors on the field separator,
# LIKE '%set_kind=table,%'. Verified against this SDK's worker on subprocess,
# launch: and http: 23 assertions pass on each.
#
# table/constant_columns_types.test is NO LONGER excluded (removed 2026-09-19).
# Its reason, "arrow-js has no TIMESTAMP_NS", was never true: TIMESTAMP_NS
# passes on every lane. What the skip hid was wrong data -- DATE came back as
# 480510-12-09 (arrow-js) / 1970-01-01 (flechette), UUID as BLOB, and HUGEINT
# as raw bytes on flechette. Fixed; all 167 assertions pass on http (arrow-js),
# http (flechette) and launch:.
EXCLUDED=(
  'writable/*'
  'schema_reconcile.test'
  'table_in_out/echo/nested_type_combinations.test'
)
AWK_HTTP=0
if [ "$TRANSPORT" = "http" ] || [ "$TRANSPORT" = "vendor" ] || [ "$TRANSPORT" = "s3" ]; then
  AWK_HTTP=1
  # No http-lane exclusions. This block used to drop five tests, each with a
  # plausible reason, and all five reasons were wrong:
  #   * batch_index / order_preservation_modes — "batch_received log rows don't
  #     stream over HTTP (0 log rows)". Measured 199 rows; the scan really was
  #     collapsing to one connection, because this SDK's HTTP turn loop packed
  #     an entire producer stream into one response (fixed in vgi-rpc-ts).
  #   * filter_echo_partitioned — "asserts COUNT(DISTINCT worker_pid) > 1".
  #     That test moved to the transport-neutral conn= form; the reason was
  #     stale, not just wrong.
  #   * partitioned_sequence — inherited the same misdiagnosis.
  #   * dynamic_filter — real, and not this SDK's fault: every worker SDK's
  #     HTTP server discarded a continuation turn's tick metadata, so DuckDB's
  #     tightening Top-N filter never reached the worker. Fixed across the SDKs.
  # All five verified passing over HTTP on 2026-08-21. If you are tempted to add
  # an exclusion here, measure the claim first — every one of these was written
  # in good faith and none survived being checked.
fi

# Caller-supplied exclusions (integration-relative paths) — an escape hatch for a
# test that is skewed against a particular published extension build. CI sets it
# to nothing: every real exclusion belongs in EXCLUDED above, next to its reason.
for p in ${EXTRA_EXCLUDES:-}; do
  EXCLUDED+=("${p#./}")
done

FIND_SKIP=()
for p in "${EXCLUDED[@]}"; do FIND_SKIP+=(-not -path "./$p"); done

echo "Staging tests into $STAGE (transport=$TRANSPORT, preprocess=$PREPROCESS) ..."
mkdir -p "$STAGE/test/sql/integration"
( cd "$INTEGRATION"
  find . -name '*.test' ${FIND_SKIP[@]+"${FIND_SKIP[@]}"} | while read -r f; do
    mkdir -p "$STAGE/test/sql/integration/$(dirname "$f")"
    awk -v http="$AWK_HTTP" -v install="$PREPROCESS" \
        -f "$HERE/preprocess-require.awk" "$f" > "$STAGE/test/sql/integration/$f"
  done )
# Database-worker packaging tests resolve their fixture relative to the staged
# test root, so stage the shared support assets alongside the SQL files.
if [ -d "$VGI_SRC/test/support" ]; then
  cp -R "$VGI_SRC/test/support" "$STAGE/test/support"
fi
# The vendor lane also runs the externalization suite. The s3 lane does not:
# every test/sql/external_storage file asserts on the fake vendor's counters
# (read_json_auto('${VGI_BLOB_VENDOR_URL}/__stats__')) and is gated on
# VGI_BLOB_VENDOR_URL, so against S3 all of them would skip.
if [ "$TRANSPORT" = "vendor" ]; then
  EXTERNAL_STORAGE="$VGI_SRC/test/sql/external_storage"
  [ -d "$EXTERNAL_STORAGE" ] || { echo "::error::no test/sql/external_storage under VGI_SRC=$VGI_SRC (needs vgi >= f9e5df3)"; exit 1; }
  mkdir -p "$STAGE/test/sql/external_storage" "$STAGE/test/sql/external_storage_server_env"
  for f in "$EXTERNAL_STORAGE"/*.test; do
    # A file declaring `# server-env: NAME=VALUE` needs its own worker started
    # with that environment (vgi scripts/run_tests.py applies it per file), so
    # it is staged apart and run against a dedicated server below.
    dest="$STAGE/test/sql/external_storage"
    grep -q '^#[[:space:]]*server-env:' "$f" && dest="$STAGE/test/sql/external_storage_server_env"
    awk -v http=1 -v install="$PREPROCESS" -f "$HERE/preprocess-require.awk" "$f" \
      > "$dest/$(basename "$f")"
  done
fi
STAGED=$(find "$STAGE/test/sql" -name '*.test' | wc -l | tr -d ' ')
echo "Staged $STAGED test files."

# `--test-dir $STAGE` makes the runner discover *and* chdir to the staged tree.
# It is required, not cosmetic: a from-source `unittest` bakes DUCKDB_ROOT_DIRECTORY
# in at compile time and would otherwise silently run the build's own source tree,
# ignoring every exclusion and every rewrite made above.
UNITTEST_ARGS=(--test-dir "$STAGE")
# `--test-config`: without one, DuckDB's sqllogictest runner turns any error
# whose text contains "HTTP" or "Unable to connect" into a SKIP (exit 0), and
# over the HTTP transport EVERY worker error contains "HTTP" -- so this lane
# reported real failures as skips, and the skip accounting below never saw
# them (they are not `require` skips with a reason). The config ships with the
# extension checkout this lane already uses (Query-farm/vgi
# test/configs/no_error_skip.json). Required, not optional: a checkout without
# it would silently bring the masking back. Do not replace it with
# `"skip_error_messages": []` -- the runner cannot parse an empty list.
TEST_CONFIG="${TEST_CONFIG:-$(cd "$VGI_SRC" && pwd)/test/configs/no_error_skip.json}"
[ -f "$TEST_CONFIG" ] || { echo "::error::no sqllogictest config at TEST_CONFIG=$TEST_CONFIG"; exit 1; }
UNITTEST_ARGS+=(--test-config "$TEST_CONFIG")
# The http workers are booted with the same cwd, because copy_from/copy_to hand
# the worker a relative `__TEST_DIR__` path (duckdb_unittest_tempdir/<pid>/…)
# that only resolves if the worker shares DuckDB's working directory.
RUN_CWD="$STAGE"

# Force the C++ extension's init_global RPC to run synchronously so multi-conn
# parallel-init tests observe the worker's real max_workers (mirrors the Makefile).
export VGI_SYNC_INIT_GLOBAL=1

# The example worker implements the secret-lookup conformance fixtures
# (vgi docs/secret_lookup_fixtures.md, examples/secret_lookup.ts), so opt in to
# secret/secret_lookup_*.test on every lane.
export VGI_SECRET_LOOKUP_FIXTURES=1

# examples/writable-tx-worker.ts implements the writable-table and
# transaction-hook fixtures (vgi docs/writable_tx_fixtures.md), so opt in to
# writable_tx/*.test on every lane (VGI_WRITABLE_TX_WORKER is set per transport
# below). Its state file goes in a directory private to this run, so lanes
# running at the same time on one host do not share rows or event logs.
export VGI_WRITABLE_TX_FIXTURES=1
export VGI_TXFIX_STATE_DIR="${VGI_TXFIX_STATE_DIR:-$(mktemp -d)}"

# The multi-branch and scan-planning fixtures (multi_branch_*, planned_days*,
# planned_events) read files the tests write under VGI_TEST_BRANCH_DIR; unset,
# those tests skip. Give each run its own directory (the worker reads the same
# variable, examples/common.ts BRANCH_DIR), as vgi-java and vgi-rust do.
export VGI_TEST_BRANCH_DIR="${VGI_TEST_BRANCH_DIR:-$(mktemp -d)}"

# Function storage (src/functions/storage.ts) defaults to one SQLite file per
# user (~/.local/state/vgi/vgi_storage.db). Give each run its own, so lanes
# running at the same time on one host never share or contend on that file.
if [ -z "${VGI_WORKER_SQLITE_PATH:-}" ]; then
  VGI_WORKER_SQLITE_DIR="$(mktemp -d)"
  export VGI_WORKER_SQLITE_PATH="$VGI_WORKER_SQLITE_DIR/vgi_storage.db"
fi

# Engine-feature gates (vgi 285ba5b, docs/upstream-duckdb-build.md). Every runner
# this lane uses is Haybarn, which has both features, so default them to 1 the
# way vgi's Makefile does on Haybarn. Unset them only for an upstream DuckDB
# v2.0.0 runner. Each must be 1 or unset: any other value satisfies neither side
# of the split and both sides skip.
export VGI_ENGINE_CORRELATED_NAMED_ARGS="${VGI_ENGINE_CORRELATED_NAMED_ARGS-1}"
export VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS="${VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS-1}"
[ -n "$VGI_ENGINE_CORRELATED_NAMED_ARGS" ] || unset VGI_ENGINE_CORRELATED_NAMED_ARGS
[ -n "$VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS" ] || unset VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS

# Background workers (http servers) are tracked in a file and SIGTERMed on exit.
# A file (not a shell array) keeps the teardown robust regardless of how
# boot_http_worker is invoked.
BG_PIDS_FILE="$(mktemp)"
# shellcheck disable=SC2329  # invoked indirectly via `trap cleanup EXIT` below
cleanup() {
  # The vendor lane's fake blob vendor (test/start_fake_blob_vendor.sh).
  if declare -F stop_fake_blob_vendor >/dev/null; then stop_fake_blob_vendor; fi
  if [ -f "$BG_PIDS_FILE" ]; then
    while read -r p; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done < "$BG_PIDS_FILE"
  fi
  # Remove the per-run function-storage db only if this script created it.
  if [ -n "${VGI_WORKER_SQLITE_DIR:-}" ]; then rm -rf "$VGI_WORKER_SQLITE_DIR"; fi
}
trap cleanup EXIT

# boot_http_worker <http-binary> — start it and set BOOTED_PORT to the port it
# reports on stdout (`PORT:<n>`, the example workers' readiness contract; the
# Makefile's test-http target reads the same line). Sets a global rather than
# echoing because the caller must NOT wrap it in $(...): a command-substitution
# subshell reparents the backgrounded worker out of the main shell.
#
# The worker is spawned with cwd=$STAGE — the same directory the unittest binary
# runs from below. copy_from/copy_to tests have DuckDB write a source file under
# a relative `__TEST_DIR__` (duckdb_unittest_tempdir/...) that the worker then
# opens by the same relative path; it only resolves if the worker shares DuckDB's
# cwd. On the stdio lane the extension spawns the worker as a child that inherits
# that cwd for free; the `( cd … ; exec … )` subshell gives the http worker the
# same footing. Bun cold start is slow, hence the generous 60 s budget.
BOOTED_PORT=""
boot_http_worker() {
  local exe="$1" log pid port=""
  shift
  BOOTED_PORT=""
  log="$(mktemp)"
  # Any further arguments are NAME=VALUE environment for this worker only.
  ( cd "$RUN_CWD" && exec env "$@" "$exe" ) >"$log" 2>&1 &
  pid=$!
  echo "$pid" >> "$BG_PIDS_FILE"
  for _ in $(seq 1 120); do
    kill -0 "$pid" 2>/dev/null || { echo "::error::http worker '$exe' exited" >&2; cat "$log" >&2; return 1; }
    port="$(sed -n 's/.*PORT:\([0-9]*\).*/\1/p' "$log" | head -1)"
    [ -n "$port" ] && break
    sleep 0.5
  done
  [ -n "$port" ] || { echo "::error::http worker '$exe' never reported a port" >&2; cat "$log" >&2; return 1; }
  BOOTED_PORT="$port"
  echo "  booted $(basename "$exe") on port $port"
}

# ---------------------------------------------------------------------------
# Expected skips.
#
# Every skip must be named here, with the reason it is legitimate. A skip whose
# reason is NOT listed fails the run — that is the whole point of this file: a
# whole-suite skip (`require httpfs: 227`) must never read as green again.
# The strings are the exact reasons Catch2 prints under "Skipped tests for the
# following reasons:".
# ---------------------------------------------------------------------------
EXPECTED_SKIP_REASONS=(
  # No such fixture worker in the TypeScript port (the gate is the whole point —
  # these are cross-language fixtures other SDKs provide).
  'require-env VGI_BAD_PROTOCOL_WORKER'      # advertises an incompatible protocol_version
  'require-env VGI_BAD_ENUM_WORKER'          # advertises a malformed ENUM
  'require-env VGI_RULES_WORKER'             # vgi-rust multibatch repro worker
  'require-env VGI_DATABASE_BUN_WORKER'      # external database-worker fixture, not provisioned here
  'require-env VGI_DATABASE_PYTHON_WORKER'   # external database-worker fixture, not provisioned here
  'require-env VGI_DATABASE_RUST_WORKER'     # external database-worker fixture, not provisioned here
  'require-env VGI_WORKER_SUPPORTS_DYNAMIC_CODE'  # dynamic-code registration, not implemented
  'require-env VGI_VISIBILITY_WORKER'      # extension-only visibility fixture (bad visibility, unresolved function), not an SDK fixture
  'require-env VGI_WRITE_CONTRACT_WORKER'  # extension-only write-path fixture (merge without rowid, missing branches_get, bad table_create reply), not an SDK fixture
  # Infrastructure this repo's CI deliberately does not stand up.
  'require-env VGI_DOCKER_IMAGE'             # containerised worker lane
  'require-env VGI_DOCKER_TCP_IMAGE'         # containerised worker over TCP
  'require-env VGI_DOCKER_TX_IMAGE'          # containerised writable-tx worker (vgi >= f9e5df3)
  'require-env VGI_GITHUB_NETWORK_TESTS'     # hits github.com; opt-in only
  'require-env VGI_TEST_COMPANION_TARGET'    # companion-catalog fixture (Python-side)
  'require-env VGI_TEST_ICEBERG'             # iceberg cold-tier branch: vgi's run_iceberg_integration.sh only
  'require-env VGI_TEST_BEARER_TOKEN'        # bearer-auth fixture server
  'require-env VGI_HTTP_DISABLE_ZSTD'        # gzip-fallback lane (separate run)
  # Added upstream in Query-farm/vgi@f8e11ce alongside the fix that made the
  # client honour an EMPTY `VGI-Supported-Encodings` (a server positively
  # advertising "no compression") by sending identity request bodies. Driving it
  # needs vgi's own `test/run_http_no_compression_integration.sh`, which serves
  # the *Python* fixture worker through `make_wsgi_app(compression_level=None)`.
  # This repo's example workers have no equivalent no-compression serve mode, so
  # there is nothing here to point the gate at. Not a regression: the codec
  # negotiation it guards is exercised on this lane by the capability-probe
  # tests, which do run.
  'require-env VGI_HTTP_NO_COMPRESSION'     # no-compression fixture server, Python-side only
  'require spatial'                          # spatial is not published for every haybarn build
  'require-env VGI_MALFORMED_BATCH_WORKER'       # hostile malformed-Arrow fixture (vgi test/support only)
  'require-env VGI_FAULT_WORKER'                # Python-only regression fixture (vgi test/support only)
  'require-env VGI_REGRESSION_WORKER'           # Python-only regression fixture (vgi test/support only)
  'require-env VGI_WRITABLE_STATS_WORKER'       # Python-only regression fixture (vgi test/support only)
  'require-env VGI_ROWID_CONSTRAINT_WORKER'      # hostile rowid-constraint fixture (vgi test/support only)
  # Engine gating (vgi 285ba5b): on Haybarn the "feature absent" canaries skip.
  'require-env-not VGI_ENGINE_CORRELATED_NAMED_ARGS'
  'require-env-not VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS'
)
# Transport-specific additions.
case "$TRANSPORT" in
  stdio|launch)
    # haybarn-unittest is the Haybarn engine, which has
    # TableCatalogEntry::GetDeleteReturningVirtualColumns (duckdb/duckdb#28089),
    # so the simple_writable file for engines WITHOUT it gates itself off.
    EXPECTED_SKIP_REASONS+=('require-env-not VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS')
    ;;
esac
case "$TRANSPORT" in
  http|vendor|s3)
    # The writable-table fixture (examples/simple-writable-worker.ts) has no
    # HTTP serve mode yet; it runs on the stdio and launch lanes.
    EXPECTED_SKIP_REASONS+=('require-env VGI_SIMPLE_WRITABLE_WORKER')
    # The launcher lane's own tests (`launch:` LOCATION) don't apply over http.
    EXPECTED_SKIP_REASONS+=('require-env VGI_REQUIRE_LAUNCHER_TRANSPORT')
    ;;
  launch)
    # Bearer identity and the capability/codec probes ride HTTP headers only.
    EXPECTED_SKIP_REASONS+=('require-env VGI_HTTP_TRANSPORT')
    ;;
  stdio)
    EXPECTED_SKIP_REASONS+=('require-env VGI_HTTP_TRANSPORT')
    EXPECTED_SKIP_REASONS+=('require-env VGI_REQUIRE_LAUNCHER_TRANSPORT')
    ;;
esac
if [ "$TRANSPORT" = "vendor" ]; then
  # external_storage/fetch_*.test test the extension's own download client
  # against vgi's test/support/external_location_probe_worker.py, not a worker
  # SDK (docs/testing/blob-test-catalog.md: "not part of this contract").
  EXPECTED_SKIP_REASONS+=('require-env VGI_EXTERNAL_PROBE_WORKER')
  # fetch_loopback_refused.test runs only WITHOUT the loopback allowance, which
  # the vendor lane must set to reach the fake's http://127.0.0.1 signed URLs.
  EXPECTED_SKIP_REASONS+=('require-env-not VGI_TEST_ALLOW_LOOPBACK_EXTERNAL_LOCATIONS')
fi

# Floor on executed test cases. The regression this harness exists to catch is
# "the suite silently stopped running", which shows up as a collapse in this
# number long before anyone notices a suspicious wall-clock. Deliberately a
# floor, not an equality: the upstream suite grows.
# Measured against Query-farm/vgi @ b9f3895: the http lane executes 253 of 282
# staged files. The floor leaves ~8 files of headroom for upstream churn and is
# far above the 25 that executed before this harness landed. stdio dropped by 2
# when the two crash-recovery files moved to vgi test_deferred/crash_recovery/.
case "$TRANSPORT" in
  http|vendor|s3) MIN_EXECUTED="${MIN_EXECUTED:-245}" ;;
  stdio)  MIN_EXECUTED="${MIN_EXECUTED:-243}" ;;
  launch) MIN_EXECUTED="${MIN_EXECUTED:-240}" ;;
esac

case "$TRANSPORT" in
  stdio)
    # Subprocess transport: one bun worker per DuckDB process, pooled.
    export VGI_TEST_WORKER="$WORKER"
    export VGI_VERSIONED_WORKER="$VERSIONED"
    export VGI_VERSIONED_TABLES_WORKER="$VERSIONED_TABLES"
    export VGI_ATTACH_OPTIONS_WORKER="$ATTACH_OPTIONS"
    # Same worker: it also serves the `attach_options_required` catalog, whose
    # gated ATTACH is asserted separately (upstream split those assertions out
    # of the shared attach_options_echo.test behind this env var).
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    # Writable tables (INSERT/UPDATE/DELETE): test/sql/integration/simple_writable.
    export VGI_SIMPLE_WRITABLE_WORKER="$SIMPLE_WRITABLE"
    export VGI_WRITABLE_TX_WORKER="$WRITABLE_TX"
    export VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS=1   # haybarn-unittest (see skips above)
    # attach/versioned_tables_*_http and versioning_http attach an http:// worker
    # regardless of the main transport, so serve those two catalogs over http too.
    boot_http_worker "$VERSIONED_TABLES_HTTP" || exit 1
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    boot_http_worker "$VERSIONED_HTTP" || exit 1
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    ;;
  launch)
    # AF_UNIX launcher transport (the repo's default `make test`): the C++
    # launcher spawns one worker per (argv, cwd, VGI_RPC_*-env) tuple and every
    # unittest process that hashes to the same tuple reuses it — no per-test bun
    # cold start. src/worker.ts handles the launcher's --unix / --idle-timeout.
    export VGI_TEST_WORKER="launch:${WORKER}"
    export VGI_VERSIONED_WORKER="launch:${VERSIONED}"
    export VGI_VERSIONED_TABLES_WORKER="launch:${VERSIONED_TABLES}"
    export VGI_ATTACH_OPTIONS_WORKER="launch:${ATTACH_OPTIONS}"
    # Same worker: it also serves the `attach_options_required` catalog, whose
    # gated ATTACH is asserted separately (upstream split those assertions out
    # of the shared attach_options_echo.test behind this env var).
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    export VGI_SIMPLE_WRITABLE_WORKER="launch:${SIMPLE_WRITABLE}"
    export VGI_WRITABLE_TX_WORKER="launch:${WRITABLE_TX}"
    export VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS=1   # haybarn-unittest (see skips above)
    export VGI_REQUIRE_LAUNCHER_TRANSPORT=1
    export VGI_WORKER_IDLE_TIMEOUT="${VGI_WORKER_IDLE_TIMEOUT:-120}"
    boot_http_worker "$VERSIONED_TABLES_HTTP" || exit 1
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    boot_http_worker "$VERSIONED_HTTP" || exit 1
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    ;;
  http|vendor|s3)
    if [ "$TRANSPORT" = "s3" ]; then
      # ── The s3 lane ──────────────────────────────────────────────────────
      # The vendor lane's environment with the worker on direct S3 storage
      # (direct storage contract v1) instead of the vendor: same thresholds
      # and request cap, ExternalizingStorage on the bucket, argument refs and
      # init StateRefs. Faults and counters that only the fake vendor has stay
      # off (their files skip; see EXPECTED_SKIP_REASONS).
      : "${VGI_S3_LANE_ENDPOINT:?the s3 lane needs VGI_S3_LANE_ENDPOINT}"
      : "${VGI_S3_LANE_BUCKET:?the s3 lane needs VGI_S3_LANE_BUCKET}"
      : "${VGI_S3_LANE_ACCESS_KEY_ID:?the s3 lane needs VGI_S3_LANE_ACCESS_KEY_ID}"
      : "${VGI_S3_LANE_SECRET_ACCESS_KEY:?the s3 lane needs VGI_S3_LANE_SECRET_ACCESS_KEY}"
      export VGI_STORAGE_BACKEND=s3
      export VGI_STORAGE_S3_ENDPOINT="$VGI_S3_LANE_ENDPOINT" VGI_STORAGE_S3_BUCKET="$VGI_S3_LANE_BUCKET"
      export VGI_STORAGE_S3_PREFIX="${VGI_S3_LANE_PREFIX:-lane/}" VGI_STORAGE_S3_REGION="${VGI_S3_LANE_REGION:-us-east-1}"
      export VGI_STORAGE_S3_ACCESS_KEY_ID="$VGI_S3_LANE_ACCESS_KEY_ID"
      export VGI_STORAGE_S3_SECRET_ACCESS_KEY="$VGI_S3_LANE_SECRET_ACCESS_KEY"
      [ -n "${VGI_S3_LANE_SESSION_TOKEN:-}" ] && export VGI_STORAGE_S3_SESSION_TOKEN="$VGI_S3_LANE_SESSION_TOKEN"
      [ -n "${VGI_S3_LANE_CHECKSUM:-}" ] && export VGI_STORAGE_S3_CHECKSUM="$VGI_S3_LANE_CHECKSUM"
      export VGI_STORAGE_S3_VERIFY=1 VGI_STORAGE_ALLOW_PLAIN_HTTP=1
      unset VGI_BLOB_VENDOR_URL VGI_BLOB_VENDOR_TOKEN
      export VGI_RPC_EXTERNALIZE_THRESHOLD_BYTES="${VGI_RPC_EXTERNALIZE_THRESHOLD_BYTES:-4096}"
      if [ "${VGI_S3_LANE_CHECKSUM:-}" = "none" ]; then
        # No upload grants: large requests stay inline, so no request cap.
        unset VGI_RPC_MAX_REQUEST_BYTES VGI_RPC_MAX_UPLOAD_BYTES
      else
        export VGI_RPC_MAX_REQUEST_BYTES="${VGI_RPC_MAX_REQUEST_BYTES:-32768}"
        export VGI_RPC_MAX_UPLOAD_BYTES="${VGI_RPC_MAX_UPLOAD_BYTES:-268435456}"
      fi
      export VGI_STORAGE_EXTERNALIZE=1 VGI_STORAGE_EXTERNALIZE_BYTES="${VGI_STORAGE_EXTERNALIZE_BYTES:-4096}"
      export VGI_TEST_ALLOW_LOOPBACK_EXTERNAL_LOCATIONS=1
      export VGI_WORKER_ARGUMENTS_REF=1 VGI_WORKER_INIT_STATE_REF=1
    fi
    if [ "$TRANSPORT" = "vendor" ]; then
      # ── The vendor lane ──────────────────────────────────────────────────
      # vgi's test/start_fake_blob_vendor.sh starts vgi-rpc-python's
      # `vgi-rpc-fake-vendor --test-routes` with uvx from a pinned commit and
      # exports the lane environment: VGI_BLOB_VENDOR_URL/_TOKEN, a 4 KiB
      # result threshold, a 32 KiB request cap (larger requests go up through
      # vendor upload URLs), VGI_STORAGE_EXTERNALIZE=1 with a 4 KiB storage
      # threshold, and the extension's loopback allowance. Every http worker
      # booted below inherits it: serveVgiWorker reads the vendor variables
      # (src/http/blob-vendor.ts) and resolveStorageFromEnv wraps SQLite in
      # ExternalizingStorage. The contract is vgi docs/testing/blob-test-catalog.md;
      # the main worker serves its `blob_test` catalog (examples/blob_catalog.ts).
      command -v uvx >/dev/null 2>&1 || { echo "::error::the vendor lane needs uvx (astral-sh/setup-uv)"; exit 1; }
      # shellcheck source=/dev/null
      source "$VGI_SRC/test/start_fake_blob_vendor.sh" || { echo "::error::fake blob vendor did not start"; exit 1; }
      # Protocol 3.4 large values (vgi docs/testing/blob-test-catalog.md): the
      # worker implements argument references and serves the four blob_param_*
      # fixtures, carries its init request as an `init` StateRef, and the
      # pinned fake vendor has the delete-object route, so every
      # external_storage/arguments_ref*.test runs instead of skipping.
      export VGI_WORKER_ARGUMENTS_REF=1 VGI_WORKER_INIT_STATE_REF=1 VGI_FAKE_VENDOR_DELETE_ROUTE=1
      # The SDK's own ExternalizingStorage tests against this lane's vendor
      # (fault routes included); required here, so a broken vendor is a failure.
      ( cd "$REPO" && VGI_VENDOR_TESTS_REQUIRED=1 bun ${VGI_BUN_CONDITIONS:+--conditions="$VGI_BUN_CONDITIONS"} \
          test src/functions/__tests__/storage-blobs.test.ts ) || { echo "::error::storage-blobs unit tests failed against the lane vendor"; exit 1; }
      # Orchard hosted mode with this lane's vendor (grants bound to the Pass
      # principal, results externalized, the hosted request cap advertised).
      ( cd "$REPO" && VGI_VENDOR_TESTS_REQUIRED=1 bun ${VGI_BUN_CONDITIONS:+--conditions="$VGI_BUN_CONDITIONS"} \
          test src/__tests__/orchard-hosted-vendor.test.ts ) || { echo "::error::Orchard hosted-mode vendor tests failed against the lane vendor"; exit 1; }
    fi
    # Whole-suite-over-HTTP (mirrors make test-http): every ATTACH goes over
    # http://, so staging injected `LOAD httpfs` and dropped the pool-semantics
    # files. All four catalogs get their own long-lived server.
    boot_http_worker "$HTTP_WORKER" || exit 1
    export VGI_TEST_WORKER="http://localhost:${BOOTED_PORT}"
    boot_http_worker "$VERSIONED_HTTP" || exit 1
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    boot_http_worker "$ATTACH_OPTIONS_HTTP" || exit 1
    export VGI_ATTACH_OPTIONS_WORKER="http://localhost:${BOOTED_PORT}"
    # Same worker: it also serves the `attach_options_required` catalog, whose
    # gated ATTACH is asserted separately (upstream split those assertions out
    # of the shared attach_options_echo.test behind this env var).
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    boot_http_worker "$VERSIONED_TABLES_HTTP" || exit 1
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${BOOTED_PORT}"
    boot_http_worker "$WRITABLE_TX_HTTP" || exit 1
    export VGI_WRITABLE_TX_WORKER="http://localhost:${BOOTED_PORT}"
    # attach/versioning.test and attach/versioned_tables*.test attach the
    # versioned catalogs over the SUBPROCESS transport (they assert bind-time
    # version resolution, which is transport-agnostic). Wire the stdio wrappers
    # too rather than let five files skip — the http lane is about the *main*
    # catalog's transport, not about starving the other catalogs.
    export VGI_VERSIONED_WORKER="$VERSIONED"
    export VGI_VERSIONED_TABLES_WORKER="$VERSIONED_TABLES"
    # Un-skips the HTTP-only tests (bearer identity, capability/codec probes)
    # exactly as the vgi repo's own test/run_http_integration.sh does.
    export VGI_HTTP_TRANSPORT=1
    ;;
  *)
    echo "::error::unknown TRANSPORT=$TRANSPORT (expected http|stdio|launch|vendor|s3)"; exit 1 ;;
esac

SUITE_GLOB="test/sql/integration/*"

cd "$RUN_CWD"

if [ "$PREPROCESS" = "1" ]; then
  echo "Warming the extension cache (vgi from community, deps from core) ..."
  mkdir -p "$STAGE/test"
  # FORCE INSTALL vgi re-downloads the currently-published community build,
  # overriding any older cached copy, so the suite runs against what users can
  # install today. Everything else comes FROM core — never from the community
  # repo, which is the mistake that made 261 test cases skip.
  cat > "$STAGE/test/_warm.test" <<'EOF'
# name: test/_warm.test
# group: [warm]
statement ok
FORCE INSTALL vgi FROM community;

statement ok
INSTALL httpfs FROM core;

statement ok
INSTALL json FROM core;

statement ok
INSTALL parquet FROM core;
EOF
  "$HAYBARN_UNITTEST" "${UNITTEST_ARGS[@]}" "test/_warm.test" >/dev/null 2>&1 || echo "::warning::extension warm step did not fully succeed"
  rm -f "$STAGE/test/_warm.test"
fi

# ---------------------------------------------------------------------------
# summarize_run <log> — parse the unittest console report and enforce the skip
# contract. Catch2 reports skips, but only in aggregate and only as a warning;
# the exit code is 0 whether one test skipped or all of them did. So:
#
#   total    = the N in the last "[i/N] (..%):" progress line (test cases seen)
#   skipped  = the sum of the "Skipped tests for the following reasons:" block
#   executed = total - skipped        <- the number that must not collapse
#
# Fails if a skip reason is not in EXPECTED_SKIP_REASONS, or if executed drops
# below MIN_EXECUTED, or if the runner matched no tests at all.
# ---------------------------------------------------------------------------
TOTAL_EXECUTED=0
summarize_run() {
  local log="$1" total skipped executed rc=0 reason count
  if grep -q 'No test cases matched\|No tests ran' "$log"; then
    echo "::error::the runner matched no test cases — the glob or the staging is wrong"
    return 1
  fi
  total="$(sed -n 's/^\[[0-9]*\/\([0-9]*\)\].*/\1/p' "$log" | tail -1)"
  [ -n "$total" ] || { echo "::error::could not parse a test-case total out of the report"; return 1; }
  skipped="$(awk '
    /^Skipped tests for the following reasons:/ { in_block = 1; next }
    in_block && /^[[:space:]]*$/               { in_block = 0; next }
    in_block && match($0, /: [0-9]+[[:space:]]*$/) { n += substr($0, RSTART + 2) }
    END { print n + 0 }' "$log")"
  executed=$(( total - skipped ))
  echo ""
  echo "──────────────────────────────────────────────────────────"
  echo "  transport: $TRANSPORT   arrow-backend: ${VGI_BUN_CONDITIONS:-arrow-js}"
  echo "  executed:  $executed / $total test cases"
  echo "  skipped:   $skipped"
  if [ "$skipped" -gt 0 ]; then
    while IFS= read -r line; do
      reason="${line% : *}"; count="${line##* : }"
      if printf '%s\n' "${EXPECTED_SKIP_REASONS[@]}" | grep -qxF "$reason"; then
        echo "               - $reason: $count  (expected)"
      else
        echo "               - $reason: $count  ::UNEXPECTED::"
        echo "::error::unexpected skip reason '$reason' ($count test cases). Either the" \
             "gate genuinely regressed, or add it to EXPECTED_SKIP_REASONS in ci/run-integration.sh" \
             "with the reason it is legitimate."
        rc=1
      fi
    done < <(awk '
      /^Skipped tests for the following reasons:/ { in_block = 1; next }
      in_block && /^[[:space:]]*$/               { in_block = 0; next }
      in_block && match($0, /: [0-9]+[[:space:]]*$/) {
        printf "%s : %s\n", substr($0, 1, RSTART - 1), substr($0, RSTART + 2)
      }' "$log")
  fi
  if [ "$executed" -lt "$MIN_EXECUTED" ]; then
    echo "::error::only $executed test cases executed, floor is MIN_EXECUTED=$MIN_EXECUTED." \
         "This is the signature of a suite-wide silent skip (a failed 'require' is a" \
         "SKIP_TEST, not an error). Do NOT lower the floor to make this pass."
    rc=1
  fi
  echo "  floor:     $MIN_EXECUTED (MIN_EXECUTED)"
  echo "──────────────────────────────────────────────────────────"
  TOTAL_EXECUTED=$(( TOTAL_EXECUTED + executed ))
  return "$rc"
}

# run_unittest — invoke haybarn-unittest, streaming its output, and additionally
# fail on a fatal-signal report that the process's own exit code cannot express.
#
# Catch2 arms handlers for SIGTERM/SIGINT/SIGSEGV/... for the duration of a test
# case. Those handlers are inherited by any process the extension fork()s, and
# run in the child if a signal lands before it execs. The child then prints a
# full "FAILED: ... due to a fatal error condition: SIGTERM" block plus a run
# summary — the *parent's* accumulated counters, since it's an address-space
# copy — and dies. The parent never sees it, records no failure, and exits 0.
# The only trace is on stdout, so that is what we scan. (Inherited from
# vgi-python's harness, where it was first observed.)
run_unittest() {
  local log rc=0
  log="$(mktemp)"
  # Piped, not `|| true`: `|| true` runs before PIPESTATUS is read and overwrites
  # it with true's 0, silently swallowing every real test failure. (The script
  # runs without `set -e` for the same reason — the accounting below must run
  # even when the suite itself failed.)
  "$HAYBARN_UNITTEST" "${UNITTEST_ARGS[@]}" "$@" 2>&1 | tee "$log"
  rc="${PIPESTATUS[0]}"
  if grep -q 'due to a fatal error condition' "$log"; then
    echo "::error::a forked child ran the test harness's signal handler (see the" \
         "'fatal error condition' block above). The parent exited $rc and would" \
         "otherwise have passed. This is invisible to the exit code by construction."
    rc=1
  fi
  summarize_run "$log" || rc=1
  rm -f "$log"
  return "$rc"
}

echo "Running suite ($SUITE_GLOB, transport=$TRANSPORT) ..."
SECONDS=0
suite_rc=0
run_unittest "$SUITE_GLOB" || suite_rc=$?
echo "Suite wall clock: ${SECONDS}s for $TOTAL_EXECUTED executed test cases."

if [ "$TRANSPORT" = "vendor" ]; then
  # The externalization suite, one file at a time in this one process (the
  # files compare the vendor's lane-wide counters and arm faults). Of the 17
  # files staged here, the 3 fetch_* files skip (see the skip list); the 3
  # server-env files run after, each against its own worker.
  echo "Running test/sql/external_storage/* against the fake blob vendor ..."
  MIN_EXECUTED="${MIN_EXECUTED_EXTERNAL_STORAGE:-14}"
  run_unittest "test/sql/external_storage/*" || suite_rc=1
  # The files that declare `# server-env:` (staged apart above), each against
  # its own worker started with that environment -- e.g.
  # VGI_TEST_DISABLE_ARGUMENTS_REF=1, VGI_RPC_STATE_REF_INLINE_BYTES=2048,
  # VGI_RPC_OBJECT_CACHE_BYTES=1 -- the way vgi's own runner applies them.
  MAIN_TEST_WORKER="$VGI_TEST_WORKER"
  for f in "$STAGE"/test/sql/external_storage_server_env/*.test; do
    [ -e "$f" ] || continue
    mapfile -t SERVER_ENV < <(sed -n 's/^#[[:space:]]*server-env:[[:space:]]*\([A-Za-z_][A-Za-z0-9_]*=[^[:space:]]*\)[[:space:]]*$/\1/p' "$f")
    echo "Running $(basename "$f") against its own worker (${SERVER_ENV[*]}) ..."
    boot_http_worker "$HTTP_WORKER" "${SERVER_ENV[@]}" || { suite_rc=1; continue; }
    export VGI_TEST_WORKER="http://localhost:${BOOTED_PORT}"
    MIN_EXECUTED=1
    run_unittest "test/sql/external_storage_server_env/$(basename "$f")" || suite_rc=1
    kill "$(tail -1 "$BG_PIDS_FILE")" 2>/dev/null || true
  done
  export VGI_TEST_WORKER="$MAIN_TEST_WORKER"
  # Evidence the lane externalized at all: the vendor's lifetime counters.
  echo "fake blob vendor counters: $(curl -fsS "$VGI_BLOB_VENDOR_URL/__stats__" 2>&1 | tr -s ' ')"
fi

exit "$suite_rc"
