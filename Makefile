# VGI TypeScript Makefile
# Build and test targets for vgi-typescript.
# Tests are independent targets — use `make -j8 test` for parallel execution.

# Recipes use bash features (`read -t`, functions, `${VAR:+...}`). On Ubuntu the
# default recipe shell is /bin/sh (dash), which lacks `read -t` — force bash.
SHELL := /bin/bash

.PHONY: build build\:types build\:js install clean test test-subprocess test-http test-all test-client

# --- Configuration (all overridable) ---

# VGI_DIR: the DuckDB VGI extension checkout (its test/sql suite and built
# unittest runner). VGI_PYTHON_DIR: the vgi-python checkout (test-client's
# reference HTTP workers). Both default to sibling checkouts of this repo;
# override on the command line, e.g. `make test VGI_DIR=/path/to/vgi`.
VGI_DIR      ?= ../vgi
VGI_PYTHON_DIR ?= ../vgi-python
TEST_TIMEOUT ?= 120
WORKER                ?= $(CURDIR)/bin/vgi-example-worker
HTTP_WORKER           := $(CURDIR)/bin/vgi-example-http-worker
VERSIONED_WORKER      := $(CURDIR)/bin/vgi-example-versioned-worker
VERSIONED_HTTP        := $(CURDIR)/bin/vgi-example-versioned-http-worker
VERSIONED_TABLES_WORKER := $(CURDIR)/bin/vgi-example-versioned-tables-worker
VERSIONED_TABLES_HTTP   := $(CURDIR)/bin/vgi-example-versioned-tables-http-worker
ATTACH_OPTIONS_WORKER := $(CURDIR)/bin/vgi-example-attach-options-worker
ATTACH_OPTIONS_HTTP   := $(CURDIR)/bin/vgi-example-attach-options-http-worker
SIMPLE_WRITABLE_WORKER := $(CURDIR)/bin/vgi-example-simple-writable-worker
# The txfix fixture (vgi docs/writable_tx_fixtures.md): writable_tx/*.test.
WRITABLE_TX_WORKER    := $(CURDIR)/bin/vgi-example-writable-tx-worker
WRITABLE_TX_HTTP      := $(CURDIR)/bin/vgi-example-writable-tx-http-worker

# Engine feature flags the vgi SQL suite gates on (see vgi's Makefile and
# docs/upstream-duckdb-build.md): 1 on a Haybarn build, unset on upstream DuckDB.
# Only the one the writable-table tests need is derived here.
ifneq ($(wildcard $(VGI_DIR)/duckdb/src/include/duckdb/haybarn.h),)
VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS ?= 1
export VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS
endif

TEST_DIR     := $(VGI_DIR)/test/sql

# vgi's catalog_contents*.test files ATTACH the contents_probe / _broken /
# _legacy / _memory / _reval / _hash fixture catalogs from VGI_TEST_WORKER; the
# example worker serves them (examples/catalog_contents.ts).
RELEASE_BIN  := $(VGI_DIR)/build/release/test/unittest

# sqllogictest --test-config passed to EVERY unittest invocation below. Given
# no config, DuckDB's runner turns any error whose text contains "HTTP" or
# "Unable to connect" into a SKIP that exits 0 -- and over the HTTP transport
# every worker error contains "HTTP", so the http lane reported real failures
# as passes. The file ships with the extension (Query-farm/vgi
# test/configs/no_error_skip.json); its list holds one string no error
# contains, because the runner cannot parse an empty list. Absolute because
# every recipe cd's into $(VGI_DIR) first.
TEST_CONFIG  ?= $(abspath $(VGI_DIR))/test/configs/no_error_skip.json

# --- Build targets ---

build:
	bun run build

build\:types:
	bun run build:types

build\:js:
	bun run build:js

install:
	bun install

clean:
	rm -rf dist/

# --- Test targets ---
#
# These are the LOCAL developer targets. They drive vgi/scripts/run_tests.py,
# which has no "skipped" category — a test that skips (a failed `require`, an
# unset `require-env`) exits 0 and is reported as a pass. That is fine while
# iterating, but it means a green `make test-http` is not evidence the suite ran.
# CI uses ci/run-integration.sh instead, which counts and allowlists every skip
# and enforces a floor on executed tests; run that when you need certainty.
#
# Use the unittest harness's own -j 8 parallelism (see the $(VGI_DIR)
# Makefile's test_subprocess target). One unittest invocation runs every
# matching test in parallel, captures output to a log file, and prints a
# pass/fail summary plus a list of failed tests at the end.
#
# Patterns:
#   "test/sql/*"                          — every test file
#   "~test/sql/integration/writable/*"    — exclude the writable fixture
#                                           tree (we don't port that worker)

TEST_LOG := /tmp/vgi-typescript-test.log

# Excluded patterns (use ~ prefix for unittest's filter exclusion syntax):
#   writable/                          — writable fixture worker not ported
#   schema_reconcile                   — writable-style fixture, also skipped
#
# constant_columns_types is NO LONGER excluded (removed 2026-09-19). "arrow-js
# doesn't support TIMESTAMP_NS" was never true -- TIMESTAMP_NS passes -- and the
# exclusion hid wrong data: DATE came back as 480510-12-09, UUID as BLOB, and
# HUGEINT as raw bytes on flechette. Fixed; it passes on launch: and http, on
# both Arrow backends.
#
# zero_count_bypass is NO LONGER excluded (removed 2026-08-21). The old reason
# ("broken upstream; its LIKE pattern matches set_kind=table AND
# set_kind=table_function ambiguously") was a correct diagnosis of a bug that has
# since been fixed centrally: the test now anchors on the field separator,
# LIKE '%set_kind=table,%'. Verified against THIS worker on all three lanes —
# subprocess, launch:, and http — 23 assertions pass on each.
#
# HTTP-only exclusions: NONE. This block listed three, and every reason was
# wrong — verified 2026-08-21 by running each against this worker over HTTP:
#   filter_echo_partitioned  "asserts COUNT(DISTINCT worker_pid) > 1" — stale;
#                            the test moved to the transport-neutral conn= form.
#   partitioned_sequence     inherited that misdiagnosis.
#   order_preservation_modes "batch_received logs don't stream over HTTP (0 log
#                            rows)" — measured 199 rows. The scan really was
#                            collapsing to ONE connection, because this SDK's
#                            HTTP turn loop packed a whole producer stream into
#                            a single response (fixed in vgi-rpc-typescript).
# The exclusions were hiding a real bug in this SDK for months. Before adding
# one here, measure the claim.
# duckdb2/default_schema uses its dedicated Python reference runner, not an SDK example worker.
TEST_PATTERNS := "test/sql/*" \
	"~test/sql/duckdb2/default_schema.test" "~test/sql/duckdb2/column_paths.test" "~test/sql/duckdb2/required_filter_paths.test" "~test/sql/duckdb2/view_alias_metadata.test" "~test/sql/duckdb2/schema_dependencies.test" \
	"~test/sql/integration/writable/*" \
	"~test/sql/integration/schema_reconcile.test"

# Launcher transport excludes vgi_worker_pool.test, which asserts subprocess-pool
# semantics: `launch:` workers are pooled by the AF_UNIX socket, not by DuckDB's
# per-process subprocess pool, so vgi_worker_pool() legitimately returns no rows
# there (documented in vgi's CLAUDE.md). Mirrors vgi's own test_launcher target.
#
# Three more tests used to be excluded here and were removed 2026-08-21, having
# never been excluded on this repo's own CI `launch` lane (ci/run-integration.sh),
# which runs the same transport — the Makefile lane was the stale copy. Each was
# re-verified over launch: against this worker before removal:
#   filter_echo_partitioned  36 assertions pass. The stale reason was the old
#                            COUNT(DISTINCT worker_pid) > 1 form; the test now
#                            counts transport-neutral conn= ids.
#   versioned_tables_impl    35 assertions pass (with VGI_VERSIONED_TABLES_WORKER
#                            set, as this lane sets it below).
#   order_preservation_modes 16 assertions pass. The FIXED_ORDER → 1-distinct-conn
#                            claim is a real HTTP limitation, but it does not
#                            apply to launch:, which collapses to one connection
#                            like plain subprocess.
LAUNCHER_TEST_PATTERNS := $(TEST_PATTERNS) \
	"~test/sql/vgi_worker_pool.test"

# Idle-timeout for launcher-spawned workers. The C++ launcher passes
# --idle-timeout 300 by default; src/worker.ts honours
# VGI_WORKER_IDLE_TIMEOUT as an override.
#
# Under -j8 every parallel unittest process shares ONE warm Bun worker
# (the launcher pools by argv/cwd/env). With a 5 s idle timeout that shared
# worker would idle-exit and respawn mid-suite under bursty load; a query
# arriving during the respawn window stalled into the C++ side's 30 s
# catalog-RPC timeout and surfaced as flaky "VGI catalog operation timed
# out" failures (filter_echo, column_statistics, …). 120 s keeps the worker
# warm for the whole run; it still exits well before the next suite.
LAUNCHER_IDLE_TIMEOUT ?= 120

HTTP_TEST_PATTERNS := "test/sql/integration/*" \
	"~test/sql/integration/writable/*" \
	"~test/sql/integration/schema_reconcile.test" \
	$(EXTRA_HTTP_EXCLUDES)

# Parallelism for the per-test runner. Default 8 locally; CI sets JOBS=1 to
# avoid an `INSTALL vgi` race when fresh unittest processes autoinstall the
# community extension into a cold cache simultaneously.
JOBS ?= 8
# Extra `~`-exclusions appended to HTTP_TEST_PATTERNS (set in CI to skip tests
# that are version-skewed against the prebuilt community extension).
EXTRA_HTTP_EXCLUDES ?=

# Default test target: launcher (`launch:`) transport.
#
# The vgi extension's C++ AF_UNIX launcher spawns each worker once per
# (argv, cwd, VGI_RPC_*-env) tuple and reuses it across every parallel
# unittest invocation that hashes to the same tuple. Running 8 jobs no
# longer means 8× Bun cold-starts — measured ~5× wall-clock improvement
# in the upstream extension's own suite.
#
# Worker support: src/worker.ts parses `--unix PATH` / `--idle-timeout SEC`
# (added by the launcher) and dispatches to vgi-rpc's serveUnix() instead
# of the stdio VgiRpcServer.
#
# Use `make test-subprocess` if you specifically need per-process subprocess
# semantics (e.g. debugging a worker startup issue).
# Coverage gates — see the note in vgi/Makefile (VGI_EXPECTED_SKIPS). A lane
# that stops running tests reports green, so a floor on executed tests and an
# allow-list of expected skip reasons are what keep a silently-shrinking lane
# from passing.
#
# VGI_TEST_BRANCH_DIR is a scratch dir the multi_branch_* fixtures write into.
# This lane never exported it, so seven tests skipped for an UNDECLARED reason
# and the gate failed the run — on main, not just on a branch — while the
# executed count sat at 288 under a floor of 290. The worker runs them fine
# (measured 12 passed / 1 skipped, the skip being the iceberg case that wants
# VGI_TEST_ICEBERG), so wire the var rather than allow-list the skip: seven
# tests recovered instead of seven tests excused. vgi-java does the same.
#
# TypeScript runs 294 today.
VGI_TEST_BRANCH_DIR ?= $(shell python3 -c 'import tempfile;print(tempfile.gettempdir())')
TS_MIN_EXECUTED ?= 290

# Engine-gated native tests (VGI_DIR/CLAUDE.md, "Gate only the cases that need
# the feature"). The native Makefile decides which engine features the built
# DuckDB has (VGI_ENGINE_TEST_VARS: on Haybarn each is 1, on upstream unset) and
# the skip reasons that gating produces (VGI_ENGINE_EXPECTED_SKIPS). Take both
# from VGI_DIR instead of restating them, so a new engine gate needs no change
# here. The skip list is read with `--eval` (GNU make >= 4); an older make falls
# back to `require-env-not VAR` for each variable engine_test_env reports set,
# which is exactly the Haybarn list.
VGI_ENGINE_TEST_ENV := $(shell $(MAKE) -s --no-print-directory -C $(VGI_DIR) engine_test_env 2>/dev/null)
VGI_ENGINE_EXPECTED_SKIPS := $(strip $(shell $(MAKE) -s --no-print-directory -C $(VGI_DIR) \
	--eval 'vgi_ts_print_engine_skips: ; $$(info $$(VGI_ENGINE_EXPECTED_SKIPS))@:' vgi_ts_print_engine_skips 2>/dev/null))
ifeq ($(VGI_ENGINE_EXPECTED_SKIPS),)
VGI_ENGINE_EXPECTED_SKIPS := $(foreach kv,$(VGI_ENGINE_TEST_ENV),--allow-skip 'require-env-not $(firstword $(subst =, ,$(kv)))')
endif
COVERAGE_GATE := --min-executed $(TS_MIN_EXECUTED) \
	--allow-skip 'require spatial' \
	--allow-skip 'require-env VGI_DOCKER_IMAGE' \
	--allow-skip 'require-env VGI_DOCKER_TCP_IMAGE' \
	--allow-skip 'require-env VGI_DOCKER_TX_IMAGE' \
	--allow-skip 'require-env VGI_VISIBILITY_WORKER' \
	--allow-skip 'require-env VGI_WRITE_CONTRACT_WORKER' \
	--allow-skip 'require-env VGI_GITHUB_NETWORK_TESTS' \
	--allow-skip 'require-env VGI_TEST_ICEBERG' \
	--allow-skip 'require-env VGI_TEST_COMPANION_TARGET' \
	--allow-skip 'require-env VGI_TEST_BEARER_TOKEN' \
	--allow-skip 'require-env VGI_HTTP_TRANSPORT' \
	--allow-skip 'require-env VGI_HTTP_DISABLE_ZSTD' \
	--allow-skip 'require-env VGI_HTTP_NO_COMPRESSION' \
	--allow-skip 'require-env VGI_VERSIONED_HTTP_WORKER' \
	--allow-skip 'require-env VGI_VERSIONED_TABLES_HTTP_WORKER' \
	--allow-skip 'require-env VGI_WORKER_SUPPORTS_DYNAMIC_CODE' \
	--allow-skip 'require-env VGI_SIMPLE_WRITABLE_WORKER' \
	--allow-skip 'require-env VGI_SCHEMA_RECONCILE_DB' \
	--allow-skip 'require-env VGI_RULES_WORKER' \
	--allow-skip 'require-env VGI_ATTACH_OPTIONS_REQUIRED_WORKER' \
	--allow-skip 'require-env VGI_BAD_ENUM_WORKER' \
	--allow-skip 'require-env VGI_BAD_PROTOCOL_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_BUN_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_PYTHON_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_RUST_WORKER' \
	--allow-skip 'require-env VGI_MALFORMED_BATCH_WORKER' \
	--allow-skip 'require-env VGI_FAULT_WORKER' \
	--allow-skip 'require-env VGI_REGRESSION_WORKER' \
	--allow-skip 'require-env VGI_WRITABLE_STATS_WORKER' \
	--allow-skip 'require-env VGI_AGG_LIFETIME_WORKER' \
	--allow-skip 'require-env VGI_BLOB_VENDOR_URL' \
	--allow-skip 'require-env VGI_EXTERNAL_PROBE_WORKER' \
	--allow-skip 'require-env VGI_PROTOCOL_RANGE_WORKER' \
	--allow-skip 'require-env VGI_WORKER_ARGUMENTS_REF' \
	--allow-skip 'require-env VGI_WORKER_INIT_STATE_REF' \
	--allow-skip 'require-env VGI_ROWID_CONSTRAINT_WORKER' \
	$(VGI_ENGINE_EXPECTED_SKIPS)

test:
	@cd $(VGI_DIR) && \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_TEST_WORKER="launch:$(WORKER)"; \
	export VGI_VERSIONED_WORKER="launch:$(VERSIONED_WORKER)"; \
	export VGI_VERSIONED_TABLES_WORKER="launch:$(VERSIONED_TABLES_WORKER)"; \
	export VGI_ATTACH_OPTIONS_WORKER="launch:$(ATTACH_OPTIONS_WORKER)"; \
	export VGI_SIMPLE_WRITABLE_WORKER="launch:$(SIMPLE_WRITABLE_WORKER)"; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="launch:$(WRITABLE_TX_WORKER)"; \
	export VGI_REQUIRE_LAUNCHER_TRANSPORT=1; \
	export VGI_WORKER_IDLE_TIMEOUT=$(LAUNCHER_IDLE_TIMEOUT); \
	export VGI_TEST_BRANCH_DIR="$(VGI_TEST_BRANCH_DIR)"; \
	set -a; eval "$$($(MAKE) -s --no-print-directory engine_test_env 2>/dev/null)"; set +a; \
	python3 scripts/run_tests.py -j $(JOBS) --test-config $(TEST_CONFIG) $(COVERAGE_GATE) $(LAUNCHER_TEST_PATTERNS) > $(TEST_LOG) 2>&1; \
	rc=$$?; \
	tail -n 20 $(TEST_LOG); \
	echo ""; \
	if [ $$rc -eq 0 ]; then \
		echo "All tests passed (launcher). Log: $(TEST_LOG)"; \
	else \
		echo "Some tests failed (rc=$$rc, launcher). Full log: $(TEST_LOG)"; \
	fi; \
	exit $$rc

# Plain subprocess transport — one worker per DuckDB process, pooled.
# Same suite as `test` plus vgi_worker_pool.test, the one file the launcher path
# can't satisfy (it asserts per-process subprocess-pool semantics; launch:
# workers are pooled by the AF_UNIX socket, so vgi_worker_pool() has no rows).
test-subprocess:
	@cd $(VGI_DIR) && \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_TEST_WORKER="$(WORKER)"; \
	export VGI_VERSIONED_WORKER="$(VERSIONED_WORKER)"; \
	export VGI_VERSIONED_TABLES_WORKER="$(VERSIONED_TABLES_WORKER)"; \
	export VGI_ATTACH_OPTIONS_WORKER="$(ATTACH_OPTIONS_WORKER)"; \
	export VGI_SIMPLE_WRITABLE_WORKER="$(SIMPLE_WRITABLE_WORKER)"; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="$(WRITABLE_TX_WORKER)"; \
	python3 scripts/run_tests.py -j $(JOBS) --test-config $(TEST_CONFIG) $(TEST_PATTERNS) > $(TEST_LOG) 2>&1; \
	rc=$$?; \
	tail -n 20 $(TEST_LOG); \
	echo ""; \
	if [ $$rc -eq 0 ]; then \
		echo "All tests passed (subprocess). Log: $(TEST_LOG)"; \
	else \
		echo "Some tests failed (rc=$$rc, subprocess). Full log: $(TEST_LOG)"; \
	fi; \
	exit $$rc

# HTTP transport: same pattern, but the workers need to be running at known
# URLs. The HTTP example workers each write a PORT line on stdout when they
# start; we read it through a FIFO and export the URLs before invoking unittest.
#
# Each FIFO is opened read-write on a dedicated fd (exec N<>fifo) *before* the
# worker is launched. A plain `read < fifo` would make the worker's open() for
# write block until the reader attaches; on macOS, launching the four heavy Bun
# workers this way deadlocks (the second worker never reaches its PORT write).
# Holding the read end open keeps the worker's write-open non-blocking, while
# preserving pipe semantics (a regular-file capture is block-buffered on Linux,
# so the PORT line never flushes there). Works on both macOS and Linux/CI.
test-http:
	@cd $(VGI_DIR) && \
	port_fifo=$$(mktemp -u); mkfifo "$$port_fifo"; exec 3<>"$$port_fifo"; \
	$(HTTP_WORKER) > "$$port_fifo" 2>/tmp/vgi-http-worker.err & http_pid=$$!; \
	vport_fifo=$$(mktemp -u); mkfifo "$$vport_fifo"; exec 4<>"$$vport_fifo"; \
	$(VERSIONED_HTTP) > "$$vport_fifo" 2>/dev/null & vhttp_pid=$$!; \
	aport_fifo=$$(mktemp -u); mkfifo "$$aport_fifo"; exec 5<>"$$aport_fifo"; \
	$(ATTACH_OPTIONS_HTTP) > "$$aport_fifo" 2>/dev/null & ahttp_pid=$$!; \
	tport_fifo=$$(mktemp -u); mkfifo "$$tport_fifo"; exec 6<>"$$tport_fifo"; \
	$(VERSIONED_TABLES_HTTP) > "$$tport_fifo" 2>/dev/null & thttp_pid=$$!; \
	wport_fifo=$$(mktemp -u); mkfifo "$$wport_fifo"; exec 7<>"$$wport_fifo"; \
	$(WRITABLE_TX_HTTP) > "$$wport_fifo" 2>/dev/null & whttp_pid=$$!; \
	cleanup() { \
		kill $$http_pid $$vhttp_pid $$ahttp_pid $$thttp_pid $$whttp_pid 2>/dev/null; \
		wait $$http_pid $$vhttp_pid $$ahttp_pid $$thttp_pid $$whttp_pid 2>/dev/null; \
		exec 3>&- 4>&- 5>&- 6>&- 7>&- 2>/dev/null; \
		rm -f "$$port_fifo" "$$vport_fifo" "$$aport_fifo" "$$tport_fifo" "$$wport_fifo"; \
	}; \
	trap cleanup EXIT; \
	read -t 60 port_line <&3 || { echo "ERROR: HTTP worker timeout"; echo "--- worker stderr ---"; cat /tmp/vgi-http-worker.err 2>/dev/null; exit 1; }; \
	read -t 60 vport_line <&4 || { echo "ERROR: versioned HTTP worker timeout"; exit 1; }; \
	read -t 60 aport_line <&5 || { echo "ERROR: attach-options HTTP worker timeout"; exit 1; }; \
	read -t 60 tport_line <&6 || { echo "ERROR: versioned-tables HTTP worker timeout"; exit 1; }; \
	read -t 60 wport_line <&7 || { echo "ERROR: writable-tx HTTP worker timeout"; exit 1; }; \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="http://localhost:$${wport_line#PORT:}"; \
	export VGI_TEST_WORKER="http://localhost:$${port_line#PORT:}"; \
	export VGI_DATABASE_PACKAGE_WORKER="$${VGI_DATABASE_PACKAGE_WORKER:-VGI_BUN_CONDITIONS= $(WORKER)}"; \
	export VGI_VERSIONED_HTTP_WORKER="http://localhost:$${vport_line#PORT:}"; \
	export VGI_ATTACH_OPTIONS_WORKER="http://localhost:$${aport_line#PORT:}"; \
	export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:$${tport_line#PORT:}"; \
	python3 scripts/run_tests.py -j $(JOBS) --test-config $(TEST_CONFIG) $(HTTP_TEST_PATTERNS) > $(TEST_LOG) 2>&1; \
	rc=$$?; \
	tail -n 20 $(TEST_LOG); \
	echo ""; \
	if [ $$rc -eq 0 ]; then \
		echo "All HTTP tests passed. Log: $(TEST_LOG)"; \
	else \
		echo "Some HTTP tests failed (rc=$$rc). Full log: $(TEST_LOG)"; \
	fi; \
	exit $$rc

test-all: test test-http

# Run the Arrow facade parity tests against both backends back-to-back.
# Both invocations must pass — same suite, different `#arrow-impl` resolution.
test-facade-parity:
	@echo "=== arrow-js (default condition) ==="
	bun test src/arrow/__tests__/parity.test.ts
	@echo ""
	@echo "=== flechette (--conditions=worker) ==="
	bun --conditions=worker test src/arrow/__tests__/parity.test.ts

# Per-test entry point — useful when iterating on a single failure.
# `make test/integration/filter_pushdown/integers` runs just that one test
# with the verbose -s flag so the failure detail prints inline. Defaults
# to the launcher transport; use `make test-subprocess/...` to force the
# subprocess path.
test/%:
	@test_file="$(TEST_DIR)/$*.test"; \
	if [ ! -f "$$test_file" ]; then \
		echo "ERROR: test file not found: $$test_file"; \
		exit 1; \
	fi; \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_TEST_WORKER="launch:$(WORKER)"; \
	export VGI_VERSIONED_WORKER="launch:$(VERSIONED_WORKER)"; \
	export VGI_VERSIONED_TABLES_WORKER="launch:$(VERSIONED_TABLES_WORKER)"; \
	export VGI_ATTACH_OPTIONS_WORKER="launch:$(ATTACH_OPTIONS_WORKER)"; \
	export VGI_SIMPLE_WRITABLE_WORKER="launch:$(SIMPLE_WRITABLE_WORKER)"; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="launch:$(WRITABLE_TX_WORKER)"; \
	export VGI_REQUIRE_LAUNCHER_TRANSPORT=1; \
	export VGI_WORKER_IDLE_TIMEOUT=$(LAUNCHER_IDLE_TIMEOUT); \
	cd $(VGI_DIR) && ./build/release/test/unittest --test-config $(TEST_CONFIG) -s "test/sql/$*.test"

# Subprocess single-test entry point — same shape as `test/%` but without
# the `launch:` prefix. Useful when isolating a hang at the worker spawn
# layer rather than the launcher cache layer.
test-subprocess/%:
	@test_file="$(TEST_DIR)/$*.test"; \
	if [ ! -f "$$test_file" ]; then \
		echo "ERROR: test file not found: $$test_file"; \
		exit 1; \
	fi; \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_TEST_WORKER="$(WORKER)"; \
	export VGI_VERSIONED_WORKER="$(VERSIONED_WORKER)"; \
	export VGI_VERSIONED_TABLES_WORKER="$(VERSIONED_TABLES_WORKER)"; \
	export VGI_ATTACH_OPTIONS_WORKER="$(ATTACH_OPTIONS_WORKER)"; \
	export VGI_SIMPLE_WRITABLE_WORKER="$(SIMPLE_WRITABLE_WORKER)"; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="$(WRITABLE_TX_WORKER)"; \
	cd $(VGI_DIR) && ./build/release/test/unittest --test-config $(TEST_CONFIG) -s "test/sql/$*.test"

# test-http/% — single-test HTTP entry point. Spawns the HTTP worker
# triplet, points VGI_TEST_WORKER at it, runs that one test verbosely.
test-http/%:
	@test_file="$(TEST_DIR)/$*.test"; \
	if [ ! -f "$$test_file" ]; then \
		echo "ERROR: test file not found: $$test_file"; \
		exit 1; \
	fi; \
	port_fifo=$$(mktemp -u); mkfifo "$$port_fifo"; exec 3<>"$$port_fifo"; \
	$(HTTP_WORKER) > "$$port_fifo" 2>/tmp/vgi-http-worker.err & http_pid=$$!; \
	vport_fifo=$$(mktemp -u); mkfifo "$$vport_fifo"; exec 4<>"$$vport_fifo"; \
	$(VERSIONED_HTTP) > "$$vport_fifo" 2>/dev/null & vhttp_pid=$$!; \
	aport_fifo=$$(mktemp -u); mkfifo "$$aport_fifo"; exec 5<>"$$aport_fifo"; \
	$(ATTACH_OPTIONS_HTTP) > "$$aport_fifo" 2>/dev/null & ahttp_pid=$$!; \
	tport_fifo=$$(mktemp -u); mkfifo "$$tport_fifo"; exec 6<>"$$tport_fifo"; \
	$(VERSIONED_TABLES_HTTP) > "$$tport_fifo" 2>/dev/null & thttp_pid=$$!; \
	wport_fifo=$$(mktemp -u); mkfifo "$$wport_fifo"; exec 7<>"$$wport_fifo"; \
	$(WRITABLE_TX_HTTP) > "$$wport_fifo" 2>/dev/null & whttp_pid=$$!; \
	cleanup() { \
		kill $$http_pid $$vhttp_pid $$ahttp_pid $$thttp_pid $$whttp_pid 2>/dev/null; \
		wait $$http_pid $$vhttp_pid $$ahttp_pid $$thttp_pid $$whttp_pid 2>/dev/null; \
		exec 3>&- 4>&- 5>&- 6>&- 7>&- 2>/dev/null; \
		rm -f "$$port_fifo" "$$vport_fifo" "$$aport_fifo" "$$tport_fifo" "$$wport_fifo"; \
	}; \
	trap cleanup EXIT; \
	read -t 60 port_line <&3 || { echo "ERROR: HTTP worker timeout"; echo "--- worker stderr ---"; cat /tmp/vgi-http-worker.err 2>/dev/null; exit 1; }; \
	read -t 60 vport_line <&4 || { echo "ERROR: versioned HTTP worker timeout"; exit 1; }; \
	read -t 60 aport_line <&5 || { echo "ERROR: attach-options HTTP worker timeout"; exit 1; }; \
	read -t 60 tport_line <&6 || { echo "ERROR: versioned-tables HTTP worker timeout"; exit 1; }; \
	read -t 60 wport_line <&7 || { echo "ERROR: writable-tx HTTP worker timeout"; exit 1; }; \
	export VGI_SECRET_LOOKUP_FIXTURES=1; \
	export VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="http://localhost:$${wport_line#PORT:}"; \
	export VGI_TEST_WORKER="http://localhost:$${port_line#PORT:}"; \
	export VGI_DATABASE_PACKAGE_WORKER="$${VGI_DATABASE_PACKAGE_WORKER:-VGI_BUN_CONDITIONS= $(WORKER)}"; \
	export VGI_VERSIONED_HTTP_WORKER="http://localhost:$${vport_line#PORT:}"; \
	export VGI_ATTACH_OPTIONS_WORKER="http://localhost:$${aport_line#PORT:}"; \
	export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:$${tport_line#PORT:}"; \
	cd $(VGI_DIR) && ./build/release/test/unittest --test-config $(TEST_CONFIG) -s "test/sql/$*.test"

# VgiClient end-to-end tests against vgi-python's HTTP workers.
# Spawns the normal + versioned HTTP workers, each with --port-file
# pointing at a temp file the worker writes atomically when listening.
# The Makefile polls those files (no FIFOs, no stdout parsing) and
# exports VGI_PYTHON_HTTP_WORKER + VGI_PYTHON_VERSIONED_HTTP_WORKER
# before running bun:test. Always cleans up on exit. Requires `uv` on
# PATH and vgi-python at $VGI_PYTHON_DIR.
test-client:
	@tmpdir=$$(mktemp -d); \
	normal_file="$$tmpdir/normal.port"; \
	vers_file="$$tmpdir/versioned.port"; \
	ao_file="$$tmpdir/attach-options.port"; \
	( cd "$(VGI_PYTHON_DIR)" && uv run vgi-fixture-http --port 0 --port-file "$$normal_file" ) >/dev/null 2>&1 & \
	py_pid=$$!; \
	( cd "$(VGI_PYTHON_DIR)" && uv run vgi-fixture-versioned-worker --http --port 0 --port-file "$$vers_file" ) >/dev/null 2>&1 & \
	vers_pid=$$!; \
	( cd "$(VGI_PYTHON_DIR)" && uv run vgi-fixture-attach-options-worker --http --port 0 --port-file "$$ao_file" ) >/dev/null 2>&1 & \
	ao_pid=$$!; \
	cleanup() { \
		kill $$py_pid $$vers_pid $$ao_pid 2>/dev/null; \
		wait $$py_pid $$vers_pid $$ao_pid 2>/dev/null; \
		rm -rf "$$tmpdir"; \
	}; \
	trap cleanup EXIT; \
	for i in $$(seq 1 300); do \
		[ -s "$$normal_file" ] && [ -s "$$vers_file" ] && [ -s "$$ao_file" ] && break; \
		sleep 0.1; \
	done; \
	if [ ! -s "$$normal_file" ] || [ ! -s "$$vers_file" ] || [ ! -s "$$ao_file" ]; then \
		echo "ERROR: Python workers did not publish ports within 30s"; \
		cleanup; exit 1; \
	fi; \
	export VGI_PYTHON_HTTP_WORKER="http://127.0.0.1:$$(cat $$normal_file)"; \
	export VGI_PYTHON_VERSIONED_HTTP_WORKER="http://127.0.0.1:$$(cat $$vers_file)"; \
	export VGI_PYTHON_ATTACH_OPTIONS_HTTP_WORKER="http://127.0.0.1:$$(cat $$ao_file)"; \
	echo "Python HTTP worker:             $$VGI_PYTHON_HTTP_WORKER"; \
	echo "Python versioned worker:        $$VGI_PYTHON_VERSIONED_HTTP_WORKER"; \
	echo "Python attach-options worker:   $$VGI_PYTHON_ATTACH_OPTIONS_HTTP_WORKER"; \
	bun test src/; \
	rc=$$?; \
	cleanup; \
	exit $$rc

# Show the engine-gated skip reasons and variables taken from VGI_DIR.
.PHONY: print-engine-skips
print-engine-skips:
	@$(info engine env: $(VGI_ENGINE_TEST_ENV))$(info engine skips: $(VGI_ENGINE_EXPECTED_SKIPS)):
