# Cargo supports posix jobserver protocol to restrict its parallelism.
# XXX: we don't need to propagate -jN if N > 1, make jobserver got us covered.
# https://www.gnu.org/software/make/manual/html_node/POSIX-Jobserver.html
MAKE_JOBSERVER_ARGS := $(filter -j%, $(MAKEFLAGS))
ifneq ($(MAKE_JOBSERVER_ARGS),-j1)
MAKE_JOBSERVER_ARGS :=
endif

# N from -jN. Empty for a bare -j or no -j: no limit.
MAKE_JOBS := $(patsubst -j%,%,$(filter -j%, $(MAKEFLAGS)))

# Select appropriate pytest parallelism flags.
PYTEST_NUMPROCESSES := --numprocesses=$(or $(MAKE_JOBS),auto)

PYTEST_FLAGS :=

# nextest does not use the make jobserver for test threads, so give it
# the job count explicitly.
NEXTEST_THREADS := $(MAKE_JOBS)

# Devs may want to drop this flag using `make LOCKED=`.
LOCKED := --locked
# Sometimes we may not want to build the whole workspace.
# For instance, we've seen some problems with `cargo build --workspace --tests`.
WORKSPACE := --workspace

# Give a chance to tune features without overriding the whole CARGO_FLAGS.
WEBUI := --features=webui
ERROR_INJECTION := --features=error_injection
CARGO_FEATURES := $(ERROR_INJECTION) $(WEBUI)

# XXX: It should be possible to keep the flags to the bare minimum.
# Hence, we don't use `override` here but add it to all build prerequisites.
CARGO_FLAGS := $(LOCKED) $(WORKSPACE) $(CARGO_FEATURES)

# XXX: Only set if it's not in ENV.
CARGO_TARGET_DIR ?= target

# XXX: Specialized CARGO_TARGET_DIR values for ASan & code coverage.
# We don't want to overwrite a regular build with these.
TARGET_DIR_ASAN := target/asan-dev
TARGET_DIR_COV := target/cov

# Extra flags for code coverage report builder.
COV_REPORT_FLAGS :=

.PHONY: default
default: ;

.PHONY: tarantool-patch
tarantool-patch:
	if test ! -f tarantool-sys/VERSION || \
	   test "${VER_TNT}" != "$$(cat tarantool-sys/VERSION)"; then \
		echo "${VER_TNT}" > tarantool-sys/VERSION; \
	fi

# XXX: All targets but build-*-pkg should trigger build-plug-*!
# XXX: We can't use CARGO_FLAGS here since it's a standalone project w/o profile definitions etc.
.PHONY: build-plug-wrong-version
build-plug-wrong-version:
	cd test/plugins/plug_wrong_version && \
		$(CARGO_ENV) \
		cargo build $(LOCKED) $(MAKE_JOBSERVER_ARGS) --profile=dev

.PHONY: build-plug-26-1
build-plug-26-1:
	cd test/plugins/plug_26_1 && \
		$(CARGO_ENV) \
		cargo build $(LOCKED) $(MAKE_JOBSERVER_ARGS) --profile=dev

# Both CARGO_FLAGS and CARGO_FLAGS_EXTRA can be passed externally:
#  - CARGO_FLAGS overrides whatever we set internally
#  - CARGO_FLAGS_EXTRA only appends to it without overriding
.PHONY: build
build: tarantool-patch
	if test -f ~/.cargo/env; then . ~/.cargo/env; fi && \
		$(CARGO_ENV) \
		cargo build $(MAKE_JOBSERVER_ARGS) $(CARGO_FLAGS) $(CARGO_FLAGS_EXTRA)

# A template for `build-*` rules.
# We only use `override` for the mandatory flags, because:
#  - We want to give user a certain level of control over CARGO_FLAGS.
#  - At the same time, the package must always include binaries etc.
override define BUILD_TEMPLATE
.PHONY: build-$(1)
build-$(1): override CARGO_FLAGS += $$(ERROR_INJECTION)
build-$(1): override CARGO_FLAGS += --profile=$(1)
build-$(1): build
build-$(1): build-plug-wrong-version
build-$(1): build-plug-26-1

# Ignore CARGO_FLAGS defaults from the above by using `=` instead of `+=`.
.PHONY: build-$(1)-pkg
build-$(1)-pkg: CARGO_FLAGS = # reset the defaults
build-$(1)-pkg: CARGO_FLAGS += $$(if $$(USE_DYNAMIC_BUILD),--features=dynamic_build)
build-$(1)-pkg: override CARGO_FLAGS += -p picodata --features=webui
build-$(1)-pkg: override CARGO_FLAGS += $$(PKG_CARGO_FLAGS_$(1))
build-$(1)-pkg: override CARGO_FLAGS += --profile=$(1)
build-$(1)-pkg: override CARGO_FLAGS += $$(LOCKED)
build-$(1)-pkg: build

# Prebuild the coverage-instrumented libraries, binaries, and Rust tests.
# Build the regular targets and the test targets in separate Cargo
# invocations so each gets its own set of dependency features. A combined
# `--lib --bins --tests` build would enable test-only features in `picodata`.
#
# `--tests` selects Picodata's Rust integration test target, so Cargo also
# builds the `picodata` executable. The SQL crates' dev-dependencies enable
# `standalone_decimal` in that invocation. That feature selects a stub for
# `tarantool::json::parse` because standalone Rust tests lack the Tarantool
# region functions needed to reclaim the parse result. The stub returns
# "JSON parsing needs a tarantool runtime" even in a running Picodata server.
#
# Both builds write `picodata` to the same path. `tools/coverage.py` sets
# `SKIP_CARGO_BUILD=1`, so pytest launches the executable left by the last
# build. Keep `--lib --bins` last so pytest exercises the server with
# Tarantool's JSON parser and decimal implementation.
.PHONY: coverage-build-$(1)
coverage-build-$(1): export CARGO_TARGET_DIR = $$(TARGET_DIR_COV)
coverage-build-$(1):
	tools/coverage.py run $$(MAKE) build-$(1) CARGO_FLAGS="$$(CARGO_FLAGS) --tests"
	tools/coverage.py run $$(MAKE) build-$(1) CARGO_FLAGS="$$(CARGO_FLAGS) --lib --bins"
endef

# Extra mandatory cargo flags of the `build-*-pkg` packages for each profile:
#  - `build-release-pkg` is for the packages we ship as our release artifacts.
#  - `build-dev-pkg` is a debug counterpart of it for plugin tests: a Debug
#    build of tarantool. It is built and published by
#    picodata/devops/builder for every nightly and every tag.
override PKG_CARGO_FLAGS_dev := --features=debug_tarantool

# These build profiles are intended to be used for CI and local development.
override BUILD_PROFILES := dev fast-release release
$(foreach PROFILE,$(BUILD_PROFILES),$(eval $(call BUILD_TEMPLATE,$(PROFILE))))

# SQL crates are tested by test-rs-sql with nextest, so test-rs-picodata
# excludes them.
SQL_CRATE_NAMES := \
	sql-ast-new-analyzer \
	sql-ast-new-corpus \
	sql-ast-new-nodes \
	sql-ast-new-parser \
	sql-ast-new-to-ir \
	sql-executor \
	sql-explain \
	sql-frontend \
	sql-ir \
	sql-planner
SQL_CRATES := $(addprefix -p ,$(SQL_CRATE_NAMES))

# XXX: make sure we pass proper flags to cargo test so resulting picodata binary can be
# reused for python tests without recompilation
# Note: tarantool and tlua are skipped intentionally, no need to run their doc tests in picodata
# Note: non-doc tests and doc tests are run separately. This is intended to prevent excessive
# memory usage caused by doc tests compilation model. Doc tests are compiled as part of actual test run.
# So, each parallel thread lanuched by cargo test spawns full blown compiler for each doctest
# which at the end leads to OOM.
CARGO_TEST_FLAGS ?= \
	--workspace \
	$(addprefix --exclude ,$(SQL_CRATE_NAMES)) \
	--exclude tarantool \
	--exclude tlua

.PHONY: test-rs
test-rs: test-rs-picodata test-rs-sql

.PHONY: test-rs-picodata
test-rs-picodata:
	cargo test \
	  $(MAKE_JOBSERVER_ARGS) \
	  $(filter-out --workspace, $(CARGO_FLAGS)) \
	  $(filter-out --workspace, $(CARGO_FLAGS_EXTRA)) \
	  $(CARGO_TEST_FLAGS) \
	  --tests

	cargo test \
	  $(MAKE_JOBSERVER_ARGS) \
	  $(filter-out --workspace, $(CARGO_FLAGS)) \
	  $(filter-out --workspace, $(CARGO_FLAGS_EXTRA)) \
	  $(CARGO_TEST_FLAGS) \
	  --doc -- --test-threads 2

NEXTEST_VERSION := 0.9.140

.PHONY: install-nextest
install-nextest:
	cargo install cargo-nextest --version $(NEXTEST_VERSION) $(LOCKED)

.PHONY: test-rs-sql
test-rs-sql:
	cargo nextest run \
		$(if $(NEXTEST_THREADS),--test-threads $(NEXTEST_THREADS)) \
		$(subst --profile,--cargo-profile,$(CARGO_FLAGS_EXTRA)) \
		$(SQL_CRATES)
	# The `enrich_restrictions` pass is off by default (turning it on crate-wide
	# would leak into every SQL test's plan via feature unification), so its
	# whitebox tests (and those of `push_down_restrictions` and `split_between`,
	# gated with it) run in a second invocation: the feature on, filtered to just
	# those tests, under their own nextest profile so the report is separate.
	# Also test bucket discovery and exec plans with enrichment enabled.
	cargo nextest run \
		$(if $(NEXTEST_THREADS),--test-threads $(NEXTEST_THREADS)) \
		$(subst --profile,--cargo-profile,$(CARGO_FLAGS_EXTRA)) \
		--profile sql-enrich \
		--features enrich_restrictions \
		-p sql-ir -p sql-frontend -p sql-planner -p sql-executor \
		-E 'package(sql-ir) & test(/transformation::push_down_restrictions::tests/)' \
		-E 'package(sql-ir) & test(/transformation::split_between::tests/)' \
		-E 'package(sql-ir) & test(/transformation::restriction::tests/)' \
		-E 'package(sql-frontend) & test(/block_query_union_all_false_branch_has_no_motions/)' \
		-E 'package(sql-planner) & test(/redistribution::scalar_aggregate_(on_single_shard_join|over_false)_under_union_all/)' \
		-E 'package(sql-planner) & test(/transformation::(enrich|push_down)_restrictions/)' \
		-E 'package(sql-planner) & test(/transformation::conjunct_order/)' \
		-E 'package(sql-planner) & test(/prepared_sharding_key_pushed_below_global_join_stays_single_node/)' \
		-E 'package(sql-planner) & test(/redistribution::conjunct_proof/)' \
		-E 'package(sql-planner) & test(/redistribution::value_forms/)' \
		-E 'package(sql-planner) & test(/redistribution::single_bucket::colocated_subquery_in_update_and_delete/)' \
		-E 'package(sql-planner) & test(/redistribution::sharding_key_decimal_parameter_is_not_a_pin/)' \
		-E 'package(sql-planner) & test(/redistribution::operand_filters/)' \
		-E 'package(sql-planner) & test(/redistribution::sq_in_list_of_joined_keys_takes_segment/)' \
		-E 'package(sql-planner) & test(/redistribution::left_join_global/)' \
		-E 'package(sql-executor) & test(/executor::bucket_discovery/)' \
		-E 'package(sql-executor) & test(/executor::tests::facts_proof/)' \
		-E 'package(sql-executor) & test(/executor::tests::exec_plan::exec_plan_motion_input/)' \
		-E 'package(sql-executor) & test(/executor::tests::exec_plan::value_lists_keep_their_route_after_push_down/)' \
		-E 'package(sql-executor) & test(/selection_long_in_list_survives_rebuilt_condition/)' \
		-E 'package(sql-executor) & test(/nested_between_keeps_the_text_linear/)' \
		-E 'package(sql-executor) & test(/selection_tuple_inequality_survives_rebuilt_condition/)'

.PHONY: bench-sql-check
bench-sql-check:
	cargo bench \
		$(MAKE_JOBSERVER_ARGS) \
		$(CARGO_FLAGS_EXTRA) \
		$(SQL_CRATES) --no-run

# The SQL code recurses over the query on a fiber stack of 512 KiB, so the
# debug stack frames of the SQL crates must stay small.
SQL_STACK_BINARY ?= target/debug/picodata
SQL_STACK_MAX ?= 8192

.PHONY: check-sql-stack
check-sql-stack:
	tools/binary-stack-usage.py $(SQL_STACK_BINARY) \
		--filter '^<?sql_\w+::' --max $(SQL_STACK_MAX) --quiet

.PHONY: test-py
test-py:
	uv run pytest $(PYTEST_NUMPROCESSES) $(PYTEST_SELECT) $(PYTEST_FLAGS) -vv --color=yes

SQL_TEST_PATHS := test/int/sql test/known_defects/sql test/pgproto

.PHONY: test-py-sql
test-py-sql: PYTEST_SELECT = $(SQL_TEST_PATHS)
test-py-sql: test-py

.PHONY: test-py-not-sql
test-py-not-sql: PYTEST_SELECT = $(addprefix --deselect=,$(SQL_TEST_PATHS))
test-py-not-sql: test-py

# Test-run reads its options from the env, e.g. `make test-tarantool-sys TEST_RUN_TESTS=box/`.
.PHONY: test-tarantool-sys
test-tarantool-sys:
	uv run tools/test-tarantool-sys.py run

.PHONY: test
test: test-rs test-py

override define TEST_TEMPLATE
.PHONY: coverage-test-$(1)
coverage-test-$(1): export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-test-$(1):
	tools/coverage.py run $(MAKE) test-$(1)
endef

override TEST_PARTS := rs py py-sql py-not-sql tarantool-sys
$(foreach PART,$(TEST_PARTS),$(eval $(call TEST_TEMPLATE,$(PART))))

.PHONY: coverage-report
coverage-report: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-report:
	tools/find-executables.sh $(CARGO_TARGET_DIR) > $(CARGO_TARGET_DIR)/binaries.list
	tools/coverage.py report \
	  --input-objects=$(CARGO_TARGET_DIR)/binaries.list \
	  $(COV_REPORT_FLAGS)

.PHONY: coverage-data-merge
coverage-data-merge: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-data-merge:
	tools/coverage.py merge

.PHONY: coverage-data-list
coverage-data-list: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-data-list:
	tools/coverage.py list

.PHONY: coverage-data-clean
coverage-data-clean: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-data-clean:
	tools/coverage.py clean

.PHONY: coverage-clean
coverage-clean: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-clean:
	rm -rf $(CARGO_TARGET_DIR)

.PHONY: asan-build-dev
asan-build-dev: export CARGO_TARGET_DIR = $(TARGET_DIR_ASAN)
asan-build-dev:
	tools/sanitizer.py run $(MAKE) build-dev \
	  WORKSPACE= CARGO_FLAGS_EXTRA="-p picodata -p testplug --no-default-features"

.PHONY: asan-test-rs
asan-test-rs: export CARGO_TARGET_DIR = $(TARGET_DIR_ASAN)
asan-test-rs:
	# Remove any stale ASAN reports to prevent report from failing due to issues from previous runs.
	tools/sanitizer.py clean
	# Since multiple unit tests are ran in the same process, instruct sanitizer.py to pass the halt_on_error=0 option.
	# This prevents one issue from masking others.
	tools/sanitizer.py --no-halt-on-error run $(MAKE) test-rs-picodata CARGO_TEST_FLAGS="-p picodata --no-default-features"
	# Report all found issues.
	tools/sanitizer.py report --fail-if-issues

.PHONY: asan-test-py
asan-test-py: export CARGO_TARGET_DIR = $(TARGET_DIR_ASAN)
asan-test-py:
	tools/sanitizer.py run $(MAKE) test-py \
	  PYTEST_FLAGS="--skip-asan --with-webui --ignore=test/perf --ignore=test/int/test_rolling.py $(PYTEST_FLAGS)"

# XXX: this target is for debug purposes (do not use in CI).
.PHONY: coverage-demo
coverage-demo: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-demo: override COV_REPORT_FLAGS += --open
coverage-demo:
	$(MAKE) coverage-build-dev

	@# Drop any possible coverage data for `build.rs`.
	$(MAKE) coverage-data-clean

	@# Note that it's better to first run rust-based tests,
	@# then the python-based ones to prevent coverage loss
	@# due to accidental rebuilds changing signatures of bins.
	$(MAKE) coverage-test-rs || true
	$(MAKE) coverage-test-py || true

	$(MAKE) coverage-report COV_REPORT_FLAGS="$(COV_REPORT_FLAGS)"

.PHONY: coverage-demo-diff
coverage-demo-diff: PYTEST_FLAGS = $(shell git diff --name-only --merge-base master | grep 'test/.*py' | xargs)
coverage-demo-diff: override COV_REPORT_FLAGS += --open $(shell git diff --name-only --merge-base master | xargs)
coverage-demo-diff:
	$(MAKE) coverage-build-dev

	@# Drop any possible coverage data for `build.rs`.
	$(MAKE) coverage-data-clean

	$(MAKE) coverage-test-py PYTEST_FLAGS="$(PYTEST_FLAGS)" || true

	$(MAKE) coverage-report COV_REPORT_FLAGS="$(COV_REPORT_FLAGS)"

.PHONY: generate-snapshot
generate-snapshot:
	uv run python3 test/generate_snapshot.py

.PHONY: lint-rs
lint-rs:
	cargo version

	cargo fmt --check

	RUSTFLAGS="-Dwarnings -Adeprecated" \
	  cargo check \
	    $(MAKE_JOBSERVER_ARGS) \
	    $(filter-out --workspace, $(CARGO_FLAGS)) \
	    $(filter-out --workspace, $(CARGO_FLAGS_EXTRA)) \
	    --workspace \
	    --benches \
		--examples \
	    --tests

	cargo clippy --version
	cargo clippy \
	  $(MAKE_JOBSERVER_ARGS) \
	  $(filter-out --workspace, $(CARGO_FLAGS)) \
	  $(filter-out --workspace, $(CARGO_FLAGS_EXTRA)) \
	  --workspace \
	  --features=load_test,error_injection,demo \
	  -- --deny clippy::all --no-deps

	RUSTDOCFLAGS="-Dwarnings -Arustdoc::private_intra_doc_links" \
	  cargo doc \
	    $(MAKE_JOBSERVER_ARGS) \
	    $(filter-out --workspace, $(CARGO_FLAGS)) \
	    $(filter-out --workspace, $(CARGO_FLAGS_EXTRA)) \
	    --workspace \
	    --document-private-items \
	    --no-deps

.PHONY: lint-py
lint-py:
	uv run ruff check ./test
	uv run ruff format ./test tools benchmark --check --diff
	uv run mypy ./test

# Verify the DQL corpus is formatted per its README (sql-formatter has no
# --check mode, so we format to a temp file and diff against the committed one).
SQL_CORPUS_DIR := crates/sql-ast-new-corpus/src

# sql-formatter comes preinstalled in the CI image (docker-build-base/Dockerfile).
# The version is pinned there and asserted here: the formatter's output changes
# between releases, so a locally installed different version would rewrite the
# whole corpus and disagree with CI.
SQL_FORMATTER := sql-formatter
SQL_FORMATTER_VERSION := 15.8.2

.PHONY: check-sql-formatter
check-sql-formatter:
	@ver=$$($(SQL_FORMATTER) --version 2>/dev/null) || { \
		echo "error: $(SQL_FORMATTER) not found on PATH." >&2; \
		echo "       run 'npm install -g sql-formatter@$(SQL_FORMATTER_VERSION)'." >&2; \
		exit 2; }; \
	[ "$$ver" = "$(SQL_FORMATTER_VERSION)" ] || { \
		echo "error: sql-formatter $$ver found, but the corpus is formatted with $(SQL_FORMATTER_VERSION)." >&2; \
		echo "       run 'npm install -g sql-formatter@$(SQL_FORMATTER_VERSION)'." >&2; \
		exit 2; }

# Not a pipe into `diff`: the recipe shell is /bin/sh, so `pipefail` isn't available
# and a crashing formatter would be reported as a 5k-line "not formatted" diff
# instead of the tooling error it is.
.PHONY: lint-sql
lint-sql: check-sql-formatter
	@tmp=$$(mktemp) && trap 'rm -f "$$tmp"' EXIT && cd $(SQL_CORPUS_DIR) && \
	  { $(SQL_FORMATTER) -c sql_format.json queries.sql > "$$tmp" \
	      || { echo >&2 "error: sql-formatter failed on queries.sql"; exit 2; }; } && \
	  { diff -u queries.sql "$$tmp" \
	      || { echo >&2 "queries.sql is not formatted; run 'make fmt' to fix it"; exit 1; }; }

.PHONY: fmt-sql
fmt-sql: check-sql-formatter
	cd $(SQL_CORPUS_DIR) && $(SQL_FORMATTER) -c sql_format.json --fix queries.sql

.PHONY: lint
lint: lint-rs lint-py lint-sql

.PHONY: fmt
fmt:
	cargo fmt
	uv run ruff format ./test tools benchmark
	$(MAKE) fmt-sql

.PHONY: audit
audit:
	cargo deny --workspace check

.PHONY: coverage-trim-target
coverage-trim-target: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-trim-target:
	tools/coverage.py run $(MAKE) trim-target

# Here we intentionally draw a distinction between `target` and `CARGO_TARGET_DIR`.
# From the standpoint of CI, it's easier to remove all unnecessary files from
# top-level `target`, and then just put the whole dir in `artifacts`.
.PHONY: trim-target
trim-target:
	@# Preserve the list itself.
	echo "target/keep.list" > target/keep.list
	@# Preserve all built binaries (picodata, tests, *.so).
	tools/find-executables.sh "$(CARGO_TARGET_DIR)" >> target/keep.list
	@# Preserve the tarantool build files needed by test-tarantool-sys.
	tools/test-tarantool-sys.py files >> target/keep.list
	@# Preserve `cargo build --timings` statistics.
	echo "$(CARGO_TARGET_DIR)/cargo-timings/" >> target/keep.list
	@# Preserve code coverage data (if any).
	echo "$(CARGO_TARGET_DIR)/coverage/" >> target/keep.list

	tools/remove-unless-listed.py target target/keep.list

.PHONY: coverage-trim-target-for-tests
coverage-trim-target-for-tests: export CARGO_TARGET_DIR = $(TARGET_DIR_COV)
coverage-trim-target-for-tests:
	tools/coverage.py run $(MAKE) trim-target-for-tests

# Like `trim-target`, but keeps only what the python and tarantool-sys test jobs
# need from the coverage build (`coverage-build-dev`, hence `debug`). Test
# binaries of the crates and build scripts are dropped: they aren't run there,
# and `test-rs` builds and uploads its own. `CARGO_BUILD_TARGET` is set by
# `tools/coverage.py run`, so use `coverage-trim-target-for-tests`.
.PHONY: trim-target-for-tests
trim-target-for-tests: PROFILE_DIR = $(CARGO_TARGET_DIR)/$(CARGO_BUILD_TARGET)/debug
trim-target-for-tests:
	@# Preserve the list itself.
	echo "target/keep.list" > target/keep.list
	@# Preserve the binaries the tests run.
	echo "$(PROFILE_DIR)/picodata" >> target/keep.list
	echo "$(PROFILE_DIR)/libtestplug.so" >> target/keep.list
	@# Preserve the tarantool build files needed by test-tarantool-sys.
	tools/test-tarantool-sys.py files >> target/keep.list
	@# Preserve `cargo build --timings` statistics.
	echo "$(CARGO_TARGET_DIR)/cargo-timings/" >> target/keep.list
	@# Preserve code coverage data (if any).
	echo "$(CARGO_TARGET_DIR)/coverage/" >> target/keep.list

	tools/remove-unless-listed.py target target/keep.list

.PHONY: clean
clean:
	cargo clean || true
	git submodule foreach --recursive 'git clean -dxf && git reset --hard'
	find . -type d -name __pycache__ | xargs -n 500 rm -rf

.PHONY: benchmark
benchmark:
	PICODATA_LOG_LEVEL=warn uv run pytest test/manual/test_benchmark.py

.PHONY: flamegraph
flamegraph:
	PICODATA_LOG_LEVEL=warn uv run pytest test/manual/test_benchmark.py --with-flamegraph

.PHONY: k6
k6:
	PICODATA_LOG_LEVEL=warn uv run pytest test/manual/sql/test_sql_perf.py

.PHONY: install
install:
	mkdir -p $(DESTDIR)/usr/bin
	install -m 0755 target/*/picodata $(DESTDIR)/usr/bin/picodata

# XXX: This rule is primarily used in CI pack stage.
.PHONY: build-webui-bundle
build-webui-bundle:
	$(MAKE) -C webui build

.PHONY: reset-submodules
reset-submodules:
	git submodule foreach --recursive 'git clean -dxf && git reset --hard'
	git submodule update --init --recursive

.PHONY: install-cargo
install-cargo:
	curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |\
		sh -s -- -y --profile default --default-toolchain 1.98.1

.PHONY: centos7-cmake3
centos7-cmake3:
	if [ ! -L /usr/bin/cmake3 ] ; then \
		[ -f /usr/bin/cmake ] && sudo rm /usr/bin/cmake; \
		sudo ln -s /usr/bin/cmake3 /usr/bin/cmake; \
	fi
	sudo find {/opt,/usr} -name libgomp.spec -delete

.PHONY: publish-picodata-plugin
publish-picodata-plugin:
	cargo publish --dry-run -p picodata-plugin-proc-macro
	cargo publish -p picodata-plugin-proc-macro

	cargo publish --dry-run -p picodata-plugin
	cargo publish -p picodata-plugin


.PHONY: sbom-rust
sbom-rust:
	SBOM_JS=0 ./tools/sbom.sh

.PHONY: sbom-js
sbom-js:
	SBOM_RUST=0 ./tools/sbom.sh

.PHONY: sbom
sbom:
	./tools/sbom.sh


# IMPORTANT. This rule should only be executed via CI.
# It updates the pinned message in the `pico-dev` chat.
.PHONY: flaky-finder
flaky-finder:
	echo "Looking for flaky tests on master..."
	echo "*Flaky tests on master ($(DAYS) days)*" > report.txt
	echo >> report.txt
	set +o pipefail && ./tools/flaky_finder.py --days $(DAYS) --csv-format | \
		awk -F, '{printf "`%s` -> %s ([pipeline](%s))\n", $$1, $$3, $$2}' >> report.txt
	echo >> report.txt
	echo "Edited on _$(shell date)_ by [job]($(CI_JOB_URL))." >> report.txt
	echo "Sending report update via bot..."
	curl "https://api.telegram.org/bot${FLAKY_INFORMER_BOT_TOKEN}/editMessageText?chat_id=$(TG_CHAT_ID)&message_id=$(TG_MESSAGE_ID)&parse_mode=Markdown" \
		--data-urlencode "text@report.txt" --data-urlencode "link_preview_options={\"url\":\"$(CI_JOB_URL)\"}"

.PHONY: collect-required-rolling-versions
collect-required-rolling-versions:
	uv run pytest --collect-only --collect-required-rolling-versions

.PHONY: setup-hooks
setup-hooks:
	@command -v uv >/dev/null || { \
		echo "error: uv not found on PATH." >&2; exit 2; }
	@uv run python -c "import pre_commit" 2>/dev/null || { \
		echo "error: pre-commit not installed in the project venv." >&2; \
		echo "       run 'uv sync --frozen' first, then re-run 'make setup-hooks'." >&2; \
		exit 2; }
	uv run pre-commit install --hook-type commit-msg --hook-type pre-commit
	@echo "Installed: .git/hooks/commit-msg, .git/hooks/pre-commit (config: .pre-commit-config.yaml)"

.PHONY: prepare-release
prepare-release:
	@test -n "$(TAG)" || { echo 'usage: make prepare-release TAG=26.3.1' >&2; exit 2; }
	python3 tools/release_changelog.py "$(TAG)"
