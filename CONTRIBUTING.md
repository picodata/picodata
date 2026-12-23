# Contributing to Picodata
This document describes contributing to Picodata, primarily the ways you can build and test it.

## Building Picodata from source

### Required build tools
- Rust and Cargo (version is declared in `rust-toolchain.toml`)
- Cmake 3.16 or newer
- gcc, g++
- libstdc++-static
- (*optional* to build with Web UI) node v15+, yarn
- libclang >= 9

### Prerequisites for CentOS 8
Use the following commands to install the required build prerequisites. Note that you'll need recent Rust and Cargo versions installed using the recommended way from [rustup.rs](rustup.rs):
```bash
sudo dnf config-manager --set-enabled powertools
sudo dnf in -y gcc gcc-c++ make cmake git patch libstdc++-static clang-devel

# Optional - to build with Web UI
sudo dnf module install nodejs:19
sudo corepack enable
```
### Prerequisites for Ubuntu 22.04, 24.04, and 26.04
Use the following command to install the required build prerequisites. Note that Ubuntu 22.04 provides recent Rust and Cargo versions, so it's preferable to install it via `apt-get`:
```bash
sudo apt-get install build-essential git cmake autoconf libtool curl pkg-config libclang-dev libssl-dev -y

# Optional - to build with Web UI
curl -sL https://dl.yarnpkg.com/debian/pubkey.gpg | sudo apt-key add -
echo "deb https://dl.yarnpkg.com/debian/ stable main" | sudo tee /etc/apt/sources.list.d/yarn.list
sudo apt install yarn npm -y
sudo curl --compressed -o- -L https://yarnpkg.com/install.sh | bash
```
> NOTE:<br>
> `libssl-dev` is required even for the default static build. The `openssl` crate always
> links against the system OpenSSL, and Tarantool is intentionally configured to link the
> same library instead of bundling its own, so the two don't conflict. Other `-dev`
> packages (curl, ICU, libyaml, zstd, OpenLDAP, readline, zlib, see the Fedora
> [Dynamic build](#dynamic-build) section) are only needed when building with
> `--features dynamic_build`.
>
> The static build can use the system libcurl too, see `doc/dev/deps/curl.md`.
> Then the curl `-dev` package is necessary for the static build.

### Prerequisites for Alt Workstation p10
Use the following commands to install the required build prerequisites. Note that you'll need recent Rust and Cargo versions installed using the recommended way from [rustup.rs](rustup.rs):
```bash
su -
apt-get install gcc gcc-c++ cmake git patch libstdc++10-devel-static libgomp10-devel-static llvm-common-clang-devel -y && exit
```

### Prerequisites for MacOs
Use the following commands to install the required build prerequisites.
Note that you'll need recent Rust and Cargo versions installed using the
recommended way from [rustup.rs](rustup.rs):
```shell
brew install git cmake make curl gcc msgpack protobuf

# Optional - to build with Web UI
brew install node yarn
```

### Prerequisites for Fedora 37+

#### Static build

```shell
dnf install cmake gcc gcc-c++ git libstdc++-static perl clang-devel
```

#### Dynamic build

```shell
dnf install curl-devel libicu-devel libyaml-devel libzstd-devel openssl-devel readline-devel zlib-devel
```

#### Build with Web UI

```shell
dnf install nodejs yarnpkg
```

### Prerequisites for Windows (WSL)

Picodata is not currently able to run on Windows machines. But it is still possible to build and run it in WSL.

Make sure you have [WSL](https://learn.microsoft.com/en-us/windows/wsl/install) installed.
Then:
```shell
wsl ~
```
Then simply follow the instructions above for the WSL distribution you have installed (default is Ubuntu).

### Install Rust

```shell
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
```

### Getting and building the source code
```bash
git clone https://git.picodata.io/core/picodata.git
cd picodata
git submodule update --init --recursive
```

<details>
<summary>Note for Windows (WSL) users</summary>

Make sure to clone the repository from the WSL console, and into a native WSL directory.\
Simply check the current WSL console directory:
- `/mnt/c/some/windows/path` - ❌ starts with `/mnt`, will not work
- `~` - ✅ a folder in a native home directory
- `/home/user/projects` - ✅ a folder in a native WSL directory

For example, clone into your WSL home directory:
```
wsl
cd ~
git clone https://git.picodata.io/picodata/picodata/picodata.git --recursive
cd picodata
```

</details>
<br>

Compile the project:
```bash
make build-dev
```

This will build the debug version. If you want the optimized build we ship to users:

```bash
make build-release-pkg
```

For other build options consult with our `Makefile`.

By default picodata is compiled with webui feature.

When running `picodata` `--http-listen` should be supplied to serve Web UI.

The resulting binaries should appear under the `target` subdirectory.

> NOTE:<br>
> Picodata supports both dynamic and static linking. Instruction above produces statically linked binary. When built with `dynamic_build` feature dynamic linking is used:
>
> ```bash
> cargo build --features dynamic_build
> ```
>
> Dynamic linking requires for additional dependencies to be installed on the system. For example see [Dynamic build](#dynamic-build). For full list see [Dockerfile](docker-build-base/Dockerfile).

> NOTE:<br>
> Picodata links jemalloc statically (default feature `jemalloc`). On Linux it replaces `malloc` for the whole process: Rust code, Tarantool, shared libraries and plugins. To use the system allocator instead:
>
> ```bash
> cargo build --no-default-features
> ```
>
> ASan builds require the system allocator, thus `make asan-build-dev` disables the default features.
>
> `picodata --version` shows the allocator in use.

## Integration testing with pytest
The following relates to all OSs and contains common `uv` commands.

### Installation

1. Install uv:
   See [instructions](https://docs.astral.sh/uv/getting-started/installation/).

### Adding dependencies
This step is unnecessary in general unless you want to add whatever dependencies manually, extending the existing pyproject file.

```bash
uv add <dependency-package-name>
```

### Running
This step will synchronize all dependencies from the pyproject before running.

```bash
uv run pytest
```

or through opening your shell inside the target environment:

```bash
uv run $SHELL
pytest
```

### Running specific test
```bash
uv run pytest -k test_sql_acl
```

### How CI splits the suite

CI runs the python tests as two jobs, `test-py-sql-linux` and
`test-py-not-sql-linux`. Both are reproducible locally:

```bash
make test-py-sql      # test/int/sql, test/known_defects/sql, test/pgproto
make test-py-not-sql  # everything else
```

### Running SQL tests

The `.sql` files under `test/int/sql` and `test/known_defects/sql` are collected
directly by `test/framework/sqltester.py`:

```bash
uv run pytest test/int/sql/window-7.sql
```

```
test/int/sql/window-7.sql::window-7[pgproto-1rsX1] PASSED
test/int/sql/window-7.sql::window-7[pgproto-2rsX1] PASSED
test/int/sql/window-7.sql::window-7[iproto-2rsX1]  PASSED
```

To add a test, drop a `.sql` file in the directory. Every file must open with a
`-- TEST-MATRIX:` header naming the configs it runs on:

```sql
-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: window7
-- SQL:
...
```

`--list-sql-test-matrix` prints every config the header can name:

```bash
uv run pytest --list-sql-test-matrix
```

`--update-sql-test-matrix` rewrites the `-- TEST-MATRIX:` header of every collected
file to the full list of configs:

```bash
uv run pytest test/int/sql/window-7.sql --update-sql-test-matrix
```

Two more directives are optional, and apply to all of the file's items:

```sql
-- XFAIL: panic https://git.picodata.io/core/picodata/-/issues/2992
-- SKIP: needs a feature we don't have yet
```

A single block can opt out of some of the file's configs with `-- SKIP_FOR:`,
e.g. an `EXPLAIN` whose plan only renders as written on a two-instance cluster:

```sql
-- TEST: const-explain-raw
-- SKIP_FOR: 1rsX1
-- SQL:
...
```

It takes a comma-separated list of a cluster topology (`1rsX1`, `2rsX1` — `NrsXM`
is `N` replicasets of `M` instances each), a protocol
(`pgproto`, `iproto`) or a full config name (`pgproto-1rsX1`).

Use `-- UNORDERED:` rather than `-- EXPECTED:` unless the query pins the order
with `ORDER BY`. Two replicasets merge their rows in a different order than one,
so an exact sequence over an unordered result passes or fails by luck.

All the `-- TEST:` blocks of a file run in order against the same cluster and
share whatever state they create, so the run stops at the first failing block.
The failure names the file, the line and the block:

```
FAILED test/int/sql/window-7.sql::window-7[iproto-2rsX1] - SqlTestFailure: window-7.sql:33: -- TEST: window7-4.3
```

The exception is `--update-sql-snapshots` (see below), which runs every block so
that one pass refreshes every stale snapshot in the file.

### Running tests in parallel with pytest-xdist

```bash
uv run pytest -n 20
```

### Finding flaky tests

To identify flaky tests by running them multiple times, use the --flake-finder and --flake-runs options with pytest. For example:

```bash
uv run pytest test/pgproto/datetime_test.py -n=auto -k test_localtimestamp --flake-finder --flake-runs=100
```

### Running tests without rebuilding the binary

By default pytest in the beginning of the test run invokes cargo build
to ensure the binary is fresh with all recent changes. This may not be
convenient for your workflow and result in extra unnecessary rebuilds.
Moreover there can be situations when you want to build binary with
custom options and proxying all cargo args through pytest doesnt really
make sense.

For our CI and people who want to avoid builds through pytest there is
special handling of `CI` environment variable. When it is passed pytest
will not invoke `cargo build`. You can use this form: `CI=1 pytest ...`

### Debugging tests

There are a few tricks that help in debugging python tests.

First one is to use NOLOG env var like that: `NOLOG=1 pytest ...`. `NOLOG` removes instance log output printed on test failure.
This is useful when you're debugging the test itself and instance logs just pollute the output.

Second tip is to use debugger, namely `ipdb`. You just need to place `import ipdb; ipdb.set_trace()` on the line and
run pytest with `-s` argument to avoid stdout interception. This will open a REPL when you run the test, which is a convenient
way to look around, run arbitrary code, etc. It is more productive compared to endlessly rerunning the test with various
print statements.

### Dealing with outdated SQL snapshot tests

When working with code, sometimes we need to change the output of certain tests.
This may look something like this:

```
FAILED test/int/sql/eliminate_motion.sql::eliminate_motion[pgproto-2rsX1] - SqlTestFailure: eliminate_motion.sql:12: -- TEST: group-by-1-explain

    EXPLAIN SELECT count(*) FROM t1 WHERE a = 1 GROUP BY a;

  assert == failed. [pytest-clarity diff shown]

  LHS vs RHS shown below

    [
        'projection (count((*::int))::int -> "col_1")',
        '    group by ("t1"."a"::int)',
        '        selection "t1"."a"::int = 1::int',
  +     '            scan "t1"',
  ?                         ^
  -     '            scan "t2"',
  ?                         ^
  +     'execution options:',
  +     '    sql_vdbe_opcode_max = 45000',
  +     '    sql_motion_row_max = 5000',
  +     'buckets = [1934]',
  ?                    ^
  -     'buckets = [1935]',
  ?                    ^
    ]
```

Often it's possible to automatically update "snapshots" of such tests
by running the test suite with a custom command line flag:

```shell
uv run pytest -v -n $(nproc) --update-sql-snapshots
```

Once the test run has completed, you will see the updated tests both in
test logs and `git status`. Please note that this first run will show the
actual errors regardless of whether it was possible to fix the tests or not.
We could hide the errors of the updated tests, but it's better to keep the
output for the sake of clarity. The subsequent test run should pass, though.

> NOTE: Currently, we only support snapshot updates for `EXPLAIN`.

### Running manual/test_scaling.py::test_cas_conflicts

This test is not ran by default, but can be used for benchmarking instance join time and cas conflicts.
The test plots a chart and therefore also requires `matplotlib` dependency to be avaliable.

For a one-off local run, add it only to that invocation:
```bash
uv run --with matplotlib pytest test/manual/test_scaling.py::test_cas_conflicts
```

This keeps `pyproject.toml` and `uv.lock` unchanged, because we do not want to
have `matplotlib` installed by default.

## Fuzzing SQL with SQLancer

`tools/sqlancer.py` deploys a single instance and fuzzes it with SQLancer's picodata driver,
collecting the fuzzer logs, a replayable repro and the instance's data directory:

```bash
uv run tools/sqlancer.py --duration 60
```

See [doc/dev/sqlancer.md](doc/dev/sqlancer.md) for the oracles, the artifacts and how known bugs
are gated.

## Benchmarks and flamegraphs

### Benchmarks

There is a simple benchmark based on `pytest` scenario. Quick run it with

```bash
make benchmark
```

The benchmark consists of single part: SQL query handling via `IPROTO_EXECUTE` vs `.proc_sql_dispatch`.
You will see resulting table with time delta.

### Flamegraphs

It is possible to make [flamegraphs](https://github.com/brendangregg/FlameGraph) while benchmarking a debug build.

- Install `perf`:
  ```bash
  apt install -y linux-tools-common linux-tools-generic linux-tools-`uname -r`
  ```

- Install FlameGraph script:
  ```bash
  cd .. && git clone https://github.com/brendangregg/FlameGraph.git ; cd -
  ```
  Your folder structure will look like this:
  ```
  ..
  picodata (you are here)
  FlameGraph
  (other folders and files)
  ```

- Set kernel options for `perf`:
  ```bash
  sudo echo 0 > /proc/sys/kernel/perf_event_paranoid
  ```
  ```bash
  sudo echo 0 > /proc/sys/kernel/kptr_restrict
  ```

- Now run
  ```bash
  make flamegraph
  ```

  Flamegraphs will be placed in `tmp/flamegraph` dir.

### SQL performance

To benchmark SQL, a custom K6 build ([xk6](https://github.com/grafana/xk6)) with
Tarantool protocol support is used.

- Install [golang](https://go.dev/doc/install) and [xk6](https://github.com/grafana/xk6).

- Run K6:
  ```bash
  make k6
  ```
  Performance summary can then be found in the `test/manual/sql/` directory.

## Testing with cargo-insta (Rust snapshot tests)

We use `cargo insta` for snapshot testing in the Rust codebase, particularly within the `sbroad` module. Follow these steps to run and review tests:

- Install `cargo-insta` if you haven't already:
  ```bash
  cargo install cargo-insta
  ```

- Navigate to the sbroad directory:
  ```bash
  cd sbroad/
  ```

- Run the tests with the mock feature to generate or update snapshots:
  ```bash
  cargo insta test --features mock
  ```

- Review the snapshots and accept or reject changes interactively:
  ```bash
  cargo insta review
  ```


## Testing Rolling Upgrades

### 1. Build Binaries for Previous Picodata Versions

Rolling upgrade tests expect binaries of older Picodata versions to be available in `$PATH`.

To simplify the process, use the provided helper script:

```bash
$ uv run python tools/build_rolling_binaries.py [OPTIONS]
````

or, if [Just](https://just.systems/) is installed:

```bash
$ just build-rolling [OPTIONS]
```

To see all available options and parameters:

```bash
$ just build-rolling --help
```

### 2. Run Rolling Upgrade Test Suite

After the required binaries are built and available in `$PATH`, run the tests:

```bash
$ uv run pytest -k test_rolling
```

or with [Just](https://just.systems/):

```bash
$ just tp test_rolling
```

>Note that rolling upgrade tests are **not a separate test suite**:
>they will also be executed when running the full test suite.

## Merge Requests

This section describes how to prepare and submit merge requests.

### ⚠️ Important Warning

Do not include specific CVE identifiers, links, or exploit details in merge
requests and commit messages. This repository is public, and such information
may enable zero-day exploitation. Use private disclosure channels instead.

### Commit Messages

Commit messages are the primary source of context for code changes. Write clear
and descriptive commit titles and bodies explaining what changed, why the change
was necessary, any important design decisions and/or tradeoffs, impact on users,
compatibility, or performance, etc.

#### Subject line (Conventional Commits)

Every commit subject must follow the
[Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0):

```
<type>[(<scope>)][!]: <description>
```

* `<type>` — one of: `feat`, `fix`, `chore`, `refactor`, `docs` (or `doc`),
  `perf`, `test`, `revert`, `build`, `ci`, `style`, plus the picodata-specific
  prefixes `adr`, `git`, `empty`. Anything else (`sql:`, `cli:`, `traft:`, ...)
  must be moved into the scope, e.g. `refactor(sql): ...`.
* `(<scope>)` — optional, non-empty noun in parentheses.
* `!` — optional breaking-change marker before the colon.
* `<description>` — non-empty, separated from the colon by a single space.

Examples:

```
feat(sql): support JSON ->> operator
fix: reject empty replicaset on join
chore!: drop deprecated RegionBuffer::get
docs(dev): explain release-note workflow
```

The format is enforced locally and in CI by a `commit-msg` git hook driven by the
[pre-commit](https://pre-commit.com/) framework.

#### Installing the hook

The local `commit-msg` hook validates only the commit subject
(Conventional Commits). It runs the same `pre-commit` config CI uses:
[`.pre-commit-config.yaml`](./.pre-commit-config.yaml).

The hook needs `pre-commit` from the project's uv-managed environment:

```bash
make setup-hooks
```

`make setup-hooks` invokes `uv run pre-commit install --hook-type
commit-msg`, which writes `.git/hooks/commit-msg`. The first commit
after installation downloads and caches the upstream
`conventional-pre-commit` hook.

### Changelog Fragments

When your MR has user-visible impact, add a small Markdown fragment under
`release_notes/unreleased/`. The release manager consolidates all such
fragments into a single `RELEASE_NOTES.md` section at release time and
deletes them.

Internal-only MRs (pure refactor with no behavioural effect, test churn,
build tooling) do not need a fragment.

`CHANGELOG.md` (developer-facing summary) is generated separately from
commit subjects by `git-pico-cliff`; it is updated only on release
branches by `tools/release_changelog.py`. Do not edit either file by hand
outside the release-MR flow.

See [`release_notes/README.md`](./release_notes/README.md) for the full spec and
[`doc/dev/generating-changelog.md`](./doc/dev/generating-changelog.md) for the release flow.

### Merge Request Checklist

The merge request template contains required checklist items. These fields
should be reviewed and filled only when applicable; if a checklist item does not
apply, mark it as `~` instead of leaving it empty. This makes it clear that the
item was reviewed and intentionally skipped.

### Merging Merge Request

Once your MR is complete and approved, you may face long wait times due to
pipeline delays, rebases, and test flakes. You can [assign](https://docs.gitlab.com/user/project/merge_requests/#assign-a-user-to-a-merge-request) your MR to [@marge-bot](https://git.picodata.io/marge-bot)
using `Assignee` field; this bot will do rebase-retry loop and finally merge your MR.
The bot's source code is available in [this](https://git.picodata.io/core/marge-bot) repository.
