# Manual tests

CI does not run anything here: `test/manual` is outside `pytest.ini`'s
`testpaths`. Name the file to run it.

## Transactional block fuzz

`test_txn_block_fuzz.py` is a Jepsen-style consistency test for transactional
blocks (`DO $$ ... $$`). Client threads run blocks against every instance of a
synchronous tier at once, while an optional nemesis kills, pauses and
restarts instances underneath them. A block works either on sharded tables
or on global tables, never on both.

```
CI=1 uv run pytest test/manual/test_txn_block_fuzz.py -s
```

`CI=1` reuses the binary already in `target/`; drop it to rebuild first.
`-s` shows the report as it is printed -- without it pytest captures the
output and shows it only when the run fails. Deploying the cluster and the
final checks add a few seconds on top of `FUZZ_DURATION`; checking a
history with Elle adds considerably more, and grows with its length.

Every knob is an environment variable, listed with its default in the
module docstring. The ones worth knowing: `FUZZ_DURATION`, `FUZZ_WORKLOAD`,
`FUZZ_NEMESIS` and `FUZZ_SEED`, which is printed on every run so a finding
can be replayed.

### Workloads

`FUZZ_WORKLOAD` takes a comma separated list; the default is `bank`.

- **bank** transfers money between accounts. Every read block checks the
  invariants against the rows it saw: money is conserved, no account is
  negative, none is missing. That catches a half-applied block and nothing
  that leaves the total intact.
- **append** is Jepsen's list-append. A block reads some lists and appends
  unique elements to others; the history is checked for serializability,
  which also catches write skew, read skew, and duplicated or aborted
  appends.
- **gbank** and **gappend** are the same workloads on `DISTRIBUTED GLOBALLY`
  tables. After the run, every instance must also hold the same `gbank`
  rows as the raft leader.

### Checking the append history

The check runs through [elle-cli], a standalone jar that needs Java 21. The
jar is downloaded on first use into `~/.cache/elle-cli` (or
`$XDG_CACHE_HOME/elle-cli`) and verified against a pinned checksum;
`ELLE_CLI_JAR` points at a jar of your own instead. Without `java` the
append workloads fail before the cluster is deployed.

```
FUZZ_WORKLOAD=append CI=1 uv run pytest test/manual/test_txn_block_fuzz.py -s
```

Three deliberately corrupted copies of the history are checked too, and the
run fails unless each one is flagged -- a checker that silently stopped
working would otherwise look exactly like a pass:

```
elle list-append serializable: valid? True
negative control duplicate-elements: flagged
negative control incompatible-order: flagged
negative control G1a: flagged
```

### Faults

`FUZZ_NEMESIS` is `none` by default. It takes `all`, or a comma separated
list of `kill`, `pause`, `restart`, `leader` and `compact`, one applied
every `FUZZ_NEMESIS_PERIOD` seconds. A long run under every fault:

```
FUZZ_WORKLOAD=bank,append FUZZ_NEMESIS=all FUZZ_DURATION=900 \
    CI=1 uv run pytest test/manual/test_txn_block_fuzz.py -s
```

A fault run can end as `skipped`: the faults left an instance Offline and
nothing brought it back, so there was no healthy cluster left to check. That is
a known liveness gap rather than a finding of this harness. The recorded
append history is still checked, a consistency violation still fails the run,
and without a nemesis the same state fails too.

### Reading a failure

The report ends with `valid? False` when a consistency anomaly or an
unexpected error was recorded, and each one is printed with the block that
produced it and the instance it ran against. The run directory, printed at
the start, keeps the history, the faults the nemesis applied with their
timestamps (one JSON object per line), and Elle's own explanation of every
anomaly it found.

The workload stops at the first anomaly, so the report shows the finding
rather than the errors it would go on to cause. An anomaly is still not
automatically a database bug -- a crash can come from the machine, the OOM
killer or a full disk, and an error can be misclassified -- so place it
against the fault log and replay it with the same `FUZZ_SEED`.

[elle-cli]: https://github.com/ligurio/elle-cli
