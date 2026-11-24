"""Tests for the trigger API of the `tarantool` crate in a plugin, through
the plugin `testplug_triggers` (the service `TriggerWatchService` in
test/plugins/testplug).

The service and its triggers write events to the Lua table
`_G.trigger_journal`: "start" and "stop" from the service callbacks, and
"replace <table> <id>", "commit <table> <id>" and "rollback <table> <id>"
from the triggers. A test writes data and compares the journal with the
events that it expects.
"""

import pytest

from conftest import Cluster, Instance, Retriable, TarantoolError

PLUGIN = "testplug_triggers"
SERVICE = "trigger_watch_service"
VERSION = "0.1.0"
TIER = "default"

ENABLE = f"ALTER PLUGIN {PLUGIN} {VERSION} ENABLE"
DISABLE = f"ALTER PLUGIN {PLUGIN} {VERSION} DISABLE"
ADD_SERVICE = f"ALTER PLUGIN {PLUGIN} {VERSION} ADD SERVICE {SERVICE} TO TIER {TIER}"
REMOVE_SERVICE = f"ALTER PLUGIN {PLUGIN} {VERSION} REMOVE SERVICE {SERVICE} FROM TIER {TIER}"


def create_tables(instance: Instance, with_global: bool = False) -> None:
    instance.sql("CREATE TABLE trg_watch (id UNSIGNED PRIMARY KEY) DISTRIBUTED BY (id)")
    if with_global:
        instance.sql("CREATE TABLE trg_global (id UNSIGNED PRIMARY KEY) DISTRIBUTED GLOBALLY")


def enable_plugin(instance: Instance) -> None:
    instance.sql(f"CREATE PLUGIN {PLUGIN} {VERSION}")
    instance.sql(ADD_SERVICE)
    instance.sql(ENABLE)


def take(instance: Instance) -> list[str]:
    """Returns the journal of the instance and clears it."""
    return instance.eval("local j = _G.trigger_journal or {}; _G.trigger_journal = {}; return j")


def wait_and_take(instance: Instance, event: str) -> list[str]:
    """Waits until the journal has `event`, then returns the journal and clears it."""

    def check():
        assert event in instance.eval("return _G.trigger_journal or {}")

    Retriable().call(check)
    return take(instance)


def commits(journal: list[str]) -> list[str]:
    """The commit events of the journal. A statement that is rolled back
    also fires on_replace: the raft leader checks a DML on a global table
    in a transaction that it rolls back (`prepare_proposal` in src/cas.rs)."""
    return [e for e in journal if e.startswith("commit ")]


def test_triggers_run_on_every_instance(cluster: Cluster):
    # One replicaset: a master and a replica.
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=2)
    create_tables(i1, with_global=True)
    # The enable returns after on_start ran on every instance.
    enable_plugin(i1)
    for i in [i1, i2]:
        assert take(i) == ["start"]

    # Raft apply on each instance.
    i1.sql("INSERT INTO trg_global VALUES (1)")
    for i in [i1, i2]:
        assert commits(wait_and_take(i, "commit trg_global 1")) == ["commit trg_global 1"]

    # A local write on the master, replication on the replica.
    i1.sql("INSERT INTO trg_watch VALUES (2)")
    for i in [i1, i2]:
        assert commits(wait_and_take(i, "commit trg_watch 2")) == ["commit trg_watch 2"]


def test_failed_statement_runs_on_rollback(cluster: Cluster):
    [i1] = cluster.deploy(instance_count=1)
    create_tables(i1)
    enable_plugin(i1)
    assert take(i1) == ["start"]

    # The second row fails after the first one is written, and the
    # transaction rolls back.
    with pytest.raises(TarantoolError, match="Duplicate key"):
        i1.sql("INSERT INTO trg_watch VALUES (5), (5)")
    assert take(i1) == ["replace trg_watch 5", "rollback trg_watch 5"]
    assert i1.sql("SELECT * FROM trg_watch") == []


# Each pair stops the service and then starts it again.
@pytest.mark.parametrize(
    "stop, start",
    [
        pytest.param(DISABLE, ENABLE, id="disable_plugin"),
        pytest.param(
            REMOVE_SERVICE,
            ADD_SERVICE,
            id="remove_service",
            marks=pytest.mark.xfail(
                reason="ADD SERVICE to an enabled plugin drops the service after on_start, "
                "https://git.picodata.io/core/picodata/-/work_items/3365",
                strict=True,
            ),
        ),
    ],
)
def test_stop_removes_the_triggers(cluster: Cluster, stop: str, start: str):
    [i1] = cluster.deploy(instance_count=1)
    create_tables(i1)
    enable_plugin(i1)
    i1.sql("INSERT INTO trg_watch VALUES (1)")
    assert take(i1) == ["start", "replace trg_watch 1", "commit trg_watch 1"]

    i1.sql(stop)
    # on_stop can run after the statement returns: a disable runs it in
    # another fiber, and nothing waits for it
    # (https://git.picodata.io/core/picodata/-/work_items/3302).
    assert wait_and_take(i1, "stop") == ["stop"]
    i1.sql("INSERT INTO trg_watch VALUES (2)")
    assert take(i1) == []

    # The service can be started again.
    i1.sql(start)
    i1.sql("INSERT INTO trg_watch VALUES (3)")
    assert take(i1) == ["start", "replace trg_watch 3", "commit trg_watch 3"]

    # A drop of the table removes its trigger. The next stop then drops a
    # guard whose trigger is already gone.
    i1.sql("DROP TABLE trg_watch")
    i1.sql(stop)
    assert wait_and_take(i1, "stop") == ["stop"]
    # A new table with the same name has no triggers.
    create_tables(i1)
    i1.sql("INSERT INTO trg_watch VALUES (4)")
    assert take(i1) == []


def test_triggers_run_after_a_restart(cluster: Cluster):
    [i1] = cluster.deploy(instance_count=1)
    create_tables(i1)
    enable_plugin(i1)
    assert take(i1) == ["start"]

    # The shutdown stops the service while its triggers are live.
    assert i1.terminate() == 0
    i1.start()
    i1.wait_online()

    # On boot, the plugin starts from the catalog. The restart cleared the
    # journal.
    assert wait_and_take(i1, "start") == ["start"]
    i1.sql("INSERT INTO trg_watch VALUES (1)")
    assert take(i1) == ["replace trg_watch 1", "commit trg_watch 1"]
