import pytest
from framework.sqltester import (
    AbstractCluster,
    IprotoRunner,
    sql_test_file,
)


# ALTER SYSTEM is superuser-only by design, and the pgproto runner
# connects as an unprivileged user, so the snapshot runs under the
# iproto runner only: it connects as admin and executes on the raft
# leader. This mirrors the master-side `TEST-MATRIX: iproto-2rsX1`
# header of the snapshot file.
@pytest.mark.parametrize("runner_cls", [IprotoRunner], scope="class")
@sql_test_file("raft_wal_mode.sql")
class TestRaftWalMode(AbstractCluster):
    params: list = []
    instance_count: int = 2
