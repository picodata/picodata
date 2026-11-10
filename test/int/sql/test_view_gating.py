import pytest
from conftest import Cluster, TarantoolError


def test_user_cannot_create_or_drop_view(cluster: Cluster):
    (i1,) = cluster.deploy(instance_count=1)

    # Views are available only to system migrations so far. A user
    # connection must get a clear error, not a syntax error.
    with pytest.raises(TarantoolError, match="CREATE VIEW is not supported yet"):
        i1.sql("CREATE VIEW v AS SELECT 1 AS a")
    with pytest.raises(TarantoolError, match="DROP VIEW is not supported yet"):
        i1.sql("DROP VIEW v")
