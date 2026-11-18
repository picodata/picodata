"""Equal values of DECIMAL, DOUBLE and DATETIME may be stored in several
forms, each hashed to its own bucket. A filter on such a sharding key above
a join must not route the other join side by the form of its constant: each
query sees every row of `y`, whatever form it is stored in.

`x` and `y` are sharded by `a`; every row holds one value in another form.
"""

from conftest import Cluster

FORMS = {
    "DECIMAL": ["1", "1.0", "1.00", "1.000", "1.0000"],
    "DOUBLE": ["1", "1.0", "1e0", "1.0e0"],
    "DATETIME": [f"'2000-01-01T{h:02}:00:00+{h:02}:00'::datetime" for h in range(5)],
}


def test_filter_on_a_key_stored_in_several_forms(cluster: Cluster):
    cluster.deploy(instance_count=3)
    for ty, forms in FORMS.items():
        check(cluster, ty, forms)


def check(cluster: Cluster, ty: str, forms: list[str]):
    i1 = cluster.instances[0]
    for table in ["x", "y"]:
        i1.sql(f"DROP TABLE IF EXISTS {table}")
        i1.sql(f"CREATE TABLE {table} (k INT PRIMARY KEY, a {ty}, b {ty}) DISTRIBUTED BY (a)")
        rows = ", ".join(f"({k}, {f}, {f})" for k, f in enumerate(forms, 1))
        i1.sql(f"INSERT INTO {table} VALUES {rows}")

    # The forms must land in several buckets, or nothing is checked.
    buckets = {bucket for [bucket] in i1.sql("SELECT bucket_id FROM y")}
    assert len(buckets) > 1, f"{ty}: every form hashes to {buckets}"
    # ... and on several replicasets, or a plan reading one could still pass.
    counts = [i.eval("return box.space.y:count()") for i in cluster.instances]
    assert sum(1 for c in counts if c > 0) > 1, f"{ty}: rows of y per instance {counts}"

    one, other = forms[1], forms[2]
    keys = range(1, len(forms) + 1)
    # Every form equals every other: each x row pairs with each y row once.
    expected = sorted([x, y] for x in keys for y in keys)
    for query in [
        f"SELECT x.k, y.k FROM x JOIN y ON x.b = y.a WHERE x.b = {one} AND y.a = {other}",
        f"SELECT x.k, y.k FROM x JOIN y ON x.b = y.a WHERE x.b = {one} AND (y.a = {other} OR y.a = {one})",
        f"SELECT x.k, y.k FROM x JOIN (SELECT k, a FROM y) AS y ON x.b = y.a WHERE y.a = {other}",
    ]:
        got = sorted(i1.sql(query))
        assert got == expected, f"{ty}: {query}\n" + "\n".join(i1.sql(f"EXPLAIN {query}"))
