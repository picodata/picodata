## fix/sql

- A query with an `IN` list that the planner keeps as written now runs on all
  the replicasets its rows are on. Such a list was routed by one of its values,
  or by the rows of its subquery, only: the query lost rows, and `DELETE` and
  `UPDATE` skipped them. The planner keeps a list that has a subquery or a
  column of a derived table among its values, e.g. `a IN (1, (SELECT ...))` or
  `SELECT a FROM (SELECT a, b FROM t) AS s WHERE a IN (1, b)`, and since 26.1.5
  and 26.2.1 also an `IN` inside another `IN`: `(a IN (1, 2, 3)) IN (true)`
  ([!4051]).
