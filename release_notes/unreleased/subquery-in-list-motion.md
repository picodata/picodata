## fix/sql

- A query with a subquery on the left of an `IN` list in `WHERE` or
  `JOIN ... ON`, e.g. `(SELECT b FROM t WHERE a = 3) IN (b - 2, a)`, no longer
  loses rows. When the sharding key came last in the list, the rows of the
  subquery were sent only to the replicasets of their buckets, and the rows
  matching another value of the list were not found ([!4051]).
- A query with a subquery on the left of an `IN` list that the planner keeps
  as written, e.g.
  `SELECT a, (SELECT b FROM t WHERE a = 3) IN (b - 2, a) FROM t`, no longer
  fails with `distribution key failed to find a distribution key column`,
  returns `NULL` for the rows of other replicasets or loses rows. The planner
  expands a list into `OR` only in the conditions of `WHERE` and `JOIN ... ON`
  outside `CASE`, and only when the list has neither a subquery nor a column
  of a derived table among its values and is not inside another `IN`.
  Elsewhere, e.g. in the select list, `ORDER BY` or `GROUP BY`, the list stays
  as written ([!4051]).
