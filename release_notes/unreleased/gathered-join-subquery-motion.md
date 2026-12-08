## perf/sql

- A subquery in the `ON` of a join whose other input is gathered on the router
  (a derived table with `ORDER BY .. LIMIT`, `DISTINCT` or an aggregate) is
  no longer copied to every node when the rows it needs are already there. A
  subquery over a global table, or one sharded by the column it is compared
  with, now runs in place, as it does in a `WHERE` over the join.
- A subquery in an `OR` branch of a join with a global table is no longer
  copied to every node when it is compared with the sharding key of the other
  input.
