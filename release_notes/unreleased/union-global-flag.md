## perf/sql

- A `UNION` or `UNION ALL` of a global and a sharded table now sends the same
  local SQL to every replicaset, with the global part under a boolean
  parameter that is true on one replicaset only. The router no longer copies
  the plan of such a query for each execution on one node or one replicaset
  ([!4083]).
- `EXPLAIN` shows the program of such a motion as `SerializeAsEmptyTable`
  instead of `SerializeAsEmptyTable(true)`. `EXPLAIN (RAW)` shows the global
  part as `SELECT * FROM (...) WHERE true` for the replicaset that reads it
  and as `... WHERE false` for the others; the plan of the latter still lists
  the scans of the global part, which do not run there ([!4083]).
