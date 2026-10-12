## feat/sql

- The planner now propagates conditions by default. It derives conditions
  from the equalities of a query and checks them closer to the data: in
  `SELECT x.a FROM t x JOIN t y ON x.b = y.b WHERE x.b = 1` it reads `y`
  with `y.b = 1` too, before the rows of `y` move to other nodes, and a
  condition derived on a sharding key narrows the buckets the query reads.
  A condition on one input of a join moves from `WHERE` into the join
  condition or into a subquery, a `BETWEEN` whose bound reads a column
  splits into `>=` and `<=`, and contradictory equalities such as
  `a = 1 AND a = 2` become `false` at planning time. `EXPLAIN` shows each
  condition where it is checked ([!4059]).
- The new parameter `sql_predicate_propagation` (default `true`) turns this
  off via `ALTER SYSTEM`: every condition stays where the query states it.
  A change of the parameter drops the cached plans of the router
  ([!4059]).
