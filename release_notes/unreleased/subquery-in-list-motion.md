## fix/sql

- A query with a subquery on the left of an `IN` list, e.g.
  `(SELECT b FROM t WHERE a = 3) IN (b - 2, a)`, no longer loses rows. When
  the sharding key came last in the list, the rows of the subquery were sent
  only to the replicasets of their buckets, and the rows matching another value
  of the list were not found.
