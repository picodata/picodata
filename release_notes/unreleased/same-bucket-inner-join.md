## perf/sql

- The planner can skip Full and Segment motions for an inner join of simple
  table scans, filters, and projections when both inputs use the same bucket.
  This also works when a CTE or derived table omits its sharding key.
- When both inputs filter `bucket_id` with the same parameter, `UNION`,
  `UNION ALL`, and `EXCEPT` can run in one storage stage. `EXCEPT` keeps a
  motion when its left input computes a scalar aggregate on storage.
