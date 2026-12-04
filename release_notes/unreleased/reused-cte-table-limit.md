## fix/sql

- The planner splits a join into stages when it would read more than 64
  tables, Tarantool's limit for one join, for example after expanding
  reused CTEs.
- A reused CTE whose body expands another CTE twice is materialized once.
  Nested reused CTEs no longer make the storage query grow exponentially.
