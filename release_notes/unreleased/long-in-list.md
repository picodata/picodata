## fix/sql

- A query with a long `IN` or `NOT IN` list, from a few hundred values,
  no longer overflows the stack and crashes the instance.
