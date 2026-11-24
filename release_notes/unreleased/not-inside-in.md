## fix/sql

- A condition such as `(NOT (a = 1 OR a = 3)) IN (TRUE, TRUE)` no longer
  returns wrong rows, and `DELETE` with it no longer removes extra rows. It
  happened in `WHERE` and `JOIN ... ON` with `NOT` over `AND` or `OR` inside
  an operand of an `IN` that is the whole condition.

- An `IN` list under a `NOT` that is the whole condition now goes to the
  storage and to EXPLAIN as written, not as a chain of comparisons. So a
  condition such as `a NOT IN (...)` with a list of about 200 values or more
  no longer fails on the storage with "Number of nodes in expression tree
  exceeds the limit".
