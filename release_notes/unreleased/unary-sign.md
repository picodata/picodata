## fix/sql

- The unary `-` and `+` apply to any numeric expression, as in `-(42)`,
  `- a` or `-(a + b)`. Before, only a number literal could take a sign
  (`-42`), and anything else was a parsing error. A sign binds tighter
  than `*` and looser than `::` and `[]`: `-a::int` is `-(a::int)`.
  The exception is a sign directly before a digit, which is a part of the
  number: `-42::text` is `(-42)::text`, as before, but `- 42::text` is
  `-(42::text)`, a type error. PostgreSQL gives the error for both.
- `a ++ 2` and `a +- 2` are `a + (+2)` and `a + (-2)` now, as in
  PostgreSQL, instead of a parsing error.
- `--` after an expression is always a parsing error. Before, `a --1` was
  read as `a - (-1)`, but in SQL `--` starts a comment, which Picodata does
  not support. Write `a - -1` instead. `--` and `++` before an operand are
  still an error too.
- A stored procedure with `--` in its body, as in `SET b = b --1`, gives a
  parsing error on `CALL` after the upgrade: the body is parsed again on each
  call. Find such procedures before the upgrade with
  `SELECT name, body FROM _pico_routine WHERE body LIKE '%--%'`, and create
  them again with `- -1`, which works in the old version too. `DROP PROCEDURE`
  also removes the privileges on the procedure, so grant them again.
