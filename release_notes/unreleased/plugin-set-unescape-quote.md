## breaking/sql

- `ALTER PLUGIN ... SET` now reads the value by the SQL rules for a
  string literal: `''` in the value is one single quote. Before, the
  value kept the two quotes. Thus `SET svc.key = '"it''s me"'` now
  stores `it's me`. To keep two single quotes in a value, write four:
  `''''`.
  - A value that is already in `_pico_plugin_config` does not change.
  - A migration file puts `@_plugin_config.<key>` into its text as it is.
    If a script sets `migration_context.<key>` to a value with `''`, and a
    migration file uses that value inside a string literal, the result
    changes. Example: the script has
    `SET migration_context.name = '"a''''b"'`, and the migration has
    `INSERT INTO t VALUES ('@_plugin_config.name')`. Before, the row got
    `a''b`. Now the row gets `a'b`. With `'"a''b"'` in the script, the
    migration ran before and now fails with a parse error. To keep the
    old result, write each `''` in the script as `''''`.
