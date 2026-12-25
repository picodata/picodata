# Release Notes

User-facing changelog of picodata releases, compiled from
per-MR fragments in `release_notes/unreleased/` at release
time. See `doc/dev/generating-changelog.md` for the release
flow.

## [26.3.1] - 2026-12-25

For changes see the [26.3.1-rc1](#2631-rc1---2026-12-07) and [26.3.1-rc2](#2631-rc2---2026-12-24) sections below.

## [26.3.1-rc2] - 2026-12-24

### Features

#### sql

- The planner now propagates conditions by default. It derives conditions
  from the equalities of a query and checks them closer to the data: in
  `SELECT x.a FROM t x JOIN t y ON x.b = y.b WHERE x.b = 1` it reads `y`
  with `y.b = 1` too, before the rows of `y` move to other nodes, and a
  condition derived on a sharding key narrows the buckets the query reads.
  A condition on one input of a join moves from `WHERE` into the join
  condition or into a subquery, a `BETWEEN` whose bound reads a column
  splits into `>=` and `<=`, and contradictory equalities such as
  `a = 1 AND a = 2` become `false` at planning time. `EXPLAIN` shows each
  condition where it is checked ([!4059](https://git.picodata.io/core/picodata/-/merge_requests/4059)).
- The new parameter `sql_predicate_propagation` (default `true`) turns this
  off via `ALTER SYSTEM`: every condition stays where the query states it.
  A change of the parameter drops the cached plans of the router
  ([!4059](https://git.picodata.io/core/picodata/-/merge_requests/4059)).

### Bug fixes

#### cluster

- Fixed a leak of file descriptors while another instance is unreachable, e.g.
  its host is down. Every attempt to connect to it that timed out left a socket
  open, and in the end the instance failed with `Too many open files`
  ([!4164](https://git.picodata.io/core/picodata/-/merge_requests/4164)).

#### plugin

- Fixed an instance abort when a plugin called the CAS API under a user
  with no access to the internal `_raft_*` system spaces: the plugin CAS
  route did not elevate to admin, so the raft index read failed with
  AccessDenied and the error was unwrapped into a panic ([!4108](https://git.picodata.io/core/picodata/-/merge_requests/4108)). The
  route now elevates to admin, like `pico.cas` and `pico.batch_cas` do.
- The CAS entry points elevate with a fiber-local user switch instead of
  a session-wide one: while a CAS or DDL request of a connection is in
  progress, other requests of the same connection no longer run with the
  elevated credentials ([!4108](https://git.picodata.io/core/picodata/-/merge_requests/4108)).

#### sql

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

#### webui

- Log internal HTTP API errors and response serialization failures at error level,
  including failures to fetch remote instance details.

### Documentation

#### plugins

- Added a guide to developing plugin WebUI pages, including asset packaging,
  manifest declarations, custom elements, the WebUI SDK, and design tokens.

### Performance

#### sql

- A subquery in the `ON` of a join whose other input is gathered on the router
  (a derived table with `ORDER BY .. LIMIT`, `DISTINCT` or an aggregate) is
  no longer copied to every node when the rows it needs are already there. A
  subquery over a global table, or one sharded by the column it is compared
  with, now runs in place, as it does in a `WHERE` over the join.
- A subquery in an `OR` branch of a join with a global table is no longer
  copied to every node when it is compared with the sharding key of the other
  input.

- A `UNION` or `UNION ALL` of a global and a sharded table now sends the same
  local SQL to every replicaset, with the global part under a boolean
  parameter that is true on one replicaset only. The router no longer copies
  the plan of such a query for each execution on one node or one replicaset
  ([!4083](https://git.picodata.io/core/picodata/-/merge_requests/4083)).
- `EXPLAIN` shows the program of such a motion as `SerializeAsEmptyTable`
  instead of `SerializeAsEmptyTable(true)`. `EXPLAIN (RAW)` shows the global
  part as `SELECT * FROM (...) WHERE true` for the replicaset that reads it
  and as `... WHERE false` for the others; the plan of the latter still lists
  the scans of the global part, which do not run there ([!4083](https://git.picodata.io/core/picodata/-/merge_requests/4083)).

## [26.3.1-rc1] - 2026-12-07

### Breaking changes

- Removed the deprecated `-a`/`--auth-type` option from `picodata expel`.
  The authentication method is now always detected automatically.
- Removed the deprecated `.proc_cas`, `.proc_runtime_info`,
  `.proc_enable_all_plugins`, and `.proc_update_instance` RPC procedures.
  Use `.proc_cas_v2`, `.proc_runtime_info_v2`, `.proc_before_online`, and
  `.proc_update_instance_v2`, respectively.
- Removed the deprecated SQL function `instance_uuid()`. Use
  `pico_instance_uuid()` instead.
- Removed compatibility shims for rolling upgrades from Picodata 25.5.x and
  for system catalogs older than 25.5.3 ([!3404](https://git.picodata.io/core/picodata/-/merge_requests/3404)).

#### pgproto

- Removed the `pico.pg_*` Lua functions and the `.proc_pg_*` procedures.
  They gave access to the PostgreSQL protocol statements and portals and
  were used only by tests. Use a PostgreSQL client instead.

#### sql

- An SQL query that takes too many parser steps fails with `query is too
  complex to parse`; before, it was parsed however long it took. By
  default this rejects correct queries longer than about 170 KB of a dense
  list like `select x, x, ...` or about 700 KB of ordinary SQL: raise
  `sql_parse_step_max` or set it to `0` for them. A query nested deeper
  than 90 levels may fail whatever the setting: split it ([!3967](https://git.picodata.io/core/picodata/-/merge_requests/3967)).

### Features

- Switched the `binary_data_decoding` compat option to `'new'`, so MessagePack
  `BIN` values now decode in Lua as the `varbinary` cdata type instead of a
  plain Lua string, keeping `BIN` and `STR` distinguishable.

#### acl

- Removed the limit on the number of roles. Before, users and roles
  together were limited to 128.
- Raised the limit on the number of users from 128 to 512. Builtin users
  count against it, roles do not. 27 places are kept for the system
  users of later versions, so 482 users can be created. When the limit
  is reached, `CREATE USER` fails with an error.

#### build

- Picodata now uses jemalloc instead of glibc `malloc`. The allocator is
  linked statically and, on Linux, replaces `malloc` for the whole process,
  including Tarantool and plugins. On TPC-B this gives about 10% more
  transactions per second. Build with `--no-default-features` to use the
  system allocator.

#### cli

- `picodata --version`, `picodata -VV` and the startup log now show the
  memory allocator in use, including one loaded with `LD_PRELOAD`.

- Added `picodata export`, which writes a logical dump of the cluster
  schema (tables and indexes) as plain SQL. The interface is modeled after
  `pg_dump`, and the dump is restored by passing it to `psql`:

  ```
  picodata export -s 'host=192.168.0.1 port=4327 user=admin' -f schema.sql
  psql 'host=192.168.0.2 port=4327 user=admin' -f schema.sql
  ```

  Only the schema can be exported for now, so `-s/--schema-only` is
  required. Connecting over TLS is not supported yet.

#### config

##### picodata log level can now be changed dynamically

You can change the log level of a picodata instance by using new SQL syntax:

```sql
ALTER SYSTEM SET LOCAL log_level = 'warn';
ALTER SYSTEM SET LOCAL log_level TO 'warn'; -- alternative syntax
```

This command will update the log level of an instance without needing to change the config file or restarting.
The config change is volatile and will not persist between restarts.

You can also restore the log level configured via the configuration file using this command:

```sql
ALTER SYSTEM RESET LOCAL log_level;
ALTER SYSTEM SET LOCAL log_level TO DEFAULT; -- alternative syntax
```

###### Retrieving current configuration

You can also retrieve the currently effective log level using the new `pico_log_level` SQL function:

```sql
SELECT pico_log_level();

> 'info'
```

You can also retrieve the list of all defined log levels and their numerical values (larger numbers are more verbose):

```sql
SELECT pico_log_level_map();

> {"fatal":0,"system":1,"error":2,"crit":3,"warn":4,"info":5,"verbose":6,"debug":7}
```

- Added `governor_ddl_rpc_timeout` (default 30s). The governor now applies
  global schema changes (`CREATE TABLE`, `CREATE INDEX`, `TRUNCATE`) and backups
  with this dedicated timeout instead of `governor_common_rpc_timeout` (7s). A
  slow apply, such as creating the first vinyl object on a loaded disk, is no
  longer cut short and restarted behind an exponential backoff. The timeout is
  separate from `governor_common_rpc_timeout` so raising it does not affect
  raft-level unreachability detection.

- Raised the default of `governor_common_rpc_timeout` from 3s to 7s to give
  ordinary governor RPCs and raft message delivery more headroom before timing
  out. On upgrade a cluster is moved to 7s only if its stored value is still
  exactly the old 3s default, so any value tuned to something other than 3s is
  kept.

#### http

- Added the `jwt_auth_token_lifetime` (default 1800 seconds) and
  `jwt_refresh_token_lifetime` (default 432000 seconds) parameters, which
  configure the HTTP API token lifetimes via `ALTER SYSTEM`. The `refresh`
  token lifetime must be greater than the `auth` token lifetime.
  The default token lifetimes are now shorter: 30 minutes instead of
  24 hours for the `auth` token and 120 hours instead of 1 year for the
  `refresh` token. This strengthens security and is a prerequisite for
  the upcoming `refresh` token revocation mechanism.

- Added `DELETE /api/v1/session` to revoke a refresh JWT cluster-wide. Revocations
  persist across restarts and are removed after token expiration plus 60 seconds.
  The endpoint rejects tokens identified as `auth` with `401` / `invalid token type`,
  regardless of signature validity or expiration. Other nonempty Bearer tokens
  receive `204 No Content`, regardless of token validity or user privileges.
  Existing access tokens expire normally.
  During a rolling upgrade, refresh keeps working and logout remains a no-op
  until the revocation table is created by the catalog migration.

#### plugin

- Plugins can extend the built-in WebUI with their own pages. Declare pages
  in the manifest's `webui` section (`slug`, `title`, `entry`, and optional
  `auth`) and package their assets under `assets/webui/` in the plugin's
  installation directory. Enabled plugins appear in the navigation sidebar,
  with pages available at `/plugin/<plugin>/<slug>`. Picodata serves their
  assets at `/plugin-ui/<plugin>/<version>/` and loads each page from an ES
  module exporting an `HTMLElement` class. Pages use the WebUI session by
  default (`auth: cluster`); `auth: plugin` lets a page manage its own
  authentication and open without a WebUI login. Navigation titles support
  translations, and pages can supply custom SVG icons.
  Also added `@picodata/ui-kit` with the plugin WebUI SDK types and shared design
  tokens. The host provides each page with the current theme, locale, API
  base URL, session token, and session refresh through `webuiSdk`.
  `@picodata/webui-sdk-dev` supplies the same SDK contract and a mounting
  helper for standalone local previews.

- A plugin can write its own events to the instance audit log through `picodata_plugin::audit!`
  macro or by defining their own specialized one using `picodata_plugin::define_audit!`. To
  accommodate plugin events, audit log events now include a `subsystem` field: core picodata
  events set it to `picodata`, while plugin-written events put the plugin name there, allowing
  developers to keep separate event `title` namespaces
  ([!3740](https://git.picodata.io/core/picodata/-/merge_requests/3740)).

  ```json lines
  // picodata event (subsystem="picodata")
  {"id":"1.0.1","time":"2026-09-29T13:28:01.654+0300","message":"audit log is ready","subsystem":"picodata","title":"init_audit","severity":"low"}
  // plugin event (subsystem="shavery")
  {"id":"1.0.15","time":"2026-09-29T13:28:02.792+0300","message":"shaved yak `1`","subsystem":"shavery","title":"shave_yak","severity":"high","name":"1","initiator":"shaver"}
  ```

- A plugin can validate a WebUI JWT through `picodata_plugin::authentication::validate_jwt`.
  It accepts a bare token or the whole `Authorization` header value and returns the user name
  and roles from the token. Checking the roles is up to the plugin. When WebUI auth is disabled
  (`jwt_secret` is empty), it returns `None`. Expired tokens fail with the new `JwtExpired` error
  code, so a client knows to refresh its session. Malformed, forged and refresh tokens fail with
  the new `JwtInvalid` code.

#### replication

- Every tier now runs Tarantool elections in `election_mode = "manual"`,
  whatever its `replication_mode` is. The governor still designates the
  master in `_pico_replicaset` and promotes it in an election. A master which
  lost the majority of its replicaset is fenced and can no longer accept
  writes.
- The Tarantool system spaces (`_space`, `_index`, `_user`, `_priv`, `_func`
  and the rest) are now synchronous in every tier: a schema or access change
  is confirmed by the synchro quorum of each replicaset.
- Upgrade from 26.2 is supported. Nothing changes until `cluster_version` is
  bumped, that is until every instance runs the new version.
- The real breakages are behaviour changes:
  - An async replicaset of 3 with 2 members down used to be writable after
    failing over to the survivor. Now it stays read-only until one of them
    comes back. A replicaset of 2 still fails over to the remaining instance.
  - One replicaset below its quorum blocks DDL in the whole cluster,
    including other tiers.
  - DDL in async tiers now waits for the synchro quorum to confirm it, so it
    is slower.
  - An old master which comes back with writes the new master doesn't have
    no longer spreads them to the replicaset: the other instances reject them
    and stop replicating from it. Before, they were merged into the new
    master.

#### sql

- A system catalog migration can declare columns of type `ANY` and `ANY[]` in
  `CREATE TABLE` and `ALTER TABLE ADD COLUMN`. A column of this type accepts a
  value of every type, so it has no type safety: it is for the tables of
  system migrations. Any other statement, admin included, gets
  `the type ANY is available only to system migrations`.
- A column of type `ANY` cannot be `NOT NULL` (it accepts NULL whatever the
  declaration says) and cannot be part of a primary key, as an `ARRAY` column
  cannot.
- An expression of type `ANY` needs an explicit cast where the type decides,
  as in `count(val::int)`. Rows of different value types in one `VALUES` list
  need a cast or one `INSERT` per row.

- The `WHERE bucket_id = <CONST>` filter now avoids `Motion(Full)` insertion and
  routes the query to a single storage. This optimization also helps execute
  transactions locally and queries with `OPTION(forward = off)`.

- New statements `CREATE VIEW` and `DROP VIEW`. A view is a named query:
  a query that reads the view runs the query of the view as a subquery.
  The definitions of views are kept in the new system table
  `_pico_view`, which the catalog upgrade creates on an existing
  cluster.
- Tab completion in psql does not work until the catalog upgrade creates
  `_pico_view`: the query that psql sends reads the table, and the missing
  table stops completion for all names.
- The two statements are not available to users yet: only the system
  catalog upgrade runs them. A user connection gets
  `CREATE VIEW is not supported yet`.

- Added `CROSS JOIN`. `a CROSS JOIN b` gives all the pairs of rows of `a` and
  `b`, the same as `a INNER JOIN b ON true`.

- Support the `CURRENT_USER` function. As in PostgreSQL, it is written without
  parentheses and returns the name of the user whose privileges the query is
  executed with, e.g. `SELECT * FROM notes WHERE owner = CURRENT_USER`. It can
  be used in projections, filters, `GROUP BY`, `VALUES`, DML and procedure
  bodies.

- Added the `DISCARD CACHE` statement, which flushes node-local SQL caches on
  the instance executing it. The call is not broadcast cluster-wide, requires
  superuser privileges and returns the number of evicted entries:

  ```sql
  DISCARD CACHE SQL_STMT;   -- storage statement cache
  DISCARD CACHE SQL_ROUTER; -- router logical plan cache
  DISCARD CACHE SQL_BLOCK;  -- anonymous block pattern cache
  DISCARD CACHE;            -- all of the above
  ```

- A sharding key fixed through equalities with other columns now selects
  one bucket too. For example, `SELECT count(*) FROM t WHERE id = x AND x = $1`
  and `SELECT count(*) FROM (SELECT id FROM t WHERE id = $1) s JOIN t ON s.id = t.id`
  now run on that bucket's storage without moving data through the router.
  This works for sharding keys of the `INT`, `TEXT`, `UUID` and `BOOL` types.
  Equal `DECIMAL`, `DOUBLE` and `DATETIME` values can be stored in different
  forms that land in different buckets, so an equality on such a key no longer
  proves that a statement reads one bucket ([!3989](https://git.picodata.io/core/picodata/-/merge_requests/3989)).
- An `INNER JOIN` of a global table with a sharded input that has no rows,
  e.g. `SELECT * FROM g JOIN (SELECT a FROM t WHERE false) s ON g.a = s.a`,
  now reads no bucket: `EXPLAIN (BUCKETS)` shows `buckets = []` for it instead
  of `buckets = any` ([!3989](https://git.picodata.io/core/picodata/-/merge_requests/3989)).
- Conditions of one query block that conflict only together, e.g.
  `SELECT count(*) FROM (SELECT a FROM t WHERE a = 1) l JOIN (SELECT a FROM t WHERE a = 2) r ON l.a = r.a`
  or `SELECT * FROM (SELECT a, b FROM t WHERE b = 1) q WHERE q.b = 2`, now
  prove the result empty: `EXPLAIN (BUCKETS)` shows `buckets = []` or
  `buckets = any` for them, and `count(*)` over such a result runs in one
  stage on one node ([!4050](https://git.picodata.io/core/picodata/-/merge_requests/4050)).

- The `FMT` option of `EXPLAIN` now applies to the `BUCKETS` facet: a long list
  of buckets is split across lines instead of being printed as a single line.

- `EXPLAIN (RAW, BUCKETS)` now shows a `buckets = ...` line for each query of
  a transactional `DO` block. Queries that can run on any node show `buckets = any`.
  Examples of such queries are an `IF` condition with only constants and a
  `LET` with a literal value. The location in a stage header is now the
  location of the query of that stage.
- `EXPLAIN` now accepts transactional blocks that cannot be executed, for
  example blocks with queries on different buckets or queries that move
  data. Use `EXPLAIN` to find the query that causes the problem. If a query
  cannot run in a transaction, `EXPLAIN` shows the reason in place of its
  local SQL. The `BUCKETS` facet shows the union of the buckets of all
  queries. The `RAW` facet shows the buckets of each query. `EXPLAIN` also
  accepts a block with a query on all buckets or on no bucket. For an
  `INSERT` with more than one row, and with rows on different buckets,
  `EXPLAIN` shows each row with its own `bucket_id`.

- Introduce the `VERBOSE` option of `EXPLAIN`, which prints the whole list of
  buckets in the `BUCKETS` facet. Without it, only as many buckets as fit into
  a single line are printed, followed by the number of buckets left out, e.g.
  `... (11 more)`. Such a list stays on one line even with the `FMT` option.

- `EXPLAIN` no longer prints the `output (...)` column list after a `group by`
  node. It repeated the child's columns verbatim, `bucket_id` and columns the
  query never references included, and doubled the height of every `group by`
  under `EXPLAIN (FMT)`. A grouped plan that used to read
  `group by (t1.a::int) output (t1.a::int -> a, t1.bucket_id::int -> bucket_id, t1.b::int -> b)`
  now reads `group by (t1.a::int)`. Column lists are unchanged on `projection`
  and on a `SELECT` without a scan, the nodes that decide a plan's output.

- Support the PostgreSQL type name `FLOAT8` as an alias for `DOUBLE`, e.g.
  `CREATE TABLE t (id INT PRIMARY KEY, a FLOAT8)` or `CAST('1.5' AS FLOAT8)`.

- New scalar function `format`, as in PostgreSQL: `format('%I = %L', 'My
  Col', 'it''s')` gives `"My Col" = 'it''s'`. It supports the specifiers
  `%s`, `%I`, `%L` and `%%`, and makes values of any type into text as
  `::text` does.

- Added a native `JSON` data type ([!3428](https://git.picodata.io/core/picodata/-/merge_requests/3428)). A `JSON` column stores a parsed
  document rather than its text, so values are validated on the way in,
  normalized to a canonical form (object keys sorted, duplicate keys dropped,
  integer encodings unified) and compared as documents rather than as strings.
- A `JSON` value is produced by casting text to it, either as `'{"a": 1}'::json`
  or as `CAST('{"a": 1}' AS JSON)`. Invalid text is rejected at planning time.
- `CAST(json AS TEXT)` serializes the whole document, matching PostgreSQL's
  `jsonb::text`. JSON `null` stays a JSON value and is distinct from SQL `NULL`.
- Subscripting reads into a document: `data['key']` for objects and
  `data[0]` for arrays, both zero-based like PostgreSQL's `jsonb`.
  `json_extract_path` accepts the new type as well.
- `DISTINCT`, `GROUP BY`, `count()` and equality work on `JSON` columns.
- Over the PostgreSQL protocol a `JSON` column is advertised as `jsonb`, and
  `jsonb` bound parameters are accepted.
- `JSON` columns cannot take part in a primary key, a sharding key or an index.
- Arrays of `JSON` (`json[]`) are not supported.

- The `sql_vdbe_opcode_max` and `sql_motion_row_max` limit errors now tell how
  to adjust the limit: with `OPTION (<name> = <new_limit>)` in the query or
  globally via `ALTER SYSTEM`.

- Support `WAIT APPLIED GLOBALLY/LOCALLY` syntax for plugin operations
  (`CREATE PLUGIN`, `ALTER PLUGIN`, `DROP PLUGIN`).
- Plugin operations have `WAIT APPLIED GLOBALLY` semantic by default now.

- Datetime parsing has been aligned with PostgreSQL, and many new formats are
  now available, for example:
  - `2017-09-24 02:59:59`
  - `2017-09-24 02:59`
  - `2017-09-24 02:59:59 +03:00`
  - `24 Sep 2017`
  - `Sun Sep 24 02:59:59 2017 MSK`
  - `20170924`
  - `2017-09-24 2:59:59 PM`
- Datetimes in bind parameters and constant casts are now parsed the same way
  as on the storages.
- `TO_DATE` with an empty format accepts the same formats as a cast to
  `DATETIME`, so `10/11/2025` is read as October 11.
- Time zone names such as `Europe/Moscow` and abbreviations such as `MSK` are
  resolved with the system time zone database, so the `picodata` package now
  depends on `tzdata`.

- New scalar function `pico_size_pretty`, as `pg_size_pretty` in PostgreSQL:
  `pico_size_pretty(10485760)` gives `10 MB`. It takes an `int` or a `decimal`
  size in bytes and gives the same text as PostgreSQL.
- New scalar function `pico_num_pretty`, which gives a number as `llvm-cov`
  gives counts: `pico_num_pretty(1234567)` gives `1.23M`. It takes an `int` or
  a `decimal`.
- New scalar function `pico_sql_pretty`, which formats a query as
  `EXPLAIN (RAW, FMT)` shows it. If formatting changes the tokens of the query,
  the function gives the query unchanged.

- A statement whose data is on one bucket, including subqueries, `SELECT`
  without `FROM`, window functions, `UNION` and `EXCEPT`, now runs on that
  bucket's storage without moving data through the router. The same parameter
  in several sharding-key filters now selects one bucket, like the same
  literal, e.g. `SELECT * FROM t WHERE id = $1 AND x IN (SELECT x FROM s WHERE id = $1)`.
  Such statements are now allowed in transactional blocks.

- Columns in `PRIMARY KEY` and `CREATE INDEX` now accept an optional `ASC`
  or `DESC` sort order modifier. For example, `PRIMARY KEY (a DESC, b ASC)`,
  `id UNSIGNED PRIMARY KEY DESC`, and `CREATE INDEX ... (a ASC, b DESC)`.
  The default order remains `ASC`. Explicit sort order is supported only
  for `TREE` indexes.
- The virtual `bucket_id` column can be the first part of a primary key with
  its own sort order, for example `PRIMARY KEY (bucket_id DESC, id ASC)`.

- Added the `sql_parse_step_max` parameter (default 30 000 000 steps,
  about 0.1 s), which caps the parser steps of an SQL query via
  `ALTER SYSTEM`. `0` removes the cap, but not the budget of 350 steps
  per byte of the query ([!3967](https://git.picodata.io/core/picodata/-/merge_requests/3967)).

- Added the table functions `generate_series(start, stop[, step])` and
  `unnest(array)` in `FROM`. A function gives the column `value`, and
  `WITH ORDINALITY` adds the column `ordinality` with the row numbers.
  `generate_series` gives a series of integers, or of decimals when an
  argument is a decimal. A double argument is an error, as in PostgreSQL.
- `unnest` also expands the untyped arrays of the system tables, such as
  `_pico_table.format`. Their elements have no type, so a comparison
  needs an explicit cast, for example `value::text = 'Online'`.
- The arguments of a table function on the right side of a `JOIN` can
  reference the columns of the sources on its left, for example
  `SELECT * FROM t JOIN unnest(t.arr) u ON true`. The arguments can also
  contain subqueries.

- The text type is now spelled `text`, not `string`, in `EXPLAIN` output and
  error messages: `EXPLAIN (LOGICAL)` prints `t.a::text` and `'x'::text`,
  `EXPLAIN (RAW)` shows storage SQL with `CAST('x' AS text)`, and errors read
  e.g. `Failed to cast 1 to text`. Column types in the result metadata of
  iproto, Lua (`pico.sql`) and plugin SQL calls are still reported as `string`.

- The SQL a router sends to storages casts with the PostgreSQL-style `::`
  operator instead of `CAST(... AS ...)` ([tarantool!522](https://git.picodata.io/core/tarantool/-/merge_requests/522)). `EXPLAIN (RAW)`
  shows `"t"."a" = 1::int` where it showed `"t"."a" = CAST(1 AS int)`.

- `IF` statements in transactional `DO` blocks now accept an optional `ELSE`
  branch: `IF <expr> THEN ... ELSE ... END IF;`. The branch runs when the
  condition is false or `NULL`, holds the same statements a `THEN` body does
  (including nested `IF`s, which is how a cascade of conditions is written),
  and may be empty. Each branch is a scope of its own, so a `LET` declared in
  one is invisible in the other. The reads-before-writes rule keeps applying to
  the block as it is written, so a `LET` or `RETURN QUERY` in an `ELSE` branch
  may not follow a DML statement of the `THEN` body.

- Support PostgreSQL typed literal syntax sugar: a type name before a string
  constant, e.g. `SELECT bool 't', int '42'`. It works the same as `CAST('42' AS
  int)` and `'42'::int`. As in PostgreSQL, array types and parameters are not
  supported.

- The table function `unnest` takes several arrays, as in PostgreSQL:
  `unnest(ARRAY[1, 2], ARRAY['a'])` gives the columns `value_1` and
  `value_2` with the elements at the same position, and `NULL` for an array
  that has no element there. The rows are as many as the elements of the
  longest array.

- `CREATE TABLE ... USING vinyl WITH (...)` and `CREATE INDEX ... WITH (...)`
  now accept the `compression_dict` option. When it is `true`, Vinyl
  compresses the index data with a ZSTD dictionary that it trains
  automatically during dump and compaction ([tarantool!334](https://git.picodata.io/core/tarantool/-/merge_requests/334)). This can
  improve the compression of structured data, for example JSON documents
  or log entries. The default is `false`. A memtx table or index rejects
  this option. Example:
  `CREATE TABLE logs (id INT PRIMARY KEY, payload TEXT) USING vinyl WITH (compression_dict = true);`

#### webui

- Added an info popup to the memory usage indicator on replicaset and tier
  cards, explaining how the percentage is calculated and why it can
  include memory not yet returned by the allocator or change after an
  instance restart

### Bug fixes

#### backup

- Fixed backup and restore with custom storage directories. SQL `BACKUP` no
  longer crashes when `memtx.dir` or `vinyl.dir` differs from `instance_dir`,
  and `picodata restore` now restores data to the configured `wal_dir`,
  `memtx.dir`, and `vinyl.dir`, including when these directories are nested ([!3532](https://git.picodata.io/core/picodata/-/merge_requests/3532)).

- `picodata restore` now removes vinyl runs written after the backup was taken.
  Previously they survived the restore and were never collected, and vinyl
  eventually handed out their identifiers again, so the first checkpoint after
  a restore failed because the file it was about to write already existed ([!3610](https://git.picodata.io/core/picodata/-/merge_requests/3610)).
- Shredding no longer overwrites a data file under a name Picodata still
  considers live. A pass interrupted by a crash, or by the restart that
  `picodata restore` performs, used to leave a file full of random bytes where
  a valid snapshot or WAL was expected, which broke recovery.

#### cluster

- Joining or restarting an instance is now rejected if the resulting cluster
  would contain more than two Picodata minor versions. This prevents versions
  such as `25.5`, `26.0`, and `26.1` from coexisting during a rolling upgrade ([!3543](https://git.picodata.io/core/picodata/-/merge_requests/3543)).

#### lua

- `datetime.new()`, `datetime:set()`, `datetime.parse()` with a format or a
  time zone option, and the datetime arithmetic fail instead of making a
  datetime out of the supported range, in UTC or in its time zone, or one with
  an offset outside -12:00..+14:00, which a time zone name gives for its old
  local mean time, e.g. `America/Juneau` before 1867. Such an offset made the
  datetime unreadable from msgpack, and inserting it crashed the instance on a
  datetime index or made the instance fail to restart ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- A failed `datetime:set()` leaves the datetime unchanged ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- Adding days, weeks, months or years to a datetime before 1970 keeps its time
  of day, and `datetime:totable()` gives its hour, minute and second right:
  `1969-12-31T12:00Z` plus a day gave `1969-12-31T12:00Z`, and `totable()` gave
  hour -12 ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- `datetime.parse()` with a format takes a negative year with `%Y` as written:
  `-0100` gave 2000 and `-0201` gave -200 ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).

#### metrics

- The `pico_table_len` metric now reports an estimate of live tuples for vinyl
  tables, the same as Lua `space:len()` ([tarantool!374](https://git.picodata.io/core/tarantool/-/merge_requests/374)). It used to count
  every statement in the LSM tree, so overwritten rows and deleted rows
  inflated it until compaction. Plugins see the same change through
  `Space::len` in the Rust SDK.

#### pgproto

- Over pgproto, `SELECT opts FROM _pico_index` for a vinyl index created with
  `WITH (bloom_fpr = 0.001)` used to return

      [{"unique":true},{"bloom_fpr":[1,[3,28]]}]

  and now returns

      [{"unique":true},{"bloom_fpr":0.001}]

  DECIMAL, UUID and DATETIME values nested in a column of type `any`, `map` or
  `array` were sent as raw msgpack extension byte arrays. They are now rendered
  the way postgres renders the matching type inside json: a DECIMAL as a number
  keeping every digit, a UUID and a DATETIME as strings. Note that most clients
  parse a json number into a float unless explicitly configured not to, e.g.
  with psycopg's `set_json_loads(partial(json.loads, parse_float=Decimal))`, so
  digits beyond float precision are lost on the client side.

#### plugin

- Fixed datetime SQL parameters passed from plugins with a UTC offset beyond
  ±09:06, for example `+10:00` or `-12:00`: the offset is no longer replaced
  with a wrong one.

#### replication

- Fixed an instance abort when replication was reconfigured under a write
  load, for example on the remaining replicas while one of them restarted.

#### sql

- An aggregate can now be the argument of a window function in a query without
  `GROUP BY`. `SELECT min(sum(a)) OVER () FROM t` used to fail with `misuse of
  aggregate: SUM()`, while the same query with a `GROUP BY` worked.

- `CREATE TABLE` with an `ARRAY` column in the primary key is now rejected by
  the planner with `ARRAY columns are not indexable`. Previously the statement
  reached DDL and failed there with the raw tarantool message
  `field type 'array' is not supported`.

- Nested `BETWEEN` no longer doubles the plan and the SQL text on each level. `BETWEEN` was two
  comparisons with a copy of its left operand in each, now it is one expression, and the SQL text
  for a storage writes `x BETWEEN lo AND hi`, so `x` is written once. A column on the left is still
  written as two comparisons, because Tarantool checks `BETWEEN` again when an index takes one of
  its bounds. `EXPLAIN` shows `between`, and `NOT BETWEEN` as `not x between lo and hi`. 18 levels
  with a subquery took 22 MB of SQL and 1 GiB, now about 1.4 KB, and 10-12 levels that failed in the
  parser of a storage now work. A `SELECT` without `FROM` whose subquery in `BETWEEN` reads one
  bucket runs on that bucket.
- A subquery in a join condition that is not an operand of a comparison ran on each storage over the
  rows of that storage, as in `ON t.a + (SELECT ...) > 5` or `ON t.b LIKE (SELECT ...)`. It gets the
  whole result of the subquery now.
- A `LEFT JOIN` of a global table with a sharded one lost matches when a subquery of its condition
  read a sharded table, as in `g LEFT JOIN t ON g.a = t.a AND t.b <= (SELECT ...)`. Such a subquery
  ran on each storage over the rows of that storage, now it gets its whole result.

- A prepared transactional block (`DO $$ ... END $$`) that runs again with other parameter
  values no longer reuses the SQL text and the parameter values of its first execution.
  `UPDATE t SET v = v + 1 WHERE id = $1 AND ($2 OR v = 0)` bound with `$2 = false` and then
  with `$2 = true` now updates the row on the second execution ([!3770](https://git.picodata.io/core/picodata/-/merge_requests/3770)).
- A transactional block no longer folds a bound boolean parameter. A bare boolean parameter
  in an `OR` branch of a filter, such as `WHERE pk = $1 OR $2`, now fails with
  `transaction cannot be executed on all buckets` for every value of `$2`. Before, the block
  ran when `$2` was `false` ([!3770](https://git.picodata.io/core/picodata/-/merge_requests/3770)).

- The `||` operator now has PostgreSQL-compatible precedence: a dedicated
  tier below `+`/`-` instead of sharing the `*`/`/` tier. Unparenthesized
  expressions mixing `||` with arithmetic may change meaning ([!3463](https://git.picodata.io/core/picodata/-/merge_requests/3463)).
- `||` now accepts any scalar operand next to `text` (`int`, `numeric`,
  `double`, `bool`, `datetime`, `uuid`). Each argument unconditionally
  is converted with `CAST(... AS string)`, so its rendering follows
  Tarantool (e.g. `TRUE`, ISO 8601 datetimes) rather than PostgreSQL.
- Parameter types for `$1` used in `||` expressions are now reported
  correctly over pgproto: an implicit cast no longer overwrites the
  inferred parameter type.

- A condition no longer loses part of a conjunction with an `OR` in it on the way to the
  storage. It happened to a conjunction of three or more terms where the planner does not
  bring the condition to the disjunctive normal form: in an operand of a comparison, as in
  `((a = 1 OR a = 2) AND a > 0 AND a < 5) = false`, and under an `OR` in a condition too
  large for that form (more than about 500 disjunctions in it). The storage got only some of
  the terms, so `SELECT` returned wrong rows, and `DELETE` and `UPDATE` changed rows that
  did not match the condition.

- `COUNT` over a sharded table no longer fails with `Tuple field 1 (_COLUMN_0) type does not
  match one required by operation: expected decimal, got unsigned` when the query sorts or
  de-duplicates on the count, e.g. `SELECT b, count(a) FROM t GROUP BY b ORDER BY 2 LIMIT 8`
  or `SELECT DISTINCT count(a) FROM t GROUP BY b` ([!3720](https://git.picodata.io/core/picodata/-/merge_requests/3720)).
- Function calls now report the type of the overload the type system resolved instead of a
  type guessed from the function name. `coalesce` no longer reports `any`, and `max`/`min`
  no longer report a type inferred before their argument was coerced ([!3720](https://git.picodata.io/core/picodata/-/merge_requests/3720)).
- `AVG` over an `int` or `decimal` column of a sharded table now returns `decimal`, the type
  it is declared with and the one a global table already returns.
- `SUM` and `AVG` over a `double` in a window now report `double`, which is what Tarantool
  computes, instead of `decimal`.

- A datetime outside the years -9999 to 9999 in a query result or a query
  parameter, including one passed by a plugin, e.g. from
  `to_date('10000-01-01', '%Y-%m-%d')`, no longer aborts the instance or fails
  with `Error decoding msgpack bytes`. Over pgproto, or if the query takes such
  a datetime as a parameter or moves it between query stages, e.g. with
  `DISTINCT` or `GROUP BY`, the query fails with `datetime is out of range:
  only years from -9999 to 9999 are supported, both in UTC and in its own time
  zone`. Otherwise the query returns the datetime as it is over iproto, in
  `pico.sql()` and in the admin console ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- `pico.sql()` and the admin console keep the time zone name of a datetime,
  e.g. `Europe/Moscow`, instead of only its offset, unless the query moves the
  datetime between query stages ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- `to_date` fails with `datetime is overflowed` instead of making a datetime
  outside the range tarantool supports, e.g. from
  `to_date('5879611-07-11 -1200', '%Y-%m-%d %z')`, which aborted the instance
  in `pico.sql()` and the admin console ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- A datetime query parameter with an offset outside -12:00..+14:00, e.g. from
  a plugin, fails with `datetime offset is out of range`. Inserting it crashed
  the instance on a datetime index or made the instance fail to restart
  ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- `CURRENT_DATE`, `CURRENT_TIMESTAMP` and `LOCALTIMESTAMP` give the time in
  UTC if the time zone of the instance has an offset outside -12:00..+14:00,
  e.g. with `TZ=XXX-15`. The value with such an offset failed with `Invalid
  MP_DATETIME MsgPack format`, and inserting it crashed the instance on a
  datetime index or made the instance fail to restart ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).
- A plugin gets the error instead of aborting the instance only after it is
  rebuilt with this version of `picodata-plugin`: a plugin built with an older
  one still aborts the instance when it reads such a datetime from a query
  result ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).

- Executing `SELECT` queries with `ARRAY` columns no longer produces decoding
  errors on cluster with many replicasets.

- Fixed the error `sub-query plan subtree with id XXXX not found`, which
  occurred in some `EXPLAIN` queries containing `DISTINCT`.

- Two items of a `FROM` clause can no longer be visible under the same name,
  as in PostgreSQL. `SELECT * FROM t JOIN t ON true` is now rejected with
  `table name "t" specified more than once`; give one of them an alias, e.g.
  `SELECT * FROM t JOIN t AS t2 ON true`. An alias is the name of its item,
  so `FROM t JOIN t1 AS t` is rejected as well.
- The updated table is an item of the `FROM` clause too, so
  `UPDATE t SET d = 1 FROM t` is rejected, while
  `UPDATE t SET d = 1 FROM t AS t2 WHERE t.a = t2.a` is accepted. A nested
  query has a `FROM` clause of its own and is unaffected.

- Fixed a `sub-query plan subtree with id XXX not found` error in `EXPLAIN`
  for queries whose filter contains both a `NOT` and a subquery branch
  eliminated by constant folding (e.g.
  `WHERE NOT (a > 0) <= (EXISTS (SELECT 1) OR true)`).

- Fix a bug where parameters were not substituted with values in index
  expressions within EXPLAIN(RAW) output.

- Fixed a panic in the planner when a query compares a `DOUBLE` value outside
  the `DECIMAL` range, e.g. `1.7976931348623157E308 > 0.5`.

- A `GROUP BY` that names one select-list alias more than once
  (`GROUP BY c1, c1`, `GROUP BY x + x`) or uses an alias in `BETWEEN`
  (`GROUP BY x BETWEEN 0 AND 2`) no longer crashes the instance.

- A `GROUP BY` that names a select-list alias of a subquery expression now
  plans like the expression itself.
  `EXPLAIN SELECT (SELECT 1) AS s FROM t GROUP BY s` used to fail with
  `sub-query plan subtree ... not found`, and
  `SELECT b IN (SELECT a FROM t) AS s FROM t GROUP BY s` used to fail with
  `column "b" is not found in grouping expressions!`.

- Scalar subqueries in `GROUP BY` expressions now match their twin in the select
  list and `HAVING`, e.g. `SELECT a + (SELECT 1) FROM t GROUP BY a + (SELECT 1)`
  no longer fails with `column "a" is not found in grouping expressions`.
- A scalar subquery that appears both in `GROUP BY` and in the select list or
  `HAVING` is now planned and executed once instead of once per occurrence.

- A query with an `IN` list that the planner keeps as written now runs on all
  the replicasets its rows are on. Such a list was routed by one of its values,
  or by the rows of its subquery, only: the query lost rows, and `DELETE` and
  `UPDATE` skipped them. The planner keeps a list that has a subquery or a
  column of a derived table among its values, e.g. `a IN (1, (SELECT ...))` or
  `SELECT a FROM (SELECT a, b FROM t) AS s WHERE a IN (1, b)`, and since 26.1.5
  and 26.2.1 also an `IN` inside another `IN`: `(a IN (1, 2, 3)) IN (true)`
  ([!4051](https://git.picodata.io/core/picodata/-/merge_requests/4051)).

- Fixed truncation of `double` parameters. After a statement was first
  executed with an integral float value such as `3.0`, later executions
  dropped the fractional part: `0.5` was stored as `0.0`.
- A float parameter with an integral value is now a `double`, not an
  `int`. Thus `SELECT $1 / 2` with `3.0` returns `1.5`, and `3.0` is
  rejected for an `int` column. Send an integer value instead.

- `IS TRUE`, `IS NOT TRUE`, `IS FALSE` and `IS NOT FALSE` no longer return
  `NULL` when the operand is `NULL`: `NULL IS TRUE` is now `false` and
  `NULL IS NOT TRUE` is now `true`. Before, these predicates worked as
  `= true` and `= false`, so filters such as `WHERE b IS NOT TRUE`
  skipped the rows where `b` is `NULL` ([!3897](https://git.picodata.io/core/picodata/-/merge_requests/3897)).

- A join which pins constants on the sharding keys of both children no longer
  returns an empty result, e.g. `SELECT * FROM t1 JOIN t2 ON a = 1 AND b = 2`
  where `t1` is sharded by `a` and `t2` by `b`.

- A join no longer loses rows when its `ON` condition compares a column of the
  right side with a subquery and the join key is not the sharding key of the
  right side, as in `t1 JOIN t2 ON t1.k = t2.k AND t2.id IN (SELECT id FROM t3)`
  or the same `LEFT JOIN`. The right side was copied to every node or resharded
  by the join key, but its subquery was placed as if the right side had stayed
  in place, so the matching rows of the subquery could be on another node.

- Queries with CTEs and window functions that previously returned an error
  `node XXXX is outside of the plan id subtree` now work correctly.

- Executing certain queries with `UNION` and `EXCEPT` no longer returns
  an error `Failed to compile SQL statement: Syntax error at line 1 near '('`,
  e.g. `SELECT 1 UNION SELECT 0 EXCEPT SELECT 1 from t;`.

- A query with a long `IN` or `NOT IN` list, from a few hundred values,
  no longer overflows the stack and crashes the instance.

- The time to plan a query no longer grows exponentially with the depth of grouped derived
  tables (`GROUP BY ... HAVING` inside `FROM (...)`) in a subquery of a `GROUP BY` expression.
  30 levels took more than 10 minutes and blocked the thread of the instance, now they take
  milliseconds.

- A non-boolean condition is now reported with its type instead of the obscure
  `filter expression is not a trivalent expression`, e.g.
  `SELECT * FROM (SELECT 1) WHERE 1` fails with
  `argument of WHERE must be type boolean, not type int`.
- `CASE WHEN` conditions and window function `FILTER (WHERE ...)` clauses are
  now checked to be boolean, e.g. `SELECT CASE WHEN 1 THEN 1 END` is rejected
  instead of being silently accepted.

- A condition such as `(NOT (a = 1 OR a = 3)) IN (TRUE, TRUE)` no longer
  returns wrong rows, and `DELETE` with it no longer removes extra rows. It
  happened in `WHERE` and `JOIN ... ON` with `NOT` over `AND` or `OR` inside
  an operand of an `IN` that is the whole condition.

- An `IN` list under a `NOT` that is the whole condition now goes to the
  storage and to EXPLAIN as written, not as a chain of comparisons. So a
  condition such as `a NOT IN (...)` with a list of about 200 values or more
  no longer fails on the storage with "Number of nodes in expression tree
  exceeds the limit".

- Fixed comparisons of `pico_raft_leader_uuid()` with `pico_instance_uuid()`
  and `_pico_instance.uuid` failing with an operator overload error. The function
  was registered as `UUID` despite returning a string. Its inferred result type
  is now `TEXT`, matching the returned value.

- `pico_instance_dir`, `pico_config_file_path` and `pico_instance_health_status`
  called with the uuid of another instance no longer crash the instance when it
  applies a change of the topology or of the schema while waiting for the reply
  ([!3843](https://git.picodata.io/core/picodata/-/merge_requests/3843)).
- `pico_instance_health_status` called with the uuid of another instance that
  has no issues no longer fails to decode the reply ([!3843](https://git.picodata.io/core/picodata/-/merge_requests/3843)).

- The time and memory to plan and run a query no longer grow exponentially with the depth of CTE
  reuse or of subqueries nested in a `SELECT` list. A short query could block the thread of an
  instance for seconds and take gigabytes of memory, part of which stayed in the plan cache. 22
  levels of CTEs that read the previous one twice took about 9 s and 350 MB, now the whole query
  takes about 10 ms. A chain of CTEs on one bucket still repeats its SQL text at each reference.

- The planner splits a join into stages when it would read more than 64
  tables, Tarantool's limit for one join, for example after expanding
  reused CTEs.
- A reused CTE whose body expands another CTE twice is materialized once.
  Nested reused CTEs no longer make the storage query grow exponentially.

- Scalar aggregate with empty buckets set now returns `0` instead of `NULL`,
  e.g. query `SELECT count(*) FROM t WHERE a = 1 AND a = 2`.

- Queries using `UNION ALL`/`EXCEPT` that involve a sharded table and a global
  table now return the correct result.

- A query of a few dozen nested calls, such as `coalesce()` or
  `substring()`, no longer keeps the instance busy for seconds while it is
  parsed. The parsers no longer parse a nested part of a query again for
  every alternative they try, and a query that still takes too many parser
  steps fails with `query is too complex to parse`: a query gets 350 steps
  per byte plus 900 000 steps, at most `sql_parse_step_max` ([!3967](https://git.picodata.io/core/picodata/-/merge_requests/3967)).
- A syntax error shows at most 100 characters of the query line on each
  side of the error position, not the whole line ([!3967](https://git.picodata.io/core/picodata/-/merge_requests/3967)).

- An expired storage reference of a distributed SQL query no longer blocks
  bucket rebalancing. If a router took a reference on a storage and crashed
  before the query went on, the storage could neither send nor receive buckets
  until its restart. The reference now expires after the query timeout, as the
  references of vshard itself do.

- A distributed DML query, or a query that reads one replicaset, that fails
  or times out on the router no longer releases the storage reference of a
  query part still executing on another storage. Before, bucket rebalancing
  could start on that storage while the query part was still writing its data.
  A query that reads several replicasets at once still has this problem.

- A query with a subquery on the left of an `IN` list in `WHERE` or
  `JOIN ... ON`, e.g. `(SELECT b FROM t WHERE a = 3) IN (b - 2, a)`, no longer
  loses rows. When the sharding key came last in the list, the rows of the
  subquery were sent only to the replicasets of their buckets, and the rows
  matching another value of the list were not found ([!4051](https://git.picodata.io/core/picodata/-/merge_requests/4051)).
- A query with a subquery on the left of an `IN` list that the planner keeps
  as written, e.g.
  `SELECT a, (SELECT b FROM t WHERE a = 3) IN (b - 2, a) FROM t`, no longer
  fails with `distribution key failed to find a distribution key column`,
  returns `NULL` for the rows of other replicasets or loses rows. The planner
  expands a list into `OR` only in the conditions of `WHERE` and `JOIN ... ON`
  outside `CASE`, and only when the list has neither a subquery nor a column
  of a derived table among its values and is not inside another `IN`.
  Elsewhere, e.g. in the select list, `ORDER BY` or `GROUP BY`, the list stays
  as written ([!4051](https://git.picodata.io/core/picodata/-/merge_requests/4051)).

- `AVG` and `SUM` on an `int` column of a global table now return `decimal`, the
  type they are declared with, as PostgreSQL does. `AVG` also keeps the fraction:
  the average of 1 and 2 is 3/2, not 1 ([tarantool!507](https://git.picodata.io/core/tarantool/-/merge_requests/507)).
- `SUM` on an `int` column does not fail now when the sum does not fit in 64 bits.
  Tarantool continues such a sum in decimal ([tarantool!507](https://git.picodata.io/core/tarantool/-/merge_requests/507)).

- Executing queries with CTEs that do not include projections no longer results
  in the error `Temporary SQL table _tmp_* not found`.

- `to_date` with a strptime format takes a negative year as written: years
  -100 to -199 gave 1901 to 2000, e.g. `to_date('-0100-06-01', '%Y-%m-%d')`
  gave `2000-06-01`, and a negative year ending in `01` lost a year, e.g.
  `-0201` gave `-200` ([!4015](https://git.picodata.io/core/picodata/-/merge_requests/4015)).

- Queries containing `UNION`/`UNION ALL`, where one of the parts contains a
  branch with a condition that is always false could return an incorrect (empty)
  result. Now such queries return the correct result, e.g.,
  `SELECT 1 UNION ALL SELECT a FROM t WHERE false`,
  `SELECT 1 UNION SELECT a FROM t WHERE a = 1 AND a = 2`.

- `coalesce` and `json_extract_path` with more than 127 arguments now fail at planning with
  `<function> takes at most 127 arguments, got 128`, as `unnest` does.
  Before, the storage rejected the call with an error of Tarantool.

- Fixed a panic in queries containing negated subquery expressions (e.g. `WHERE NOT (SELECT FALSE)`).

- A row of `_pico_table` or `_pico_index` that cannot be decoded now stops the
  instance when the instance starts, applies a raft snapshot or applies a raft
  log entry that writes the row. Before, every query that read the row failed
  ([!3843](https://git.picodata.io/core/picodata/-/merge_requests/3843)).
- SQL and CaS do not see a write to `_pico_table` or `_pico_index` that
  bypasses sql until the instance restarts: a write from the Lua console
  or through `pico.cas` and `pico.raft_propose` into tarantool system tables
  such as `_truncate`. Before, SQL saw such a write at once ([!3843](https://git.picodata.io/core/picodata/-/merge_requests/3843)).

#### webui

- Improve instance address display by truncating long FQDNs while keeping
  the port always visible for easier node identification

- Fixed `instancesCurrentStateOffline` in `/api/v1/cluster` counting
  expelled instances as offline; it now counts only instances whose
  current state is actually `Offline`

- make copypaste button work on non https origins

- Improved filter tag display in search-building mode by replacing
  technical keys with user-friendly names

- Display the audit log configuration in the Log section of the instance pop-up card

- Picodata version information in the instance pop-up card was moved from the "State" section
  to the main information section.

- Updated  translation for the Raft leader role: raft leader was replaced with governor
  to use the correct role terminology

- Added an indicator showing that the instance is the leader in the Replication section
  of the instance pop-up card

- Added an informative empty state for unavailable upstream and downstream
  connections in the Replication section of the instance pop-up card

- Changed the empty state for tier services from "No data" to the more descriptive
  "No services"

### Performance

#### sql

- SQL keeps table and index definitions in memory instead of reading them from
  `_pico_table` and `_pico_index` on every query. A query with
  `read_preference` other than `leader` no longer slows down as the catalog
  grows: a point `SELECT` with 10 000 tables takes 0.03 ms instead of 2 ms.
  pgbench `INSERT ... ON CONFLICT DO NOTHING` runs about 3% faster ([!3843](https://git.picodata.io/core/picodata/-/merge_requests/3843)).

- A subquery used both in the select list and in `GROUP BY` now moves its data
  between nodes once, not twice, when the grouping runs on a single node: over
  a global table, with window functions, or with a filter on the sharding key.

- The router now caches the plans of transactional blocks (`DO $$ ... END $$`)
  the same way it caches DQL and DML plans. A block sent through iproto, the
  plugin SQL API or a pgproto query without a named prepared statement is no
  longer parsed and optimized on every execution. Such blocks now show up in the
  `pico_router_cache_*` metrics and share the router plan cache with DQL and DML.

- The planner can skip Full and Segment motions for an inner join of simple
  table scans, filters, and projections when both inputs use the same bucket.
  This also works when a CTE or derived table omits its sharding key.
- When both inputs filter `bucket_id` with the same parameter, `UNION`,
  `UNION ALL`, and `EXCEPT` can run in one storage stage. `EXCEPT` keeps a
  motion when its left input computes a scalar aggregate on storage.

- Concurrent executions of the same SQL query on a storage no longer run one
  at a time when the storage part of the query uses no temporary tables (no
  motion). Such queries, for example a key lookup or a range read of one
  table, now overlap their disk reads; on a vinyl dataset at 8 clients this
  gave 20–40% more throughput.

- SQL queries no longer create a new Lua thread for every call into Lua.
  Bucket routing and vshard storage references take Lua threads from a pool,
  and the Lua functions they call are looked up once. A point query executed
  locally now allocates about 200 bytes in Lua instead of 2.9 KB, the Lua
  garbage collection on this path almost disappears, and TPC-B on a single
  instance runs about 10% more transactions per second. The pool keeps at most
  `min(sql_runtime_concurrency_max, 1024)` free threads and does not limit
  concurrent queries.

- A SQL query executed on a storage no longer calls Lua to protect its data
  from bucket rebalancing, as long as no bucket is moving. The vshard storage
  scheduler keeps its counters in memory shared with picodata, and the query
  just increments one. When a bucket move runs or waits, the query takes a
  vshard storage reference as before, with the same waits and errors. On a
  single instance, `INSERT` of one row spends 11% fewer instructions through
  pgproto and 14% fewer through `pico.sql()`, which gives 10% and 22% more
  rows per second.

- `to_char` and `to_date` are now built-in C functions of the SQL engine
  instead of Lua functions. They give the same results, but a call no longer
  goes through Lua, and some queries run up to 2 times faster.

## [26.2.1-rc1] - 2026-07-15

### Breaking changes

Following a major release of 26.1 we remove some API's deprecated in previous releaes.

- Deprecated `plugin_dir` setting is removed following a major release. Use `share_dir` instead.

- Deprecated `advertise_address` setting is removed following a major release. Use `iproto` section instead.

- `--cluster-name` argument for `picodata expel` is removed following a major release as it is no longer needed.

- Deprecated `ServiceWorkerManager` is removed from `picodata_plugin` following a major release.

- `authenticate` function from `picodata_plugin` is now accessible only through `authentication` module.
  Reexport in `internal` module is removed following a major release.

- Deprecated `RegionBuffer::get` is removed following a major release.

- `CancellationTokenHandle::cancel()` now returns `Rc<OnceEvent>` instead of
  `Channel<()>`. Use `finish_event.is_finished()` to check completion or
  `finish_event.wait_timeout(duration)` to wait with a timeout.

#### api

- Rename fields in `/api/v1/health/status` response: `reasons` to `issues`,
  status level `unhealthy` to `broken`.

#### cli

- `picodata demo` subcommand is now gated behind the `demo` Cargo feature,
  disabled by default. To build with demo, use `CARGO_FLAGS_EXTRA="--features demo"`.

#### metrics

- Cache metrics
  `pico_router_cache_{hits,misses,statements_added,statements_evicted}_total`
  and `pico_storage_cache_{statements_added,statements_evicted}_total`
  now carry `tier` and `replicaset` labels (previously unlabelled).
  `pico_storage_cache_{hits,misses}_total`,
  `pico_storage_1st_requests_total`, and `pico_storage_2nd_requests_total`
  gain `tier` and `replicaset` in addition to their existing labels.
  Aggregations across replicasets may need an explicit
  `sum without (tier, replicaset)`.

### Features

#### sql

- Added `ARRAY` literal support ([!3180](https://git.picodata.io/core/picodata/-/merge_requests/3180)).
- Expanded pgproto support arrays.

- Support `LOGICAL`, `BUCKETS`, and `FORWARD` modes of EXPLAIN for transactions ([!3184](https://git.picodata.io/core/picodata/-/merge_requests/3184)).
- Add per query bucket estimation to EXPLAIN (RAW) output when BUCKETS mode is
  specified ([!3280](https://git.picodata.io/core/picodata/-/merge_requests/3280)).
- Provide more accurate info about query execution location in EXPLAIN (RAW)
  output ([!3330](https://git.picodata.io/core/picodata/-/merge_requests/3330)).
- Reflect the planning caveats for queries with UNION of global and sharded
  tables in EXPLAIN(RAW) ([!3357](https://git.picodata.io/core/picodata/-/merge_requests/3357)).

- Added support for transactional `INSERT ... ON CONFLICT DO UPDATE` statements inside SQL blocks.

- Added an equality-facts analysis pass over the relational plan that derives
  always-true equalities from `WHERE` / `ON` predicates and stores them per
  output slot. Downstream stages (motion planning, bucket determination, JPPD
  transformation) can now answer "is this slot fixed to a constant?" and "do
  these two slots belong to the same equality class?" in O(1) without
  re-parsing predicates. Semantic boundaries (LEFT JOIN nullable side, CTE,
  Motion, set-ops, `LIMIT` / `ORDER BY` / `GROUP BY` / `HAVING`) are respected
  so unrelated scopes never merge, and parameter placeholders are kept
  separate from constants to avoid leaking unsafe bindings into execution-time
  filters.

- Implement the `forward` option for DQL/DML queries that controls how queries
  are routed with respect to bucket ownership:
  - `on`: scatter-gather across replica set leaders;
  - `ro_to_rw`: all buckets on one node, forwarding allowed;
  - `off`: true locality, error if client is not on the correct node.

- [picodata#1596] Added support for `ARRAY` columns in `CREATE TABLE` and
  `ALTER TABLE ADD COLUMN`. Supported syntax: `T[]`, `T[N]`, `T[N][M]`,
  `T[][]`, `T ARRAY`, `T ARRAY[N]`. Declared type and sizes are documentation
  only and do not affect the internal implementation for now.

- Introduce `CONTEXT` facet in `EXPLAIN` statement that shows query execution
  options and remove them from `LOGICAL` facet output.

- Added new `pico_instance_health_status` SQL scalar function to get current
  instance's health status, - SQL wrapper over `/api/v1/health/status`.

- Extended constant folding: AND/OR identities, identity rules for equality with
  true and inequality with false.

- Provide a way to match vdbe opcode or motion row limit error to specific
  storage query in EXPLAIN (RAW).

- [picodata#2764] Transactional blocks now support LET statements.

- [picodata#2765] Transactional blocks now support IF statements.

- `EXPLAIN (FMT)` option is now properly supported for all modes (facets).
  It is now possible to write `explain (fmt)` to get a formatted logical plan
  or `explain (fmt, raw)` to get a formatted raw query plan.

- [picodata#2728] Error generated when `INDEXED BY` is used with non existing index
  now includes the target table name, making it explicit that the index-table
  relationship lookup failed rather than a general index lookup.

- Add new `BUCKETS` facet to `EXPLAIN` statement. Users can now inspect query
  buckets without producing a full execution plan. This facet can be combined
  with `RAW` and `FMT` options. When multiple facets are specified, output
  sections are separated by headers.

- Introduce `LOGICAL` facet in `EXPLAIN` statement. Users can now explicitly
  request the logical query plan. This facet can be combined with `RAW`,
  `BUCKETS`, and `FMT` options. The default `EXPLAIN` with no facets specified
  now emits both `LOGICAL` and `BUCKETS`.

- Support `DELETE` statementes inside transactional `DO` blocks.

- Support `INSERT` statements inside transactional `DO` blocks.

- `EXPLAIN (RAW)` is now more informative and concise due to the new tree-like
  plan representation. The numbers in square brackets can indicate that a group
  of operations is performed on the same relation; in addition, they can be
  used as references to other operations.

- Temporary table names now use the `_tmp_` prefix instead of `TMP_`, aligning them with naming convention for system tables.

#### config

- Added the `instance.memtx.dir` and `instance.vinyl.dir` configuration parameters, which set the directories where memtx snapshot files and vinyl files are stored respectively.

- Added the `instance.wal_dir` configuration parameter, which sets the directory where WAL files are stored [!3294](https://git.picodata.io/core/picodata/-/merge_requests/3294).

- Added a new parameter `cluster.tier.wal_mode` which controls how the write-ahead log is flushed to disk, letting you trade durability against write performance:
  - `write` (default), the fiber handling a transaction waits for `write(2)` to complete but does not wait for `fsync(2)` before returning control to the user. Data lands in the operating system page cache but is not guaranteed to reach disk, so the most recent records may be lost or corrupted if the power or operating system fails.
  - `fsync`, each `write(2)` is followed by `fsync(2)`, which forces a physical flush to disk and guarantees a consistent database state after a crash. This is the recommended mode when you need reliable recovery from hardware or OS failures. The tradeoff is reduced write performance.

- [picodata#760] New configuration parameter `experimental_sharding_implementation` which
  enables the new behavior on the given tier. The parameter must be specified at
  cluster bootstrap via the configuration file and cannot be changed after that
  (in the future this restriction may be lifted).

##### LDAP is now configurable through yaml

LDAP authentication can now be configured with `picodata.yaml` configuration file. This also adds ability to use alternative (non-system-wide) trusted root CAs file when connecting to LDAP server via TLS.

For now, previous configuration method through environment variables (`TT_LDAP_URL`, `TT_LDAP_DN_FMT`, `TT_LDAP_ENABLE_TLS`) is still supported, but considered obsolete. A warning will be printed on start.

Here's an example YAML configuration snippet for configuring LDAP:

```yaml
instance:
  ldap:
    enabled: true                             # `false` by default. LDAP authentication will fail if set to `false`.
    connect: 127.0.0.1:1337                   # Address of the LDAP server to connect to.
    dn_format: "cn=$USER,dc=example,dc=org"   # Defines conversion of picodata username to an LDAP Distinguished Name (DN).
                                              # Must have exactly one occurrence of `$USER` in it.
    tls:
      enabled: true                           # `false` by default. If `true`, TLS will be used to connect to the server
      method: start_tls                       # `implicit` by default. Accepted values are `implicit` and `start_tls`.
                                              # `implicit` means using `ldaps`. `start_tls` means using LDAP over TLS (StartTLS).
      ca_file: /etc/picodata/ldap-root-ca.crt # Path to a file containing alternative trusted root CA certificates, formatted as PEM.
                                              # System trusted certificate store will be ignored, and those certificates will be used instead.
```

###### Migration from legacy environment variables

You need to convert the

1. The old value of `TT_LDAP_DN_FMT` should be put into `instance.ldap.dn_format`. The format strings are fully compatible.

2. For `TT_LDAP_URL` and `TT_LDAP_ENABLE_TLS`:

| `TT_LDAP_URL`               | `TT_LDAP_ENABLE_TLS` | Action                                                                                                                                                |
|-----------------------------|----------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ldap://[hostname]:[port]`  | not set              | Set `instance.ldap.connect` to `[hostname]:[port]`.<br/>Leave other options as default values.                                                        |
| `ldap://[hostname]:[port]`  | `true`               | Set `instance.ldap.connect` to `[hostname]:[port]`.<br/>Set `instance.ldap.tls.enabled` to `true`.<br/>Set `instance.ldap.tls.method` to `start_tls`. |
| `ldaps://[hostname]:[port]` | not set              | Set `instance.ldap.connect` to `[hostname]:[port]`.<br/>Set `instance.ldap.tls.enabled` to `true`.<br/>Set `instance.ldap.tls.method` to `implicit`.  |
| `ldaps://[hostname]:[port]` | `true`               | This is an invalid configuration, since it requests use of StartTLS while also using LDAPS (implicit TLS). It is unrepresentable with the new config. |

- [picodata#760] Added validation of cluster.tier config file section against
  the persisted system table state upon instance restart.

- [picodata#2952] Added the `instance.wal_dir` configuration parameter, which
  sets the directory where WAL files are stored.

#### join

- When joining a cluster without an explicit `replicaset_name`, an instance
  whose name follows the standard naming scheme `<replicaset_name>_<n>`
  (e.g., `default_6_2`) now prefers joining `<replicaset_name>` (`default_6`)
  over whichever replicaset would otherwise be picked automatically. This
  makes it easier to restore a cluster from a backup of just the master
  instances and rejoin replicas with their expected names.

#### plugin

- Added on_cluster_leader_change callback to plugin API. It is called on two (at max) instances: on the old raft leader and on the new one [!3224](https://git.picodata.io/core/picodata/-/merge_requests/3224).
- Renamed on_leader_change to on_replicaset_leader_change. Both methods are going to be called before the next major release.

#### replication

- Added synchronous replication for tiers via the new `replication_mode`
  tier option (`async`/`sync`, default `async`), set with
  `cluster.tier.<name>.replication_mode`. In `sync` mode Picodata enables
  Tarantool synchronous replication for sharded tables: a write is confirmed
  only after a quorum of the replicaset (`ReplicationFactor / 2 + 1`)
  acknowledges it, protecting against data loss and replication conflicts
  on master failover at the cost of write latency. Picodata automatically
  configures the synchro quorum, manages txn limbo ownership across
  master switchovers, and sets the `is_sync` flag on spaces created
  in the tier ([!2962](https://git.picodata.io/core/picodata/-/merge_requests/2962)).

  Scope and constraints:
  - Applies only to sharded (user) tables. Global and system tables (`_pico*`)
    are replicated globally via Raft and are unaffected. Tarantool system spaces
    are unaffected too.
  - The mode is fixed at cluster bootstrap and cannot be changed for an
    already-deployed cluster.
  - On quorum loss the replicaset becomes read-only and serves only reads
    (DQL); recovery is manual — the quorum must be restored by hand.
  - Replication factor 2 is not recommended with `sync` mode, since the
    quorum is then also 2 and the replicaset loses write availability on any
    single instance failure.


#### webui

- Optimize `/api/v1/tiers` and `/api/v1/cluster` endpoints to reduce RPC calls.
  HTTP addresses are now read from `_pico_peer_address` storage instead of RPC,
  and memory info is only fetched from replicaset leaders. This reduces the
  number of RPC calls from O(N×RF) to O(N) where N is the number of replicasets.
  Offline instances now show their HTTP address (from storage) instead of empty string.

- Added new instance filters: `isVoter` and `isRaftLeader`. Both support
  the standard `Is` / `IsOneOf` / `IsNotOneOf` expressions with a Yes/No
  value set.

- Extended the generic `Filter` component to accept boolean-valued tag
  options in addition to strings. The filter visual style is unchanged.

- The replicaset card now renders placeholders for missing instances
  (instances expected by the replicaset configuration but not currently
  reported by the cluster).

- Added `isRaftLeader` and `isVoter` flags to the instance model. Tier
  and replicaset cards now show indicators when they contain the raft
  leader or a voter instance.

- The replicaset cards now display indicators if they have the not ready status.

- The filter now has the option to select a text search tag without first entering text.

- Added an instance details modal, opened by clicking an instance in the list. 
  The modal includes the Overview, Storage, and Replication tabs. These tabs 
  display the instance's general information, Vinyl and Memtx storage configuration, 
  and replication details, including upstream and downstream information for remote 
  nodes.

#### misc

- Improved accuracy of `space:len()` for Vinyl tables.

### Bug fixes

#### sql

- Queries of the form `(a OR b) AND (c OR d) AND (e OR f)...` could grow 
  exponentially after DNF conversion. This led to a stack overflow. A limit of 
  512 disjunctions has been added; if this limit is exceeded, the DNF is not 
  constructed. You may notice this in the `EXPLAIN` output:
  `Query (WHOLE STORAGE)`. It is recommended to rewrite such queries
  [picodata!3353].

- Fixed a SQL planner panic caused by stale type metadata after clone-based
  rewrites such as `BETWEEN` normalization and `GROUP BY` alias expansion.

- Fixed a bug preventing scalar functions from being used in GROUP BY.

- Fixed a bug with the storage cache that caused an error "Temporary table TMP_ not found".

- Fixed a permission error occured during query planning for non-admin users.

- Fixed the errors `box.cfg.read_only is true` and `Failed to add a storage reference`,
  which occurred when restarting a storage instance and previously required a retry.

- Fixed `ALTER PLUGIN ADD SERVICE TO TIER` accepting nonexistent tier names.
  Now validates that the specified tier exists and returns an error otherwise.

- Fixed the `query for request_id with plan_id not found` error that occurred
  on queries with `UNION` of `CTE` on a cluster consisting of multiple instances.

- Logical `EXPLAIN` (the default mode) now preserves subquery indentation.

- Backup operation will now be automatically aborted if there are offline instances.
  This prevents cluster being locked in a readonly state.

- Fixed the `NO_ROUTE_TO_BUCKET` error that occurred when sending a request to
  the single node of a replicaset during its restart. This error is now retried
  by the router.

- [picodata#2812] Use direct RPC for query metadata on DQL cache miss
  - Replace vshard-based Lua dispatch with ConnectionPool::call_raw for
    the proc_query_metadata callback. This fixes SQL query execution from
    arbiter tier instances (bucket_count=0) where no vshard router exists.

- [picodata#2842] Fixed the `schema version has changed: need to re-compile SQL statement`
  error, which could occur when you execute multiple DQL queries due to
  yield during cache eviction.

- [picodata#2732] Fixed a panic when attempting to inherit privileges via SQL
  (e.g., `GRANT admin TO somebody`). We do not support privilege inheritance
  via `GRANT user1 TO user2`. The system now validates the grantee type and
  returns a proper `NoSuchRole` error instead of panicking.

- Reused CTE bodies are now materialized once per query instead of being
  silently inlined per reference, fixing wrong results for non-deterministic
  CTE bodies and avoiding redundant recomputation.

- Fixed NOT push-down: no longer short-circuits before recursing into operand
  subtrees. The pass now also descends into Cast children to simplify NOTs nested inside.

- [picodata#2775] Dropping the primary index is now rejected with a clear error.

- `_pico_db_config` can no longer be truncated or deleted, as such operations
  may break instances or clusters.

- Fixed crash when disabling a plugin with slow background jobs. Previously,
  if a job didn't finish within the shutdown timeout, the plugin library could
  be unloaded while the job fiber was still running.

- Fix cold restart deadlock where all instances in a replicaset would get empty
  replication configs, preventing synchronization. The governor now includes
  only the master in the fallback replication config, preserving conflict
  isolation while allowing the cluster to recover.

- Fixed plugin unnamed background jobs being marked with wrong source location
  (missing `#[track_caller]` attribute).

- Revoking privileges from `admin` user caused a panic. Now, revoking priviliges
  from `admin` user is forbidden, for same reasons as for the `pico_service` user.

- Fixed sentinel panic on long activation wait.

- Fixed an out-of-bounds panic in plugin RPC client when selecting a random
  candidate instance for `RequestTarget::Any`.

- [picodata#2838] Fixed panic on single-node cluster forced expel
  ("removed all voters"), which now returns an explicit error.

- [picodata#2888] Fixed a bug where cluster would fail to bootstrap if there were no voter
  instances in the initial `--peer` set.

- Fixed the `Storage cache hitrate` panels in the bundled Grafana dashboard.
  They previously referenced non-existent metric names
  (`pico_storage_cache_1st_requests_total` / `…_2nd_requests_total`) and the
  formula folded DML traffic into the storage hitrate, silently inflating it.
  The panels now compute `hits / (hits + misses)` from
  `pico_storage_cache_hits_total` / `pico_storage_cache_misses_total` (DQL-only
  by construction), aggregated across `rpc_type` so the iproto path
  (`1st`, `2nd`) and the local fast-path (`local`) are reflected together.

- All cache panels in `monitoring/dashboard/Picodata.json` now respect the
  dashboard's `$tier` and `$replicaset` template variables.

- Fixed CAS conflict detection for globally distributed tables with secondary
  unique indexes. Previously, stale CAS requests could be appended to the raft
  log with different primary keys but the same secondary unique key, causing
  replicas to fail applying the later entry and preventing raft from advancing.
  Such requests are now rejected with a retriable `CasConflictFound` error.

- [picodata#2926] Reduced log verbosity in vshard for routine replicaset events.

- Implement and export `box_session_user_name` function in tarantool-sys ([tarantool!387](https://git.picodata.io/core/tarantool/-/merge_requests/387)).
- Implement a function `tarantool::session::user_name` and use it in the `on_access_denied` trigger to prevent an implicit multi-statement transaction, which panicked ([!3196](https://git.picodata.io/core/picodata/-/merge_requests/3196)).

#### config

- Fixed a regression in config parsing. `--iproto-listen`, `--iproto-advertise` and
  `--http-listen` were triggering an error instead of overriding corresponding value
  in yaml config when deprecated listen options were used in the config.

#### discovery

- Discovery no longer panics on multi-address nodes ([picodata!3312]).

## [25.1.6] - 2026-07-13

### Fixes

- Fixed excessive logging when DdlCommit could not be applied on a replica.
- Queries of the form `(a OR b) AND (c OR d) AND (e OR f)...` could grow 
  exponentially after DNF conversion. This led to a stack overflow. A limit of 
  512 disjunctions has been added; if this limit is exceeded, the DNF is not 
  constructed. You may notice this in the `EXPLAIN` output:
  `Query (STORAGE)`. It is recommended to rewrite such queries [picodata!3353].

## [26.1.5] - 2026-07-01

## Features

- [picodata#2952] Added the `instance.wal_dir` configuration parameter, which
  sets the directory where WAL files are stored.
- Extended constant folding: AND/OR identities, identity rules for equality with
  true and inequality with false.

## Fixes

- [picodata#3312] Discovery no longer panics on multi-address nodes.

## [26.1.4] - 2026-05-28

### Fixes

- [picodata#2926] Reduced log verbosity in vshard for routine replicaset events.
- Vinyl: fix page index min-key corruption in LCP groups

## [26.1.3] - 2026-05-21

### Breaking changes

- `CancellationTokenHandle::cancel()` now returns `Rc<OnceEvent>` instead of
  `Channel<()>`. Use `finish_event.is_finished()` to check completion or
  `finish_event.wait_timeout(duration)` to wait with a timeout.
- Rename fields in `/api/v1/health/status` response: `reasons` to `issues`,
  status level `unhealthy` to `broken`.
- `picodata demo` subcommand is now gated behind the `demo` Cargo feature,
  disabled by default. To build with demo, use `CARGO_FLAGS_EXTRA="--features demo"`.

### Features

- Improved accuracy of `space:len()` for Vinyl tables.
- Support `DELETE` statementes inside transactional `DO` blocks.
- Support `INSERT` statements inside transactional `DO` blocks.
- [picodata#1596] Added support for `ARRAY` columns in `CREATE TABLE` and
  `ALTER TABLE ADD COLUMN`. Supported syntax: `T[]`, `T[N]`, `T[N][M]`,
  `T[][]`, `T ARRAY`, `T ARRAY[N]`. Declared type and sizes are documentation
  only and do not affect the internal implementation for now.

### Fixes

- Fixed crash when disabling a plugin with slow background jobs. Previously,
  if a job didn't finish within the shutdown timeout, the plugin library could
  be unloaded while the job fiber was still running.
- Fixed the `NO_ROUTE_TO_BUCKET` error that occurred when sending a request to
  the single node of a replicaset during its restart. This error is now retried
  by the router.
- [picodata#2842] Fixed the `schema version has changed: need to re-compile SQL statement`
  error, which could occur when you execute multiple DQL queries due to
  yield during cache eviction.
- Fixed sentinel panic on long activation wait.
- [picodata#2812] Use direct RPC for query metadata on DQL cache miss
  - Replace vshard-based Lua dispatch with ConnectionPool::call_raw for
    the proc_query_metadata callback. This fixes SQL query execution from
    arbiter tier instances (bucket_count=0) where no vshard router exists.
- [picodata#2888] Fixed a bug where cluster would fail to bootstrap if there were no voter
  instances in the initial `--peer` set.
- Revoking privileges from `admin` user caused a panic. Now, revoking priviliges
  from `admin` user is forbidden, for same reasons as for the `pico_service` user.
- Fixed `ALTER PLUGIN ADD SERVICE TO TIER` accepting nonexistent tier names.
  Now validates that the specified tier exists and returns an error otherwise.
- Backup operation will now be automatically aborted if there are offline instances.
  This prevents cluster being locked in a readonly state.
- [picodata#2732] Fixed a panic when attempting to inherit privileges via SQL
  (e.g., `GRANT admin TO somebody`). We do not support privilege inheritance
  via `GRANT user1 TO user2`. The system now validates the grantee type and
  returns a proper `NoSuchRole` error instead of panicking.

## [26.1.2] - 2026-04-14

### Changed

- Optimize `/api/v1/tiers` and `/api/v1/cluster` endpoints to reduce RPC calls.
  HTTP addresses are now read from `_pico_peer_address` storage instead of RPC,
  and memory info is only fetched from replicaset leaders. This reduces the
  number of RPC calls from O(N×RF) to O(N) where N is the number of replicasets.
  Offline instances now show their HTTP address (from storage) instead of empty string.

### Fixes

- Fixed a SQL planner panic caused by stale type metadata after clone-based
  rewrites such as `BETWEEN` normalization and `GROUP BY` alias expansion.
- Fixed a bug with the storage cache that caused an error "Temporary table TMP_ not found".
- Fixed a regression in config parsing. `--iproto-listen`, `--iproto-advertise` and
  `--http-listen` were triggering an error instead of overriding corresponding value
  in yaml config when deprecated listen options were used in the config.
- Fixed a permission error occured during query planning for non-admin users.
- Fix cold restart deadlock where all instances in a replicaset would get empty
  replication configs, preventing synchronization. The governor now includes
  only the master in the fallback replication config, preserving conflict
  isolation while allowing the cluster to recover.
- Fixed the errors `box.cfg.read_only is true` and `Failed to add a storage reference`,
  which occurred when restarting a storage instance and previously required a retry.
- Fixed the `query for request_id with plan_id not found` error that occurred
  on queries with `UNION` of `CTE` on a cluster consisting of multiple instances.
- Fixes an issue when http and plugin addresses were inserted into `_pico_peer_address`
  when an instance joined a mixed-version cluster, causing a panic on older instances.
  It is also now not possible to bootstrap an 26.1.x instance defining a plugin listener
  address into a mixed 25.5.x and 26.1.x cluster - cluster has to be fully updated to do that.


## [26.1.1] - 2026-03-24

### Features

- Unified socket configuration: introduce new `instance.iproto`, `instance.http`,
  and `instance.pgproto` config sections that consolidate listen/advertise/TLS settings
  per protocol. Old top-level parameters (`instance.iproto_listen`,
  `instance.iproto_advertise`, `instance.http_listen`, `instance.pg`) are deprecated
  but remain functional. HTTP server is now enabled by default on port 5327.
  HTTP and pgproto peer addresses are stored in `_pico_peer_address` system table
  with corresponding connection types (`http`, `pgproto`, `plugin:<name>.<service>`).
- Rework SQL execution protocol for DML queries to reduce data transfer.
- Support JSON_EXTRACT_PATH function.
- Introduce non-blocking SQL execution to prevent fiber starvation.
- New column `sync_incarnation` is added to `_pico_instance` system table.
- New ALTER SYSTEM parameter `governor_check_replication_error` (default: true)
  enables the checking if replication is broken on any instance, in which case
  the instance will be automatically made Offline.
- New ALTER SYSTEM parameter `sql_log` (default: false)
  enables logging of all SQL statements to log file.
- Add CREATE TABLE syntax "PRIMARY KEY (bucket_id, ...)":
  - When this syntax is used, there is no separate 'bucket_id' index;
  - Instead, 'bucket_id' is included as the first part of the primary key index.
- New columns `target_state_reason` & `target_state_change_time` in `_pico_instance` system table
- Added env option PICODATA_UNSAFE_FORCE_RECOVERY.
  - Possible values: true, false.
  - This option is passed to Tarantool as `force_recovery` option.
  - If force_recovery equals true, Tarantool tries to continue
    if there is an error while reading a snapshot file (at server instance start)
    or a write-ahead log file (at server instance start or when applying
    an update at a replica.
- Introduce `read_preference` option for routing DQL queries to replicas in specific scenarios.
- Introduce `pico_stmt_invalidation` option for getting errors when binding invalid statements.
- Introduce `pico_query_metadata` option for getting distribution key metadata.
- Introduce `sql_preemption_opcode_max` to control the VDBE opcode interval
  between execution time checks when `sql_preemption` is enabled.
- New ALTER SYSTEM parameter `sql_runtime_concurrency_max` (default: `1`)
  limits the number of simultaneously executing SQL requests per instance.
- Support cluster update to next major version (26.1.0).
- Support compatibility between the next major Picodata version and older plugin versions.
- Add support for `EXPLAIN (RAW)` for queries that fail at local sql execution stage.
- Add unlogged tables to SQL:
  - Unlogged tables' updates are not writeen into the WAL, so they are not persisted on restarts of
    an instance and are not replicated. On leader change, all unlogged tables are truncated to
    prevent inconsistencies. Creating unlogged tables is possible with the `CREATE UNLOGGED TABLE ...`
    syntax. Unlogged tables are implemented as Tarantool data-temporary spaces, so it is not possible to
    store them using the vinyl engine.
- \[breaking\] Instead of always being a tier with name `default`, default tier is now the first tier mentioned in the config.
- Add support for `compression_level` Vinyl option for secondary indices created with `CREATE INDEX`.
- Add support for Vinyl index options (`bloom_fpr`, `page_size`, `range_size`, `run_count_per_level`,
  `run_size_ratio`, `compression_level`) in `CREATE TABLE ... WITH (...)` syntax for configuring
  implicit primary key and bucket_id indices.
- Add suppoort for anonymous blocks. An anonymous block is a sequence of statements that execute
  queries transactionally. Blocks are single-bucket, meaning that all the queries within the
  block must be executed on the same bucket (or have distribution any).
- Add optimization for Limit + Distinct and Limit + OrderBy.
  When certain conditions are met, the Limit node is added to the local stage of SQL query plan.

  Supported statements are:
  - QUERY: execute the given query;
  - RETURN QUERY: execute the given query and return its result.

  Example of a block query:
  ```sql
  DO $$ BEGIN
    RETURN QUERY SELECT a FROM t WHERE pk = 1;
    UPDATE t SET a = a + 1 WHERE pk = 1;
  END $$;
  ```
- Add detailed health status endpoint (`/api/v1/health/status`) with instance, Raft, bucket, and cluster information.
- Add support for Kubernetes startup, liveness and readiness probes.
- Support `bucket_count=0` for tiers. A tier with `bucket_count=0` has no sharded data
  (only global system tables) and is intended for "arbiter" tiers used in Raft consensus.
  Vshard bootstrap and configuration are skipped for such tiers, and replicaset expel
  proceeds without waiting for bucket transfer. Creating sharded tables on a zero-bucket
  tier is rejected with a clear error.
- Add support for `EXPLAIN (RAW)` for block queries.
- Speed up instance restart by actively trying to identify the raft leader instead of waiting for it to send a heartbeat to us.
- Refactor the plan id calculation for more accurate and faster caching.
- ACL/ALTER SYSTEM/ALTER INDEX RENAME operations now support WAIT APPLIED GLOBALLY / WAIT APPLIED LOCALLY syntax and
  default to globally, matching DDL behavior.
- Add bucket estimation for INSERT queries in explain.
- Support reading from global tables in anonymous blocks; writing is not supported yet.
- Upgrade Tarantool from 2.11.5 to 2.11.8.
- Add migration context validation API into plugin SDK.
- Introduce a local SQL execution path for eligible queries that bypasses
  `iproto` on the current instance; usage is exposed via the
  `pico_sql_local_query_total` and `pico_sql_local_query_duration` metrics.
- Remove unnecessary `Motion(Full)` for queries that are guaranteed to be routed to a single node due to the sharding key filter.
- SQL function `version` now prefixes picodata version with `picodata `, allowing PostgreSQL clients to easily detect the use of picodata.

### CLI
- Completely re-architected `picodata demo` subcommand:
  - Fixed improper signal handling (SIGINT, SIGTERM) and process termination.
  - Added graceful shutdown and guaranteed cleanup of child processes.
  - Introduced cluster orchestration model for simplified lifecycle management.
  - Added configurable command-line parameters and cluster information display.
  - Add machine-readable output formats to `picodata admin`
  - Add long version output (-VV) with more info

### WebUI
- Webui now displays the value of `cluster_version` instead of current
  instance's version. That way you can easily tell if the cluster has been
  upgraded successfully or not yet.
- the display of the target state in the instance card has been removed
- the ability to group by replicas has been removed
- added a visual indication of the problem status for the offline instance counter
- virtualization has been applied to the tiers and instance list
- the cluster information is displayed in the header
- the filter has been redesigned, now it is constantly displayed in front of the list of shooting ranges or instances. Added the ability to filter by text and by tags, such as dash name, replica set name, instance name, version, status.

### Fixes

- Fixed that governor would hang indefinitely if an Offline replicaset had
  target_master_name != current_master_name.
- Fixed that instance would hang indefinitely when trying to join the cluster if
  the cluster becomes too big.
  NOTE: The fix requires modifying the proc_raft_join RPC response format
  which technically breaks compatibility with previous versions of picodata.
  However picodata explicitly doesn't support heterogeneous joins (when version
  of joining instances mismatches version of cluster), so this shouldn't be a
  problem for anybody. NOTE also that this doesn't affect restarting instances
  which already joined the cluster.
- Fixed a crash when SQL request arrives before instance is properly initialized
- Fixed that instances would be made Offline immediately after a raft entry is
  applied if there weren't any entries applied for a long time before that
- Fixed that instances would randomly fail with ER_READONLY during bootstrap
- Fixed ER_BOOTSTRAP_CONNECTION_NOT_TO_ALL failure during instance join stage.
- Fixed that governor would send redundant proc_sharding RPCs which would make
  it impossible to deploy huge clusters. Now RPCs from governor are split into
  batches of configurable size (default 200, ALTER SYSTEM parameter `governor_rpc_batch_size`).
- Improve upgrade flow for creating Lua stored functions (exported to SQL).
- Node construction is now deferred until actually needed, avoiding unnecessary
  work for cached queries on any instance execution
- Fixed a memory leak in SQL API of plugin SDK
- `picodata status` no longer panics when `stdout`, `stderr`,
  or both are redirected to a broken pipe.
- Fixed that the whole replicaset would be broken if one instance get's a
  replication conflict. (See also https://git.picodata.io/core/picodata/-/issues/2231).
- Fixed that governor would sometimes be blocked in read_only on a DDL operation
  mode not being able to apply any subsequent raft operations.
- Introduce unnamed_join alias for motions with joins under them to distinguish columns with identical names
- Governor RPC batching is also implemented for proc_apply_schema_change.
- Governor RPC batching is also implemented for proc_apply_backup.
- Datetime literals should support `yyyy-mm-dd` format, e.g. `select '2026-01-17'::datetime`.
- Fix type inference for the `a BETWEEN b AND c` expression; now types of `a`, `b` and `c` should be
  properly unified, meanining that `select '2026-01-13' between '2026-01-01'::datetime and '2026-01-20'`
  will work as expected.
- Fixed that upgrading between patch versions wouldn't run upgrade scripts.
- Fixed assertion failure in CAS right after raft leader change followed by
  persisted raft log tail truncation.
- Fixed instance.vinyl.* options to be applied to primary and bucket_id indices.
- Fixed a crash in proc_runtime_info when the last applied raft entry contained
  a unicode string where a 100th byte position was not on a character boundary.
- Fixed that sentinel_loop was broken during upgrade from versions before 25.5.3.
- Fixed ignoring `NULLS FIRST` and `NULLS LAST` in unnamed window queries with ordering.
- Fixed metadata loss in queries with LIMIT clause in picodata admin.
- Fixed invalid volatile flag for rust-implemented builtin functions.
- Fixed governor's `ConfigureReplication` step was broken during upgrade from before 25.5.3
- Fixed that instances from tiers with can_vote=false attempting to promote to raft leader.
- Fixed that `--pg-advertise` CLI argument was erroneously disallowed to be used
  simultaneously with `--iproto-advertise`.
- Fixed a race condition between DDL (i.e., TRUNCATE) and DQL when the preemption option is enabled.
- Fixed concurrent access to storage temporary tables by synchronizing their lifecycle
  and execution with a per-plan lock.
- Fixed a number of vinyl issues by backporting upstream patches
- Fixed an issue where upgrade operations were inserted incorrectly
  when applying system catalog changes for several catalog versions.
- Fixed `picodata plugin configure` panic on attempt to update non-existent plugin or a non-existing
  service of an existing plugin.
- Fixed `proposal dropped` errors sometimes being returned from DDL commands for example when raft is unknown.
- Fixed an RPC to avoid skipping metrics collection code path on early return in procedure implementation.
- Make sure that single-tiered clusters upgraded from 25.3.x always have a default tier.
- Fixed that instances would fail with ER_READONLY while joining a replicaset
  whose master was still bootstrapping. Governor no longer triggers mastership
  failover for a master that is in the initial Offline(0) join state and has
  not yet had a chance to become Online.
- Fixed local SQL iterators to survive fiber yields during table truncation.
- Fixed a caching bug affecting `UNION` queries with global and sharded tables in a cluster of several replicasets.
- Fixed a caching bug that caused some different queries to tables with `bucket_id` in the primary key to have the same plan id.
- Fixed SUM/AVG type resolution for Double
- Fixed incorrect filter pushdown into compound queries containing window functions.

### Observability

- All duration-based metrics now report in fractional seconds instead of
  milliseconds for consistency with Prometheus and more precision.
- RPC request durations now use a monotonic high-precision clock instead
  of the event-loop clock to improve timing accuracy.
- Added SQL temp-table lock metrics:
  `pico_sql_temp_table_leases_total` and
  `pico_sql_temp_table_lock_waits_total`.

### Breaking changes

- Remove `tros` and `tarolog` dependencies from `picodata-plugin`. These
  libraries can still be used as direct dependencies when needed.
- Hashing behavior changed for `DOUBLE` type fields in primary keys
  and distribution keys. Previously, values were always re-encoded as MP_DOUBLE
  (9 bytes) before hashing. Now, integer-representable doubles (e.g., `1.0`)
  are converted to integer encoding before hashing, making them hash identically
  to their integer equivalents (e.g., `1`). This is correct behavior that allows
  lookups like `SELECT * FROM t WHERE double_col = 1` to find rows inserted with
  `double_col = 1.0`. However, existing data sharded on `DOUBLE` keys containing
  integer values may have different bucket assignments after upgrade.


## [25.5.9] - 2026-03-20

### Fixes

- Support cluster update to next major version (26.1.0).
- Fixed incorrect filter pushdown into compound queries containing window functions.


## [25.5.8] - 2026-02-25

### Features

- New ALTER SYSTEM parameter `sql_log` (default: false)
  enables logging of all SQL statements to log file.
- Introduce `sql_preemption_opcode_max` to control the VDBE opcode interval
  between execution time checks when `sql_preemption` is enabled.
- Fixed local SQL iterators to survive fiber yields during table truncation.

### Fixes

- Fixed that `--pg-advertise` CLI argument was erroneously disallowed to be used
  simultaneously with `--iproto-advertise`.
- Fixed an issue where upgrade operations were inserted incorrectly
  when applying system catalog changes for several catalog versions.


## [25.5.7] - 2026-02-10

### Fixes

- Fixed a number of vinyl issues by backporting upstream patches


## [25.5.6] - 2026-02-06

### WebUI
- Webui now displays the value of `cluster_version` instead of current
  instance's version. That way you can easily tell if the cluster has been
  upgraded successfully or not yet.

### Fixes

- Fixed governor's `ConfigureReplication` step was broken during upgrade from before 25.5.3
- Fixed that instances from tiers with can_vote=false attempting to promote to raft leader.
- Fixed a crash in case of any error during TRUNCATE operation.
- Fixed a race condition between DDL (i.e., TRUNCATE) and DQL when the preemption option is enabled.


## [25.5.5] - 2026-01-26

### Fixes

- Fixed assertion failure in CAS right after raft leader change followed by
  persisted raft log tail truncation.
- Fixed a crash in proc_runtime_info when the last applied raft entry contained
  a unicode string where a 100th byte position was not on a character boundary.
- Added env option PICODATA_UNSAFE_FORCE_RECOVERY.
  - Possible values: true, false.
  - This option is passed to Tarantool as `force_recovery` option.
  - If force_recovery equals true, Tarantool tries to continue
    if there is an error while reading a snapshot file (at server instance start)
    or a write-ahead log file (at server instance start or when applying
    an update at a replica.
- Always open vylog files with O_SYNC.
- Fixed that sentinel_loop was broken during upgrade from versions before 25.5.3.


## [25.5.4] - 2026-01-21

### Fixes

- Introduce unnamed_join alias for motions with joins under them to distinguish columns with identical names
- Fix erroneous logic of counting rows returned from replicasets which led to undercovered limit exceedance
  errors.
- Fixed that upgrading between patch versions wouldn't run upgrade scripts.
- Datetime literals should support `yyyy-mm-dd` format, e.g. `select '2026-01-17'::datetime`.
- Fix type inference for the `a BETWEEN b AND c` expression; now types of `a`, `b` and `c` should be
  properly unified, meanining that `select '2026-01-13' between '2026-01-01'::datetime and '2026-01-20'`
  will work as expected.


## [25.5.3] - 2026-01-15

### Features

- Support JSON_EXTRACT_PATH function.
- New column `sync_incarnation` is added to `_pico_instance` system table.
- New ALTER SYSTEM parameter `governor_check_replication_error` (default: true)
  enables the checking if replication is broken on any instance, in which case
  the instance will be automatically made Offline.
- New columns `target_state_reason` & `target_state_change_time` in `_pico_instance` system table

### Fixes

- Fixed that the whole replicaset would be broken if one instance get's a
  replication conflict. (See also https://git.picodata.io/core/picodata/-/issues/2231).
- Fixed that governor would sometimes be blocked in read_only on a DDL operation
  mode not being able to apply any subsequent raft operations.


## [25.5.2] - 2025-12-26

### Features

- Rework SQL execution protocol for DML queries to reduce data transfer.
- Introduce non-blocking SQL execution to prevent fiber starvation.

### Fixes

- Fixed that governor would hang indefinitely if an Offline replicaset had
  target_master_name != current_master_name.
- Fixed that instance would hang indefinitely when trying to join the cluster if
  the cluster becomes too big.
  NOTE: The fix requires modifying the proc_raft_join RPC response format
  which technically breaks compatibility with previous versions of picodata.
  However picodata explicitly doesn't support heterogeneous joins (when version
  of joining instances mismatches version of cluster), so this shouldn't be a
  problem for anybody. NOTE also that this doesn't affect restarting instances
  which already joined the cluster.
- Fixed a crash when SQL request arrives before instance is properly initialized
- Fixed that instances would be made Offline immediately after a raft entry is
  applied if there weren't any entries applied for a long time before that
- Fixed that instances would randomly fail with ER_READONLY during bootstrap
- Improve upgrade flow for creating Lua stored functions (exported to SQL).
- Fixed that governor would send redundant proc_sharding RPCs which would make
  it impossible to deploy huge clusters. Now RPCs from governor are split into
  batches of configurable size (default 200, ALTER SYSTEM parameter `governor_rpc_batch_size`).
- Node construction is now deferred until actually needed, avoiding unnecessary
  work for cached queries on any instance execution
- Fixed a memory leak in SQL API of plugin SDK


## [25.5.1] - 2025-12-19

### Features

- Change the default memtx_checkpoint_count from 2 to 1. If a user needs a checkpoint, they can use SQL BACKUP statement, no need to occupy extra space by default.
- Reduce the frequency of heartbeats sent to raft learners, reducing the cluster traffic.
- Refactor SQL executor to reduce memory allocations.
- Plugins and webUI now support scram-sha256 auth.
- SQL optimizer may now select indices for comparison operators with mixed number
  types (e.g. pk int < decimal) and datetime.
- Vinyl improvements to decrease in-memory page index size.
- Add HTTPS support for metrics and WebUI
- Add the _pico_bucket(tier_name) function to show vshard bucket distribution.
- Rework SQL execution protocol for DQL queries to reduce data transfer.

### Fixes
- Fix compilation error on ARM architecture.
- Fix eliminate erroneous ER_READONLY message in logs when executing TRUNCATE on
  global tables sometimes (See also https://git.picodata.io/core/picodata/-/issues/2274).
- Fix possible crash when using TLS for iproto communication within cluster.
- Specifying `instance.iproto_tls.enable` parameter via configuration file.
- Prevent conflicts when creating tables with renamed table names.
- Fix CREATE TABLE hanging on index conflict.
- Print upper bound of a signed 64-bit integer for ALTERing the `sql_storage_cache_count_max`,
  instead of an unsigned 64-bit integer, after `UNSIGNED` has been deleted internally and range
  has been changed.
- Resolve hang when using TLS (hang in `ssl_iostream_destroy` when fiber is cancelled).
- Resolve hang when using TLS (fix infinite loop in coio_writev_timeout on SSL_ERROR_ZERO_RETURN).
- Fix Service::on_leader_change callbacks not being called after master goes Offline
  due to sentinel auto-offline policy (See also https://git.picodata.io/core/picodata/-/issues/2303).
- Fixed a bug where the raft snapshot would sometimes contain incorrect term
  which would result in an unrecoverable failure of the receiving instance.
- DML to global tables no longer will fail with errors such as "Compacted"
  (See also https://git.picodata.io/core/picodata/-/issues/2273).
- Fix `use-after-poison` in `proc_sql_execute`.
- Fixed a bug which made the effective value of `pg_portal_max` be the same as `pg_statement_max`
- Fix trigger execution and privilege initialization for scram-sha256 auth in pgproto.
- Fixed possible ER_BOOTSTRAP_READONLY failure during instance bootstrap.
- Fixed a possible bootstrap failure when joining multiple instances at the same
  time. NOTE: The fix requires modifying the proc_raft_join RPC response format
  which technically breaks compatibility with previous versions of picodata.
  However picodata explicitly doesn't support heterogeneous joins (when version
  of joining instances mismatches version of cluster), so this shouldn't be a
  problem for anybody. NOTE also that this doesn't affect restarting already
  instances which already joined the cluster.
- Fix pico_instance_state metric to report correct value on all instances
- Fixed a bug where some queries that changed the table schema checked WRITE permissions instead of ALTER permissions.
- Fix `DO NOTHING` conflict policy error on unique indices for globally distributed tables.
- Lua datetime functions `to_char` and `to_date` are now strict (returns `NULL` when at least one argument is `NULL`).
- Fix name resolution in HAVING if projection contains a param.
- Fixed that vshard would consume non-negligible amount of resources when idling
  on big cluster setups.

### WebUI
- Introduce display of used memory in terms of tier
- Make offline instance count red in case if there are offline instances
- Get rid of "target state" field due to its uselessness

### ACL
- Support granting CREATE privilege on specific table.

### SQL
- Support indexing arrays, i.e. `a[1][2]` expressions.
- Support indexing maps with string keys, i.e. `m['key']` expressions.
- Add IF NOT EXISTS support for ALTER TABLE ADD COLUMN.
- Support for a new set of volatile scalar functions, providing service information:
  - `pico_instance_name()`: returns a name of the current instance.
  - `pico_replicaset_name()`: returns a name of the replicaset in which current instance is.
  - `pico_tier_name()`: returns a name of the tier in which current replicaset of current instance is.
  - `pico_instance_dir()`: returns an absolute path to the current instance working directory
    (do not confuse with share directory, which is used for plugins).
  - `pico_config_file_path()`: return an absolute path to the current instance configuration file. It
    does not check whether the config exist, it will still return the initial path. If the instance was
    started without specifying an instance config, it will return `null`.
- Support ALTER INDEX RENAME command to rename an existing index.
- Introduced various optimizations reducing memory allocations and
  eliminating unnecessary plan traversals and modifications.
  Some highlights:
  - Eliminated unnecessary parameter clones.
  - Skipped optimizations for plans that cannot benefit from them.
  - Cached results of some transformations.
  - Eliminated allocations in various places.
  - Avoided sending unused vtables for INSERT queries.

  As a result:
  - INSERT performance increased by 20%-70% depending on the size of the rows.
  - TPC-B performance increased by ~10%.
- Support `EXPLAIN (RAW)` for DML queries.

- Add INDEXED BY clause. It is sqlite feature which allows to specify index for
  table lookup.

### Pgproto
- Add support for configuring pgproto TLS certificates via:
  - `instance.pg.ssl` (enable/disable TLS)
  - `instance.pg.cert_file` (client certificate path)
  - `instance.pg.key_file` (private key path)
  - `instance.pg.ca_file` (CA certificate path).

### Observability
- Added metrics `pico_sql_global_dml_query` and `pico_sql_global_dml_query_retries`
  which report respectively the total number of SQL DML operations on global
  tables and number of times these operations had to be retried due to CAS conflicts.

### Configuration
- Changed default value for `raft_wal_count_max` ALTER SYSTEM parameter from 64 to 16384.

## [25.4.4] - 2025-11-12

### Fixes
- Fixed a bug where the raft snapshot would sometimes contain incorrect term
  which would result in an unrecoverable failure of the receiving instance.
- Resolve hang when using TLS (hang in `ssl_iostream_destroy` when fiber is cancelled).
- Resolve hang when using TLS (fix infinite loop in coio_writev_timeout on SSL_ERROR_ZERO_RETURN).
- DML to global tables no longer will fail with errors such as "Compacted"
  (See also https://git.picodata.io/core/picodata/-/issues/2273).
- Fix trigger execution and privilege initialization for scram-sha256 auth in pgproto.

### SQL
- Add IF NOT EXISTS support for ALTER TABLE ADD COLUMN.

### Observability
- Added metrics `pico_sql_global_dml_query` and `pico_sql_global_dml_query_retries`
  which report respectively the total number of SQL DML operations on global
  tables and number of times these operations had to be retried due to CAS conflicts.

## [25.4.3] - 2025-10-15

### Fixes
- Fix possible crash when using TLS for iproto communication within cluster.
- Specifying `instance.iproto_tls.enable` parameter via configuration file.
- Prevent conflicts when creating tables with renamed table names.
- Fix CREATE TABLE hanging on index conflict.
- Fix Service::on_leader_change callbacks not being called after master goes Offline
  due to sentinel auto-offline policy (See also https://git.picodata.io/core/picodata/-/issues/2303).

### Pgproto
- Add support for configuring pgproto TLS certificates via:
  - `instance.pg.ssl` (enable/disable TLS)
  - `instance.pg.cert_file` (client certificate path)
  - `instance.pg.key_file` (private key path)
  - `instance.pg.ca_file` (CA certificate path).

## [25.4.2] - 2025-10-09

### Fixes
- Fix compilation error on ARM architecture.
- Fix eliminate erroneous ER_READONLY message in logs when executing TRUNCATE on
  global tables sometimes (See also https://git.picodata.io/core/picodata/-/issues/2274).

### WebUI
- Add a login form and JWT-based session management. The JWT secret is stored in
  the `_pico_db_config` table as `jwt_secret`. Set `jwt_secret` to an empty string ("")
  to disable authentication. On upgrade, Picodata leaves the existing `jwt_secret`
  unchanged. To enable web authentication on existing clusters, reset `jwt_secret`
  via the `ALTER SYSTEM` API.

## [25.4.1] - 2025-10-02

### Features

- Support unique indexes with non-sharded columns on sharded tables, with sharding key prefix provided
- Introduce the governor script to add `is_default` column to the `_pico_tier` table
- Pgproto now reports more verbose TLS error messages
- Validate cluster UUID during IPROTO handshake and propagate `cluster_uuid` via IPROTO_ID. Connections with a mismatching `cluster_uuid` are rejected, ensuring cross-cluster isolation.
- Instance's which loose ability to apply raft log updates will automatically
  become Offline. (See also https://git.picodata.io/core/picodata/-/issues/2238).
- Support TLS in IPROTO for intra-cluster communication and CLI.
  - Configure via new config section: `instance.iproto_tls`;
  - Run CLI with new arguments: `--tls-cert`, `--tls-key`, `--tls-ca`.
- Support TLS certificate authentication
  - Use the certificate's Common Name (CN) field as the username;
  - For example, use `CN=dbuser@company.com` or `CN=dbuser` in the certificate to authenticate the user "dbuser";
  - This method takes precedence over other authentication mechanisms.
- New ALTER SYSTEM parameter `plugin_check_migration_hash` (default: true)
  allows disabling plugin migration file checksum validation. This allows plugin
  authors to more easily fix mistakes in migration files.
- It is now possible to use `scram-sha256` auth method for old and new users.
  Currently, the method is only compatible with pgproto, which means it
  won't be available for picodata plugins or iproto connections.

### Observability
- `instance_name` is now the primary label for Prometheus metrics.
- Added the metric `pico_info_uptime{instance_name, instance_dir_name, replicaset, tier, cluster_name}`.
- Updated Grafana dashboard: legends now use `{{instance_name}}`.

### SQL
- SQL supports scalar function `abs()`.
- Multiple `OPTIONS` specified in an SQL query no longer result in an error.
  Instead, the rightmost option takes precedence.
- SQL now supports the `AUDIT POLICY` operation to enable or disable audit logging of DML operations for specific users.
  - Use cases:
    - `AUDIT POLICY dml_default BY dbuser` - enables audit logging of DML operations for user "dbuser"
    - `AUDIT POLICY dml_default EXCEPT dbuser` - disables audit logging of DML operations for user "dbuser"
  - Currently, only one policy named `dml_default` is supported.
- Maximum value for `Integer` and `Unsigned` type is ***9223372036854775807***.

### Fixes
- Fixed "instance is already joined" error if picodata crashes during reboostrap
  (see also https://git.picodata.io/core/picodata/-/issues/2077).
- Supported detecting and fixing broken replication.
- Remove unnecessary timeout on local Unix domain sockets in `picodata admin` command.
  Unlike network sockets, local sockets don't silently hang - a server crash
  immediately breaks the connection, making timeouts redundant. This fixes an issue
  where long-running plugin commands could be incorrectly aborted due to the
  artificial timeout.
- Supported backoff strategies when configuring vshard from the governor.
- Fixed restart the whole cluster at once taking too long.
- Fixed an issue where `cluster.shredding` option does not get applied on instance restart.
- `EXPLAIN` queries now support `OPTION` (e.g. `EXPLAIN SELECT 1 OPTION (SQL_VDBE_OPCODE_MAX = 6)`)
- Fixed joining a replica after expel with the same instance name as the
  expelled one (see also https://git.picodata.io/core/picodata/-/issues/2173).
- Fixed an out-of-memory crash when using Response::encode_rmp with large
  collections in plugin API (see also https://git.picodata.io/core/picodata/-/issues/2028).
- Upgraded luajit to fix several issues.
  See https://git.picodata.io/core/tarantool/-/merge_requests/282 for details.
- Fixed bizarre row order produced by ORDER BY <uuid>.
- Fixed restarting the cluster without some of the voters
  (see also https://git.picodata.io/core/picodata/-/issues/2202).
- Fixed potential undefined behavior in plugin RPC handler arguments.
- Picodata now loads all certificates from `ca.crt`, not just the first one.
- Fixed a possible state corruption in case picodata crashes after receiving a
  raft snapshot with a stale schema version.
- Fixed TRUNCATE operation for global tables.

### CLI

- Authentication method flags now use automatic recognition system, instead
  of relying on default values, delivering less error-prone and complex user
  experience.
  See <https://git.picodata.io/core/picodata/-/issues/1973>.

- `picodata status` and `picodata plugin configure` now support execution with
  custom user, determining authentication method automatically on it's own.
  WARNING: If you do not specify an authentication method, it will be found
  out by brute force, which may lead to the user being blocked if the number of
  authorization attempts exceeds the limits.
  See <https://git.picodata.io/core/picodata/issues/1734>.

- `picodata plugin configure` now prints a message on success for better UX.
  See <https://git.picodata.io/core/picodata/-/issues/1904>.

- `picodata plugin configure` now returns a success code, instead of non-zero
  when trying to change plugin service parameters with the same values.
  See <https://git.picodata.io/core/picodata/-/issues/2222>.

### Plugin API

- `internal::authenticate` is now deprecated, and is a re-export of the
  same auth function in a separate module `authentication::authenticate`.
  See <https://git.picodata.io/core/picodata/-/issues/2007>.

### WebUI
 - display expelled state

## [25.3.3] - 2025-09-10

### CLI

- Authentication method flags now use automatic recognition system, instead
  of relying on default values, delivering less error-prone and complex user
  experience.
  See <https://git.picodata.io/core/picodata/-/issues/1973>.

- `picodata status` and `picodata plugin configure` now support execution with
  custom user, determining authentication method automatically on it's own.
  WARNING: If you do not specify an authentication method, it will be found
  out by brute force, which may lead to the user being blocked if the number of
  authorization attempts exceeds the limits.
  See <https://git.picodata.io/core/picodata/issues/1734>.

- `picodata plugin configure` now prints a message on success for better UX.
  See <https://git.picodata.io/core/picodata/-/issues/1904>.

### Features

- Pgproto now reports more verbose TLS error messages

### Fixes

- Record `pico_sql_query_errors_total`, `pico_sql_query_duration` and `pico_sql_query_errors_total` metrics
  for queries executed through pgproto
- Fixed joining a replica after expel with the same instance name as the
  expelled one (see also https://git.picodata.io/core/picodata/-/issues/2173).

## [25.3.2] - 2025-08-04

### Fixes

- Fixed "instance is already joined" error if picodata crashes during reboostrap
  (see also https://git.picodata.io/core/picodata/-/issues/2077).
- Remove unnecessary timeout on local Unix domain sockets in `picodata admin` command.
  Unlike network sockets, local sockets don't silently hang - a server crash
  immediately breaks the connection, making timeouts redundant. This fixes an issue
  where long-running plugin commands could be incorrectly aborted due to the
  artificial timeout.

## [25.3.1] - 2025-07-25

### Features

- Introduce automatic system catalog schema upgrade on new releases
  (automatically executing DDL/DML and creating internal functions).

### ACL
- The maximum number of users and roles that can be created has been increased from 32 to 128.

### SQL
- SQL supports `ORDER BY ... NULLS FIRST/LAST` operation.
- SQL supports `INSERT INTO ... ON CONFLICT DO FAIL/REPLACE/NOTHING` operation for globally distributed tables.
- SQL supports modulo operator `%` for integers.
- SQL supports window function `last_value()`.
- SQL supports new volatile scalar functions `pico_raft_leader_id()` and `pico_raft_leader_uuid()`.
- SQL scalar function `instance_uuid` is now marked as deprecated, consider using `pico_instance_uuid`.
- SQL supports new stable scalar function `version()`, that returns version of the current instance.
- SQL supports `CURRENT_TIMESTAMP` scalar function now.
- \[breaking\] `LOCALTIMESTAMP` now returns time with correct timezone, instead of always marking it as UTC.
- Remove `Unsigned` type from casts and general type operations:
  - The `Unsigned` type can no longer be used in casts (`CAST(x AS unsigned)`)
  - `Unsigned` no longer appears in `EXPLAIN` output
  - The type remains available only for column definitions in DDL (`CREATE TABLE`, `ALTER TABLE`)

- A new `BACKUP` SQL command is now supported for performing consistent, clusterwide backups.
  A new `--backup-dir` configuration parameter has been introduced (available via environment variable and
  config file). By default, `--backup-dir` is set to `<instance-dir>/backup`. When `BACKUP` is executed,
  each instance in the cluster saves its data into a subdirectory under `backup-dir`, named in the
  format YYYYMMDDThhmmss. The following data is included in the backup:
  * `.snap` files
  * the instance configuration file
  * `.picodata-cookie`
  * plugin data from `share-dir`

  **Note**: Backup cleanup is not automated — database administrators are responsible for
  managing and deleting old backups
- A new `picodata restore` CLI command has been added to restore data from previously created backups.
  Use the `--path` parameter to specify the path to the backup directory. The recommended restore
  procedure is:
  * Stop all instances in the cluster
  * Run `picodata restore --path <backup-path>` on each instance, using the same timestamped
    backup folder (e.g., YYYYMMDDThhmmss)
  * Restart all instances

### Pgproto

- Support LDAP with TLS (StartTLS) for LDAP authentication menthod
  - use TT_LDAP_ENABLE_TLS=true environment variable to turn on

- More metrics:
  - pico_pgproto_connections_closed_total
  - pico_pgproto_connections_opened_total
  - pico_pgproto_portals_closed_total
  - pico_pgproto_portals_opened_total
  - pico_pgproto_statements_closed_total
  - pico_pgproto_statements_opened_total
- Record `pico_sql_query_errors_total`, `pico_sql_query_duration` and `pico_sql_query_errors_total` metrics
  for queries executed through pgproto

### Config
- Config supports `instance.pg.advertise` option for pgproto server advertise address,
  which defaults to `instance.pg.listen`. It also can be set in the CLI via `--pg-advertise` option.

### WebUI

- Replicaset state now always display current leader state
- Display cluster ID and instance PG address
- Cluster info and other data refreshes automatically every 10 seconds if the window is focused
- Offline instances are now marked with a contrasting indicator

### Fixes

- Fixed numerous panics when setting invalid values for alter system parameters
- Fixed the modification of `_pico_service_route`; it is now retriable.

- Fixed a performance issue with global table DML which resulted in an up to 95x performance increase!

- Fixed sorting in WebUI - it's now consistent across reloads
- Fixed WebUI dependency on internet access for displaying fonts
- Fixed WebUI copy icons: now they copy related text on-click

- Fixed a bug which broke intra-replicaset replication when upgrading from 25.1.* to 25.2.*.
  Note that clusters broken by this bug require some manual actions in addition
  to this fix, but newer version should upgrade fine. Note also that this fix
  does not include the actual schema upgrade procedure, so the cluster will
  still have a schema of the older version of picodata. For details see
  https://git.picodata.io/core/picodata/-/issues/1946#note_157146

- Preserve parameter types provided by client.
  Previously, we'd completely replace parameter types array with the one
  derived by the Sbroad's type system. As a result, sometimes the type
  could implicitly change from VARCHAR to TEXT, causing various problems
  to client drivers.

- Fixed a bug when parsing RFC 3339 timestamps with a date-time delimiter other than `T`
  resulted in an error.

- Fixes unnecessary vshard router and storage config updates.

- Fixed a bug which could sometimes lead to unconstrained stream of requests
  from a failed instance (implemented expontential backoff for sentinel requests).

- Fixed a bug where cluster-wide settings for options `sql_vdbe_opcode_max` and `sql_motion_row_max`
  were not applied to queries made through pgproto.

- Fixed a panic in sentinel loop because of integer overflow when multiplying.

- Fixed a bug where picodata would sometimes indefinitely block when applying
  DDL operations which could result in full replicaset failure.

- Fixed a bug where picodata would sometimes indefinitely block after a
  restart and/or network failure when receiving a raft snapshot.

- Fixed a bug when a non-voting instance would sometimes be chosen as
  a bootstrap leader which would always lead to failure.

- Fixed a bug when pgproto expected users to pass parameters from the
  procedure body in CREATE PROCEDURE queries.

- Fixed a bug when pgproto failed to execute CALL queries with the following error:
  `sbroad: invalid node: node is not Relational type: Block(Procedure(Procedure { name: "proc1", values: [NodeId { offset: 0, arena_type: Arena32 }] }))`.

- Fixed a bug when config inheritance during plugin upgrades
  lead to loss of new config keys. Config inheritance was reworked and now we:
  - Inherit keys that present in both configs
  - Keep new keys untouched
  - Preserve missing keys and plugin-level config

- Fixed a bug where setting `pg_statement_max` or `pg_portal_max` to `0` could cause queries to
  fail with access error to a system table.

### Lua API

- Remove `pico.exit` function as it is no longer used.

### Plugin API

- Allowed to use different patch level versions of SDK (ex. allow to run plugin built with 25.3.1 to run on Picodata 25.3.2)
- Added `cluster_uuid()` API and corresponding `pico_ffi_cluster_uuid`
  FFI binding to retrieve the cluster UUID of the current instance.

## [25.2.3] - 2025-07-07

### Fixes

- Fixed a bug which broke intra-replicaset replication when upgrading from 25.1.* to 25.2.*.
  Note that clusters broken by this bug require some manual actions in addition
  to this fix, but newer version should upgrade fine. Note also that this fix
  does not include the actual schema upgrade procedure, so the cluster will
  still have a schema of the older version of picodata. For details see
  https://git.picodata.io/core/picodata/-/issues/1946#note_157146

- Fixed incorrect validation check for max number of users.

- Preserve parameter types provided by client.
  Previously, we'd completely replace parameter types array with the one
  derived by the Sbroad's type system. As a result, sometimes the type
  could implicitly change from VARCHAR to TEXT, causing various problems
  to client drivers.

- Fixed a bug which could sometimes lead to unconstrained stream of requests
  from a failed instance (implemented expontential backoff for sentinel requests).

- Fixes unnecessary vshard router and storage config updates.

- Fixed a bug when parsing RFC 3339 timestamps with a date-time delimiter other than `T`
  resulted in an error.

## [25.2.2] - 2025-06-25

### Features

- Increase max number of users to 128
- Support LDAP with TLS (StartTLS)

### Fixes

- Fixed a performance issue with global table DML which resulted in an up to 95x performance increase!
- Used to fail to start when raft election was in progress
- row_number marked as non-deterministic function
- Re-enable basic auth for credentials in URL

### Plugin API

- The `authentication` function has been introduced, which determines the authentication method automatically.

## [25.2.1] - 2025-05-26

### CLI
- `picodata admin` in \lua mode no longer requires a delimiter for executing commands.
- allow only the full format for address command-line arguments
  - allow `HOST:PORT`,
  - disallow `HOST` or `:PORT`,
  - this is technically a breaking change.
- provide a more detailed message for address binding errors
- set permissions of admin socket file to 0660 by default.
- `picodata expel` no longer requires the `--cluster-name` parameter; it is now marked as deprecated and will be removed in the future major release (version 26).

### Pgproto

- Do not allow connections without ssl when ssl is enabled on the server.
  - In previous versions `pg.ssl = true` meant "allow clients to connect either plaintext or via SSL",
  - Now it more strict: "only allow clients to connect via SSL".
  - This is technically a breaking change.

- The WAIT APPLIED GLOBALLY option now waits for all instances rather than just replicaset masters.

### Plugin API

- Plugin RPC requests will now be executed locally whenever possible. Previously
  the behavior was inverted - we preferred remote execution, which was counter
  productive.

- Plugin RPC context has new named field "call_was_local" which is set to `true`
  when the call is made locally (without network access). Note that in the
  opposite case "call_was_local" may be unset, so the absence of this fields
  should be interpreted as a non local call.

### ACL

- For all users with role `public` the privileges to `read` system tables `_pico_instance` and `_pico_peer_address` are now granted.

- Forbid the granting of DROP privileges on system tables.

### Type system

- Improved type checking now catches more errors earlier with clearer error messages.
  Valid queries should note no difference.

  Example with `SELECT 1 = false`:

  Old behavior:
  ```sql
  picodata> select 1 = false;
  ---
  - null
  - 'sbroad: failed to create tarantool: Tarantool(BoxError { code: 171, message: Some("Type
    mismatch: can not convert boolean(FALSE) to number"), error_type: Some("ClientError"),
    errno: None, file: Some("./src/box/sql/mem.c"), line: Some(2784), fields: {}, cause:
    None })'
  ...
  ```

  New behavior:
  ```sql
  picodata> select 1 = false;
  ---
  - null
  - 'sbroad: could not resolve operator overload for =(usigned, bool)'
  ...
  ```

  Some queries with parameters or subqueries that previously worked might
  now require explicit type casts. For instance, `select 1 + (select $1)`
  now leads to "could not resolve operator overload for +(unsigned, unknown)"
  error, that can be fixed with explicit type cast: `select 1 + (select $1)::int`

- Sbroad now infers parameter types from query context, allowing to
  prepare statements in pgproto without explicit type specification,
  which is a quite common case.

  For iproto nothing actually changes, because parameter types are
  inferred from the actual parameter values.

  For example, query `SELECT * FROM t WHERE a = $1` used to fail in
  pgproto with "could not determine datatype for parameter $1" error,
  if parameter type wasn't specified by the client. Now the
  parameter type is inferred from the context to the type of column `a`.

  In addition, parameter types can be inferred from the column types
  when inserting values. For instance, in `INSERT INTO t (int_col) VALUES ($1)`
  or `UPDATE t SET int_col = $1` query, parameter type will be inferred to
  the type of the column (int).

  Note that there are 2 methods to fix inference errors:
   1) Explicitly provide parameter type on protocol level.
   2) Explicitly provide parameter type by using CAST.

  Limitations:

   - `SELECT $1`
   Works in PostgreSQL, fails in sbroad, because there is no context
   for type inference. Such queries require parameter type defaulting rules.

   - `SELECT 1 UNION SELECT $1`
   Parameter type could be inferred from the left select statement,
   like PostgreSQL does, but this is not implemented yet.

- SQL type system supports parameter type defaulting to text, allowing
  to handle parameterized queries with context for parameter types
  inference. For instance, `SELECT $1` used to result in
  "could not infer data type of parameter $1" error.
  Now the parameter type will be defaulted to text, making the query valid.

- SQL now can coerce string literals to more suitable type according to
  the context where they are used. For instance, string literal will be
  automatically coerced to a datetime value when it's being inserted in a
  column of type datetime. If a string doesn't represent a valid value of
  the inferred type, the result will be a parsing error.

  Query examples:
   - `SELECT 1 + '1'` is the same as `SELECT 1 + 1`
   - `INSERT INTO t (datetime_col) VALUES ('2023-07-07T12:34:56Z')` is the
     same as `INSERT INTO t (datetime_col) VALUES ('2023-07-07T12:34:56Z'::datetime)`

### Observability
- Added picodata metrics in prometheus format to the `/metrics` endpoint. Metrics allow to monitor SQL, RPC, CAS, Raft, instance and governor states. List of metrics:
  - pico_governor_changes_total
  - pico_sql_query_total
  - pico_sql_query_errors_total
  - pico_sql_query_duration
  - pico_rpc_request_total
  - pico_rpc_request_errors_total
  - pico_rpc_request_duration
  - pico_cas_records_total
  - pico_cas_errors_total
  - pico_cas_ops_duration
  - pico_instance_state
  - pico_raft_applied_index
  - pico_raft_commit_index
  - pico_raft_term
  - pico_raft_state
  - pico_raft_leader_id

### Fixes
- Display correct value for "can_vote" property in webUI

- Disallow DDL creation operations in a heterogeneous cluster. A cluster is considered
  heterogeneous if any instance differs from another by major or minor version.

- Changed `picodata status` output format to more minimalistic and unix-stylished.

- Fixed panic when dropping system user pico_service.

- PostgreSQL protocol initialization now happens at the stage of instance becoming online,
  preventing possible problems in UX.

- User creation or altering in SQL with a password and LDAP authentication method has been forbidden.

- `.proc_before_online`'s PostgreSQL protocol initialization stage will be
  skipped if it was already initialized before, making this RPC idempotent.

- `--pg-listen` parameter is now checked at bootstrap (`postjoin`) stage, so
  it is not possible anymore to bind a busy port when instance is offline.

- Provide the client with a detailed error message when using LDAP for authentication and the LDAP server is unavailable.

- Fixed secondary indexes not working after raft log compaction.

- Fixed a bug where replication master switchover would sometimes fail.

- No longer dumps backtrace files by default. Logs error if dump failed.

- compare_and_swap in plugins now implicitly calls wait_index and validates term of the applied record
  to exclude situations when election caused different entry to become applied at expected index.
  With new behavior users of the API do not need to take that into account.

- Fixed an issue where an instance cannot join after we expelled another instance.

- `ALTER PLUGIN MIGRATE TO` command's timeout option is now handled more accurately.

- Fixed a bug where a timeout during `ALTER PLUGIN MIGRATE` command would make it
  impossible to run migrations on the current instance.

- Fixed a bug where _pico_service_route was incorrectly loaded into the topology cache.


### RPC API

- `.proc_before_online` is a successor to `.proc_enable_all_plugins` due to added
  step of initialization of a PostgreSQL protocol at it's call: see "deprecation".

### Deprecation

- `.proc_enable_all_plugins` will be deprecated in the next major release.
- `cluster_name` parameter from `.proc_expel` RPC call will be deprecated in the next major release.

### SQL
- SQL supports `TRUNCATE` operation.
- SQL supports `ALTER TABLE t ADD COLUMN` operation.
- SQL supports `ALTER TABLE old_table_name RENAME TO new_table_name` operation.
- SQL supports `ALTER TABLE t RENAME COLUMN old_column_name TO new_column_name` operation.
- SQL supports volatile scalar functions: `instance_uuid`.

### Configuration

- Minimal supported Rust version has been bumped from `1.76.0` to `1.85`.

- Allow to configure `boot_timeout` parameter per-instance in config file (7200 sec by default) for auto-shutdown.

## [25.1.2] - 2025-05-20

### Fixes

- vshard is bumped to 0.1.30. This fixes a bug lead to out of lua memory

- remove requirement for a delimiter in console when in lua mode

- `picodata status` output is tuned for better readability

- Fixed a bug where _pico_service_route was incorrectly loaded into the topology cache.

## [25.1.1] - 2025-02-21

### Configuration

- New alter system parameters - `sql_vdbe_opcode_max` and `sql_motion_row_max`.

- Default config name is `picodata.yaml`.

- The default names for replicaset and instance are now generated using the following patterns:
  - ReplicaSet Name: `{tier_name}_{replicaset_number_in_this_tier}`
  - Instance Name: `{tier_name}_{replicaset_number_in_tier}_{instance_number_in_replicaset}`

- New parameters for Vinyl configuration: `bloom_fpr`, `max_tuple_size`, `page_size`, `range_size`,
  `run_count_per_size`, `run_size_ratio`, `read_threads`, `write_threads` and `timeout`.

- New parameter for Memtx configuration: `max_tuple_size`.

- `plugin_dir` parameter is renamed to `share_dir` (--plugin-dir -> --share-dir,
  PICODATA_PLUGIN_DIR -> PICODATA_SHARE_DIR, config: instance.plugin_dir ->
  instance.share_dir)

- The following parameters has been moved from configuration file to `_pico_db_config` system table:
  - checkpoint_interval
  - checkpoint_count
  - max_concurrent_messages

- `max_heartbeat_period` removed from `_pico_db_config`

- CLI parameter `service_password_file` removed from arguments. To set a password for connecting to the cluster, create a file named `.picodata-cookie` in the instance's directory and store the password there.

- Major renaming of parameters from _pico_db_config:
 - `max_concurrent_messages` renamed to `iproto_net_msg_max`
 - `password_min_length` renamed to `auth_password_length_min`
 - `password_enforce_uppercase` renamed to `auth_password_enforce_uppercase`
 - `password_enforce_lowercase` renamed to `auth_password_enforce_lowercase`
 - `password_enforce_digits` renamed to `auth_password_enforce_digits`
 - `password_enforce_specialchars` renamed to `auth_password_enforce_specialchars`
 - `max_login_attempts` renamed to `auth_login_attempt_max`
 - `auto_offline_timeout` renamed to `governor_auto_offline_timeout`
 - `max_pg_statements` renamed to `pg_statement_max`
 - `max_pg_portals` renamed to `pg_portal_max`
 - `snapshot_chunk_max_size` renamed to `raft_snapshot_chunk_size_max`
 - `snapshot_read_view_close_timeout` renamed to `raft_snapshot_read_view_close_timeout`
 - `cluster_wal_max_size` renamed to `raft_wal_size_max`
 - `cluster_wal_max_count` renamed to `raft_wal_count_max`

- `listen`, `advertise` parameters are renamed to `iproto_listen`, `iproto_advertise`

- Added scopes to all parameters from `_pico_db_config`. There are two scopesright now - `tier`
and `global`. Parameters with scope `tier`
can be different on different tiers.
For example `ALTER SYSTEM SET parameter_with_scope_tier FOR ALL TIERS` or
`ALTER SYSTEM SET parameter_with_scope_tier FOR TIER default`.
Parameters with scope `global` are the same on each instance.

- `instance.shredding` moved to `cluster` section and is now defined at bootstrap only.

- Added box `sql_cache_size` to _pico_db_config under `sql_storage_cache_size_max` alias.

- Added `sql_storage_cache_count_max` to _pico_db_config.

### CLI

- `picodata expel` takes instance uuid instead of instance name.

- `picodata expel` now doesn't allow expelling Online instances and replicaset
  masters by default.
  New `--force` flag can be used to forcefully expel an Online instance which
  will shutdown once it finds out it got Expelled.

- String cells are now output without double quotes during SELECT.

- `picodata connect` and `picodata admin` return a non-zero exit code for file inputs with errors.

- `picodata --version` now provides verbose output, including the build type (static or dynamic) and the build configuration (release or debug)

- New command `picodata status` which prints all current members of the cluster and their status.

### Pgproto

- Support LDAP authentication method

### Compatibility

- Added unique index on column `uuid` for `_pico_instance` table. IDs
of `_pico_instance_raft_id` and `_pico_instance_replicaset_name` now equals
to 2 and 3.

- New special command `\set delimiter enter` to change the default delimiter to EOL (End Of Line). Introduced a new inner prompt prefix to indicate when input is waiting for a delimiter. EOF is now treated as a delimiter when reading files.

- New field `_pico_property.system_catalog_version` representing version of a system catalog.
  It may not be changed at every release, so this is not autoincrementing value.

- From now on, when joining a cluster, an instance's version must be the same as the cluster's version or one minor version higher. For example, if the cluster's version is 25.1, only instances with versions 25.1 or 25.2 can join.
  - In the `_pico_property` table, there is a new field called `cluster_version`, which shows the global version of the cluster.
  - In the `_pico_instance` table, there is a new field called `picodata_version` that displays the version of the executable running on the instance.
  - The global `cluster_version` is updated by the governor only when every instance in the cluster has been upgraded to the new minor version.

- System table `_pico_peer_address` has a new column `conncetion_type` that indicates the connection type of the peer. It can be `iproto` or `pgproto`.

- Global rename
  - Config File Changes:
    - `data_dir` renamed to `instance_dir`

  - Source Code Changes:
    - `data_dir` renamed to `instance_dir`

  - Environment Variable Changes:
    - `PICODATA_DATA_DIR` renamed to `PICODATA_INSTANCE_DIR`

- PgProto is now enabled by default and listens at `127.0.0.1:4327`.

- Prevented non-admin users with the DROP TABLE privilege from dropping system tables.

- SQL query parameters renamed:
  - `vdbe_max_steps` to `sql_vdbe_opcode_max`
  - `vtable_max_rows` to `sql_motion_row_max`

- `SCALAR` and `NUMBER` data types are not supported anymore.

### RPC API

- `.proc_expel` and `.proc_expel_redirect` takes instance uuid instead of instance name.

### Fixes

- It's no longer possible to execute DML queries for tables that are not operable
- Fixed panic on user/role creation when max user number was exceeded

- `picodata expel` used to finish before the instance got finally expelled.
  Now it will block until the instance is completely expelled, or the timeout
  is exceeded.

- Fixed a bug, where we would allow to create more than 2 versions of the same
  plugin (and panic when compiled in debug mode).

- `DROP PLUGIN` now leaves the plugin's data in the database if `WITH DATA`
  wasn't specified. Previously we would return an error instead.

### SQL

- SQL support `SUBSTRING` function
- SQL support window functions

## [24.6.1] - 2024-10-28

### Configuration

- New feature `tier` - a group of instances with own replication factor.
  Tiers can span multiple failure domains and a single cluster can have
  multiple tiers. Going forward it will be possible to specify which
  tier a table belongs to.

- Default authentication method changed from `CHAP-SHA1` to `MD5` both for user creation and in connect CLI.
  This change affects new user creation and all system users (except the `pico_service` user), as a command-line interface of `picodata connect` and `picodata expel`. Also, default schema version at cluster boot is now `1`, not `0` as it was previously.
  Connection via `Pgproto` no longer requires additional manual step to change the authentication method. However if you use `iproto` the admin will have to manually change the authentication type.

- Support human numbers to configure memtx.memory, vinyl.memory and vinyl.cache parameters.
  Supported suffixes: K, M, G, T, 1K = 1024
  (e.g picodata run --memtx-memory 10G)

- Add `cluster_wal_max_size` and `cluster_wal_max_count` alter system parameters
  which control the new auto-compaction feature.
  Whenever the total size of tuples in raft log system space exceeds `cluster_wal_max_size`
  or the number of tuples exceeds `cluster_wal_max_count` the log will be automatically compacted.

### Plugins

- New ability to write custom plugins for picodata. Plugins are supposed to be written in Rust
  using our official SDK crate: `picodata-plugin`. Plugins are compiled to shared objects which
  are loaded directly into picodata process. Plugins have in-process access to various picodata API's.
  Plugins do not use special sandboxing mechanisms for maximum performance. Thus require special care
  during coding. Make sure you do not install plugins from untrusted sources.
- Plugins are able to use dedicated RPC subsystem for communication inside the cluster.
- Plugins are able to provide migrations written in SQL to define objects they need for operation.
- Plugins are cluster aware, they're deployed on entire cluster. It is possible to specify particular
  `tier` for plugins to run on.
- Plugins are managed with SQL API, i e `CREATE PLUGIN` and such. For details consult with SQL reference.

### CLI

- New `picodata connect` and `picodata expel` argument `--timeout` for specifying
  the timeout for address resolving operation.

- Replace the use of `localhost` with `127.0.0.1` in `picodata run --listen` default
  value and everywhere across documentation and examples to reduce ambiguity.

### RPC API

- New rpc entrypoint: `.proc_get_vshard_config` which returns the vshard configuration of tier.

- Unused types of IPROTO requests have been forbidden for the sake of integrity.
  Here is the list (all start with "IPROTO_" prefix): INSERT, REPLACE,
  UPDATE, DELETE, CALL_16, UPSERT, NOP, PREPARE, BEGIN, COMMIT, ROLLBACK.
  In future verisons, SELECT will also be forbidden.

- New rpc endpoint: `.proc_replication_sync` which waits until replication on
  the instance progresses until the provided vclock value.

- Parameters `traceable` and `id` have been removed from `.proc_sql_dipstach`.

### Compatibility

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots

- Order of columns in `_pico_service_route` table has changed.

- Global rename
  - Config File Changes:
    - `cluster_id` renamed to `name`
    - `instance_id` renamed to `name`
    - `replicaset_id` renamed to `replicaset_name`

  - Source Code Changes:
    - `cluster_id` renamed to `cluster_name`
    - `instance_id` renamed to `instance_name`
    - `instance.instance_uuid` renamed to `instance.uuid`
    - `replicaset.replicaset_uuid` renamed to `replicaset.uuid`
    - `replicaset.replicaset_name` renamed to `replicaset.name`
    - `replicaset_id` renamed to `replicaset_name`
    - corresponding tables' columns and indexes changed accordingly

  - Environment Variable Changes:
    - `PICODATA_CLUSTER_ID` renamed to `PICODATA_CLUSTER_NAME`
    - `PICODATA_INSTANCE_ID` renamed to `PICODATA_INSTANCE_NAME`
    - `PICODATA_REPLICASET_ID` renamed to `PICODATA_REPLICASET_NAME`

- Default delimiter in `picodata connect` and `picodata admin` cli sessions is now `;`

- Paramters of `.proc_sql_dipstach` RPC have been changed.

### Lua API

- Update `pico.LUA_API_VERSION`: `4.0.0` -> `5.0.0`
- The following functions removed in favor of SQL commands and RPC API
  stored procedures:
* `pico.create_table` -> [CREATE TABLE]
* `pico.drop_table` -> [DROP TABLE]
* `pico.raft_read_index` -> [.proc_read_index]
* `pico.raft_wait_index` -> [.proc_wait_index]

[CREATE TABLE]: https://docs.picodata.io/picodata/devel/reference/sql/create_table/
[DROP TABLE]: https://docs.picodata.io/picodata/devel/reference/sql/drop_table/
[.proc_read_index]: https://docs.picodata.io/picodata/devel/architecture/rpc_api/#proc_read_index
[.proc_wait_index]: https://docs.picodata.io/picodata/devel/architecture/rpc_api/#proc_wait_index

### SQL

- SQL supports `LIKE` operator
- SQL supports `ILIKE` operator
- SQL supports `lower` and `upper` string functions
- Execute option `sql_vdbe_max_steps` was renamed to
`vdbe_max_steps`
- SQL supports `SELECT` statements without scans: `select 1`
- `CREATE TABLE`, `CREATE INDEX`, `CREATE PROCEDURE`, `CREATE USER` and `CREATE ROLE` support `IF NOT EXISTS` option
- `DROP TABLE`, `DROP INDEX`, `DROP PROCEDURE`, `DROP USER` and `DROP ROLE` support `IF EXISTS` option
- `CREATE TABLE`, `CREATE INDEX`, `CREATE PROCEDURE`, `DROP TABLE`, `DROP INDEX` and `DROP PROCEDURE`
  support WAIT APPLIED (GLOBALLY | LOCALLY) options, allowing users to wait for operations to be
  committed across all replicasets or only on the current one
- EXPLAIN estimates query buckets
- SQL supports `COALESCE` function
- `CREATE USER` no need to specify `PASSWORD` for LDAP authentification
- SQL supports `STRING_AGG` as an alias for `GROUP_CONCAT` aggregate function
- SQL support `LOCALTIMESTAMP` function
### Pgproto
- "vdbe_max_steps" and "vtable_max_rows" options are supported in connection
  string. These options allow to override the defalt values of the
  corresponding execution options used in sql (VDBE_MAX_STEPS and VTABLE_MAX_ROWS).

  For example, the following connection string sets both options to 42:
  postgres://postgres:Passw0rd@localhost:5432?options=vtable_max_rows%3D42,vdbe_max_steps%3D42

### Fixes

- Fixed bucket rebalancing for sharded tables
- Fixed panic when applying snapshot with the same index

## [24.5.1] - 2024-09-04

### SQL

- SQL now infers sharding key from primary key, when
  the former is not specified in `create table` clause
- SQL normalizes unquoted identifiers to lowercase instead of
  uppercase
- SQL supports `LIMIT` clause
- SQL supports `SUBSTR` function
- SQL supports postgres [cast notation]: `expr::type`
- SQL internally uses new protocol for cacheable requests,
which improves perfomance

### Pgproto

- pgproto supports tab-completion for tables names in psql:
  ```sql
  postgres=> select * from _pico_<TAB>
  _pico_index             _pico_plugin            _pico_privilege         _pico_routine           _pico_table
  _pico_instance          _pico_plugin_config     _pico_property          _pico_service           _pico_tier
  _pico_peer_address      _pico_plugin_migration  _pico_replicaset        _pico_service_route     _pico_user
  ```

- pgproto supports explicit parameter type declarations in SQL via casting.
  This is helpful for drivers that do not specify parameters types, such as
  pq and pgx drivers for Go. In such drivers, users need to explicitly cast all
  query parameters.

  If the driver doesn't specify the type and the parameter isn't cast, the query
  will fail. For instance, running `SELECT * FROM t WHERE id = $1` in pgx will
  return "could not determine data type of parameter $1" error. To resolve this,
  users must specify the expected type of the parameter:
  `SELECT * FROM t WHERE id = $1::INT`.

- Mutual TLS authentication for Pgproto.

    1. Set `instance.pg.ssl` configuration parameter to `true`
    1. Put PEM-encoded `ca.crt` file into instance's data directory along with `server.crt` and `server.key`.

  As a result pgproto server will only accept connection if client has presented a certificate
  which was signed by `ca.crt` or it's derivatives.

  If `ca.crt` is absent in instance's data directory, then client certificates are not requested and not validated.

### Configuration

- Set up password for admin with `PICODATA_ADMIN_PASSWORD` environment variable

- Multiline input is available in `picodata admin` and `picodata connect`

- Set delimiter for multiline input with `\set delimiter my-shiny-delimiter`

- Ability to change cluster properties via SQL `ALTER SYSTEM` command

### Fixes

- Fix error "Read access to space '_raft_state' is denied"
  when executing a DML query on global tables

- Fix error "Maximum number of login attempts exceeded" in picodata admin

### Compatibility

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots

- New index for the system table `_pico_replicaset` - `_pico_replicaset_uuid`

- Changed `weight` column type to DOUBLE in `_pico_replicaset`

- Option `picodata run --peer` now defaults to `--advertise` value.
  The previous was `localhost:3301`. This leads to the important behavior change.
  Running `picodata run --listen :3302` without implicit `--peer` specified
  now bootstraps a new cluster. The old behavior was to join `:3301` by default

- DdlAbort raft log entry now contains the error information.

- Add `promotion_vclock` column to `_pico_replicaset` table.

- Add `current_config_version` column to `_pico_replicaset` table.

- Add `target_config_version` column to `_pico_replicaset` table.

- `Replicated` is no longer a valid instance state.

### RPC API

- Removed stored procedure `.proc_replication_promote`.

- New rpc entrypoint: `.proc_get_config` which returns the effective
  picodata configuration

### Lua API

- Update `pico.LUA_API_VERSION`: `3.1.0` -> `4.0.0`
- The following functions removed in favor of SQL commands and RPC API
  stored procedures:
  * `pico.change_password` -> [ALTER USER]
  * `pico.create_role` -> [CREATE ROLE]
  * `pico.create_user` -> [CREATE USER]
  * `pico.drop_role` -> [DROP ROLE]
  * `pico.drop_user` -> [DROP USER]
  * `pico.grant_privilege` -> [GRANT]
  * `pico.raft_get_index` -> [.proc_get_index]
  * `pico.revoke_privilege` -> [REVOKE]

[ALTER USER]: https://docs.picodata.io/picodata/devel/reference/sql/alter_user/
[CREATE ROLE]: https://docs.picodata.io/picodata/devel/reference/sql/create_role/
[CREATE USER]: https://docs.picodata.io/picodata/devel/reference/sql/create_user/
[DROP ROLE]: https://docs.picodata.io/picodata/devel/reference/sql/drop_role/
[DROP USER]: https://docs.picodata.io/picodata/devel/reference/sql/drop_user/
[GRANT]: https://docs.picodata.io/picodata/devel/reference/sql/grant/
[REVOKE]: https://docs.picodata.io/picodata/devel/reference/sql/revoke/
[.proc_get_index]: https://docs.picodata.io/picodata/devel/architecture/rpc_api/#proc_get_index
[cast notation]: https://docs.picodata.io/picodata/devel/reference/sql/cast/

--------------------------------------------------------------------------------
## [24.4.1] - 2024-06-21

### Pgproto

- Allow connecting to the cluster using PostgreSQL protocol, see
  [Tutorial — Connecting — Pgproto]:

  ```
  picodata run --pg-listen localhost:5432
  psql

  CREATE TABLE ...
  INSERT ...
  SELECT ...
  ```

- The feature is currently in beta. It does NOT automatically imply
  complete compatibility with PostgreSQL's extensive features, SQL
  syntax, etc

[Tutorial — Connecting — Pgproto]:
  https://docs.picodata.io/picodata/24.4/tutorial/connecting/#pgproto

### SQL

- New commands [CREATE INDEX] and [DROP INDEX]
- Support `SELECT ... ORDER BY`
- Support `SELECT ... UNION ... SELECT ... UNION`
- Support common table expressions (CTE)
- Support [CASE][sql_case] expression
- New function [TRIM][sql_trim]
- New functions `TO_CHAR`, `TO_DATE`
- Allow `PRIMARY KEY` next to column declaration
- Support `SET ...` and `SET TRANSACTION ...` but they are ignored
- Support inferring not null constraint on primary key columns
- Support `INSERT`, `UPDATE`, `DELETE` in global tables

[CREATE INDEX]: https://docs.picodata.io/picodata/24.4/reference/sql/create_index/
[DROP INDEX]: https://docs.picodata.io/picodata/24.4/reference/sql/drop_index/
[sql_case]: https://docs.picodata.io/picodata/24.4/reference/sql/case/
[sql_trim]: https://docs.picodata.io/picodata/24.4/reference/sql/trim/

### Configuration

- Provide a new way of configuring instances via config file in a yaml
  format, see [Reference — Configuration file]. It extends the variety
  of previously available methods — environment variables and
  command-line arguments

- New option `picodata run --config` provides a path to the config file

- New option `picodata run -c` overrides single parameter using the same
  naming

- New command `picodata config default` generates contents of the
  config file with default parameter values

- New RPC API `.proc_get_config` returns the effective configuration

[Reference — Configuration file]:
  https://docs.picodata.io/picodata/24.4/reference/config/

### Compatibility

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots

- System table `_pico_table` format changed, the field `distribution`
  now is a map, a new field `description` was added (_string_)

- System table `_pico_tier` format changed, a new field `can_vote` was
  added (_boolean_)

- Rename all indexes adding a prefix containing the table name, e.g.
  `name` -> `_pico_table_name`

- System table `_pico_index` format changed, now `parts` are stored by
  field name instead of an index, other fields were rearranged
  significantly, see [Architecture — System tables]

- Rename RPC APIs related to SQL: dispatch_query -> proc_sql_dispatch;
  execute -> proc_sql_execute

[Architecture — System tables]:
  https://docs.picodata.io/picodata/24.4/architecture/system_tables/

--------------------------------------------------------------------------------
## [24.3.3] - 2024-07-03

- Fix invalid socket path error at startup
- Fix insufficient privileges for sbroad's temp tables breaks legit sql queries
- Finalize static analysis patches

--------------------------------------------------------------------------------
## [24.3.2] - 2024-06-10

- New HTTP endpoint `/metrics` exposes instance metrics in prometheus format

--------------------------------------------------------------------------------
## [24.2.4] - 2024-06-03

- Fix invalid socket path error at startup
- Fix insufficient privileges for sbroad's temp tables breaks legit sql queries
- Fix panic in case of reference used in sql query

--------------------------------------------------------------------------------
## [24.2.3] - 2024-05-28

- Fix `picodata admin` 100\% CPU usage when server closes the socket
- Fix `picodata connect` error after granting a role to the user
- Fix `ALTER USER alice WITH NOLOGIN`

--------------------------------------------------------------------------------
## [24.2.2] - 2024-04-03

- Fix panic after `CREATE USER alice; DROP ROLE alice;`

- Fix SQL chain of joins without sub-queries
  `SELECT * FROM ... JOIN ... JOIN ...`

- Fix SQL grammar support for `table.*`

- Refine audit log [events][audit_events] list: remove
 'new_database_created', add 'create_local_db', 'drop_local_db',
 'connect_local_db', 'recover_local_db', 'integrity_violation'

- Revise [picodata expel][cli_expel] command-line arguments and
  [tutorial][tutorial_expel]

[audit_events]: https://docs.picodata.io/picodata/devel/reference/audit_events/
[cli_expel]: https://docs.picodata.io/picodata/24.2/reference/cli/#expel
[tutorial_expel]: https://docs.picodata.io/picodata/24.2/tutorial/deploy/#expel

--------------------------------------------------------------------------------
## [24.2.1] - 2024-03-20

### SQL

- Introduce stored procedures:

  ```sql
  CREATE PROCEDURE my_proc(int, text)
  LANGUAGE SQL
  AS $$
    INSERT INTO my_table VALUES($1, $2)
  $$;

  CALL my_proc(42, 'the answer');

  SELECT * FROM my_table;
  ```

- The following new queries are supported:

  ```
  CREATE PROCEDURE
  DROP PROCEDURE
  CALL PROCEDURE
  ALTER PROCEDURE ... RENAME TO
  GRANT ... ON PROCEDURE
  REVOKE ... ON PROCEDURE

  ALTER USER ... RENAME TO
  ```

### Security

- All inter-instance communications now occur under `pico_service`
  builtin user. The user is secured with a password in a file provided
  in `picodata run --service-password-file` command-line option

- New requirements on password complexity — enforce uppercase,
  lowercase, digits, special symbols

### Implementation details

- Make RPC API the main communication interface, see [Architecture — RPC
  API]. Lua API is deprecated and will be removed soon

### Compatibility

- System table `_pico_role` was deleted

- System table `_pico_user` format changed, a new field `type` was added
  (_string_, `"user" | "role"`)

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots

[Architecture — RPC API]:
  https://docs.picodata.io/picodata/devel/architecture/rpc_api/

--------------------------------------------------------------------------------
## [24.1.1] - 2024-02-09

- Slightly change calendar versioning semantics, it's `YY.MINOR` now
  instead of `YY.0M`.

### CLI

- New `picodata admin` command connects to an instance via unix socket
  under the admin account, see [Tutorial — Connecting — Admin console].

- New `picodata connect` implementation provides a console interface to
  the distributed SQL, see [Tutorial — Connecting — SQL console].

- New option `picodata run --admin-sock` replaces `--console-sock` which
  is removed. The default value is `<data_dir>/admin.sock`.

- New option `picodata run --shredding` enables secure removing of data
  files (snap, xlog).

- New option `picodata run --log` configures the diagnotic log.

- New option `picodata run --memtx-memory` controls the amount of memory
  allocated for the database engine.

[Tutorial — Connecting — Admin console]:
  https://docs.picodata.io/picodata/24.1/tutorial/connecting/#admin_console

[Tutorial — Connecting — SQL console]:
  https://docs.picodata.io/picodata/24.1/tutorial/connecting/#sql_console

### SQL

- Global tables now can be used in the following queries:

  ```
  SELECT
  SELECT ... EXCEPT
  SELECT ... UNION ALL
  SELECT ... WHERE ... IN (SELECT ...)
  SELECT ... JOIN
  SELECT ... GROUP BY
  ```

- `ALTER USER ... WITH LOGIN` can now unblock a user, who was blocked due to exceeding login attempts.

### Fixes

- Revoke excess privileges from `guest`
- Fix panic after `ALTER USER "alice" WITH NOLOGIN`
- Repair `picodata connect --auth-type=ldap`
- Picodata instances will no longer ingore raft entries which failed to apply.
  Instead now the raft loop will keep retrying the operation forever, so that
  admin has an opportunity to fix the error manually. Raft entries should never
  fail to apply, so if this happens please report a bug to us.

### Compatibility

- System table `_pico_replicaset` now has a different format: the field `master_name`
  is replaced with 2 fields `current_master_name` and `target_master_name`.

- All `.proc_*` stored procedures changed their return values. An extra top level
  array of 1 element is removed.

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots.

--------------------------------------------------------------------------------
## [23.12.1] - 2023-12-21

### Fixes

- Correct `picodata -V`
- Web UI appeared to be broken in 23.12.0
- And `picodata connect --unix` too

--------------------------------------------------------------------------------
## [23.12.0] - 2023-12-08

### Features

- Clusterwide SQL is available via `\set language sql` in the
  interactive console with the support of global and sharded tables,
  see [Reference — SQL Queries]. The basic features are:

  ```
  # DDL
  CREATE TABLE ... USING memtx DISTRIBUTED GLOBALLY
  CREATE TABLE ... USING memtx/vinyl DISTRIBUTED BY
  DROP TABLE

  # ACL
  CREATE USER
  CREATE ROLE
  ALTER USER
  DROP USER
  DROP ROLE
  GRANT ... TO
  REVOKE ... FROM

  # DQL
  SELECT
  SELECT ... JOIN
  SELECT ... LEFT JOIN
  SELECT ... WHERE
  SELECT ... WHERE ... IN
  SELECT ... UNION ALL
  SELECT ... GROUP BY

  # DML
  INSERT
  UPDATE
  DELETE

  # other
  EXPLAIN
  ```

- Implement request authorization based on access control lists (ACL),
  see [Tutorial — Access Control].

- Implement security audit log, see [Tutorial — Audit log].

- Implement automatic failover of replicaset leaders,
  see [Architecture — Topology management].

- Introduce Web UI. It includes cluster status panel and replicaset
  list. Current status of Web UI is still beta.

[Reference — SQL Queries]: https://docs.picodata.io/picodata/reference/sql_queries/
[Tutorial — Access Control]: https://docs.picodata.io/picodata/tutorial/access_control/
[Tutorial — Audit log]: https://docs.picodata.io/picodata/tutorial/audit_log/
[Architecture — Topology management]: https://docs.picodata.io/picodata/architecture/topology_management/

### CLI

- Interactive console is disabled by default. Enable it implicitly with
  `picodata run -i`.

- Allow connecting interactive console over a unix socket `picodata run --console-sock`.
  Use `picodata connect --unix` to connect. Unlike connecting to a `--listen` address,
  console communication occurs in plain text and always operates under the admin account.

- New option `--password-file` for `picodata connect' allows supplying
  password in a plain-text file.

- Allow specifying `picodata connect [user@][host][:port]` format. It
  overrides the `--user` option.

- Enable the audit log with `picodata run --audit`.

- Allow connecting interactive console over a unix socket `picodata run --console-sock`.
  Use `picodata connect --unix` to connect. Unlike connecting to a `--listen` address,
  console communication occurs in plain text and always operates under the admin account.

- Block a user after 4 failed login attempts.

### Lua API

- Changes in terminology - all appearances of `space` changed to `table`
- Update `pico.LUA_API_VERSION`: `1.0.0` -> `3.1.0`
- New semantics of `pico.create_table()`. It's idempotent now.
- `pico.create_table()` has new optional parameter: `engine`.
  Note: global spaces can only have memtx engine.
- `pico.whoami()` and `pico.instance_info()` returns new field `tier`
- Add `pico.sql()`
- Add `pico.drop_table()`
- Add `pico.create_user()`, `pico.drop_user()`
- Add `pico.create_role()`, `pico.drop_role()`
- Add `pico.grant_privilege()`, `pico.revoke_privilege()`
- Add `pico.raft_term()`
- Add `pico.change_password()`
- Add `pico.wait_ddl_finalize()`
- Make `pico.cas` follow access control rules
- `pico.cas` now verifies dml operations before applying them
- Change `pico.raft_log()` arguments
- Make `opts.timeout` optional in most functions

### Compatibility

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots.

--------------------------------------------------------------------------------
## [23.06.0] - 2023-06-16

### Features

- Expose the Public Lua API `pico.*`. It's supplemented with a
  built-in reference manual, see `pico.help()`.

- _Compare and Swap_ (CaS) is an algorithm that allows to combine Raft
  operations with a predicate checking. It makes read-write access to
  global spaces serializable. See `pico.help('cas')`.

- _Clusterwide schema_ now allows to create global and sharded spaces.
  The content of global spaces is replicated to every instance in the
  cluster. In sharded spaces the chuncs of data (buckets) are
  distributed across different replicasets. See
  `pico.help('create_space')`.

- _Raft log compaction_ allows stripping old raft log entries in order
  to prevent its infinite growth. See `pico.help('raft_compact_log')`.

- Remove everything related to "migrations". They're superseeded with
  "clusterwide schema" mentioned above.

### CLI

- `picodata run --script` command-line argument sets a path to a Lua
  script executed at startup.

- `picodata run --http-listen` command-line argument sets the [HTTP
  server](https://github.com/tarantool/http) listening address. If no
  value is provided, the server won't be initialized.

- `picodata connect` CLI command provides interactive Lua console.

### Implementation details

- Picodata automatically demotes Raft voters that go offline and
  promotes a replacement. See docs/topology.md for more details.
  Replicaset leadership is switched too.

### Compatibility

- The current version is NOT compatible with prior releases. It cannot
  be started with the old snapshots.

--------------------------------------------------------------------------------
## [22.11.0] - 2022-11-22

### Features

- Brand new algorithm of cluster management based on the _"governor"_
  concept — a centralized actor that maintains cluster topology and
  performs instances configuration.

- Instance states are now called _"grades"_. This new term more clearly
  denotes how an instance is currently perceived by other instances (eg.
  how they are configured in its regard) rather than what it assumes
  about itself.

- Built-in _sharding_ configuration based on the `vshard` library. Once
  a replicaset is up to the given replication factor, Picodata will
  automatically re-balance data across replicasets.

- Clusterwide schema and data _migrations_ are introduced.

- Instances can now be _expelled_ in order to shrink the cluster.

### Compatibility

- The current version is NOT compatible with `22.07.0`. It cannot be
  started with the old snapshots.

--------------------------------------------------------------------------------
## [22.07.0] - 2022-07-08

### Basic functionality

- Command line interface for cluster deployment.
- Dynamic topology configuration, cluster scaling by launching more instances.
- Support for setting the replication factor for the whole cluster.
- Failure domains-aware replicasets composition.
- Two kinds of storages:
  - based on Raft consensus algorithm (clusterwide),
  - based on Tarantool master-master async replication.
- Graceful instance shutdown.
- Automatic Raft group management (voters provision, Raft leader failover).
- Dead instance rebootstrap without data loss.
- Automatic peers discovery during initial cluster configuration.
