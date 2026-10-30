## feat/sql

- New statements `CREATE VIEW` and `DROP VIEW`. A view is a named query:
  a query that reads the view runs the query of the view as a subquery.
  The definitions of views are kept in the new system table
  `_pico_view`, which the catalog upgrade creates on an existing
  cluster.
- Tab completion in psql does not work until the catalog upgrade creates
  `_pico_view`: the query that psql sends reads the table, and the missing
  table stops completion for all names.
