## feat/sql

- New statements `CREATE VIEW` and `DROP VIEW`. A view is a named query:
  a query that reads the view runs the query of the view as a subquery.
  The definitions of views are kept in the new system table
  `_pico_view`, which the catalog upgrade creates on an existing
  cluster.
