## fix/sql

- `to_date` with a strptime format takes a negative year as written: years
  -100 to -199 gave 1901 to 2000, e.g. `to_date('-0100-06-01', '%Y-%m-%d')`
  gave `2000-06-01`, and a negative year ending in `01` lost a year, e.g.
  `-0201` gave `-200` ([!4015]).
