## fix/sql

- A datetime outside the years -9999 to 9999 in a query result or a query
  parameter, including one passed by a plugin, e.g. from
  `to_date('10000-01-01', '%Y-%m-%d')`, no longer aborts the instance or fails
  with `Error decoding msgpack bytes`. Over pgproto, or if the query takes such
  a datetime as a parameter or moves it between query stages, e.g. with
  `DISTINCT` or `GROUP BY`, the query fails with `datetime is out of range:
  only years from -9999 to 9999 are supported, both in UTC and in its own time
  zone`. Otherwise the query returns the datetime as it is over iproto, in
  `pico.sql()` and in the admin console ([!4015]).
- `pico.sql()` and the admin console keep the time zone name of a datetime,
  e.g. `Europe/Moscow`, instead of only its offset, unless the query moves the
  datetime between query stages ([!4015]).
- `to_date` fails with `datetime is overflowed` instead of making a datetime
  outside the range tarantool supports, e.g. from
  `to_date('5879611-07-11 -1200', '%Y-%m-%d %z')`, which aborted the instance
  in `pico.sql()` and the admin console ([!4015]).
- A datetime query parameter with an offset outside -12:00..+14:00, e.g. from
  a plugin, fails with `datetime offset is out of range`. Inserting it crashed
  the instance on a datetime index or made the instance fail to restart
  ([!4015]).
- `CURRENT_DATE`, `CURRENT_TIMESTAMP` and `LOCALTIMESTAMP` give the time in
  UTC if the time zone of the instance has an offset outside -12:00..+14:00,
  e.g. with `TZ=XXX-15`. The value with such an offset failed with `Invalid
  MP_DATETIME MsgPack format`, and inserting it crashed the instance on a
  datetime index or made the instance fail to restart ([!4015]).
- A plugin gets the error instead of aborting the instance only after it is
  rebuilt with this version of `picodata-plugin`: a plugin built with an older
  one still aborts the instance when it reads such a datetime from a query
  result ([!4015]).
