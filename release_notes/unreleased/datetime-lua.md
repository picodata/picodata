## fix/lua

- `datetime.new()`, `datetime:set()`, `datetime.parse()` with a format or a
  time zone option, and the datetime arithmetic fail instead of making a
  datetime out of the supported range, in UTC or in its time zone, or one with
  an offset outside -12:00..+14:00, which a time zone name gives for its old
  local mean time, e.g. `America/Juneau` before 1867. Such an offset made the
  datetime unreadable from msgpack, and inserting it crashed the instance on a
  datetime index or made the instance fail to restart ([!4015]).
- A failed `datetime:set()` leaves the datetime unchanged ([!4015]).
- Adding days, weeks, months or years to a datetime before 1970 keeps its time
  of day, and `datetime:totable()` gives its hour, minute and second right:
  `1969-12-31T12:00Z` plus a day gave `1969-12-31T12:00Z`, and `totable()` gave
  hour -12 ([!4015]).
- `datetime.parse()` with a format takes a negative year with `%Y` as written:
  `-0100` gave 2000 and `-0201` gave -200 ([!4015]).
