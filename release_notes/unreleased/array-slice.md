## feat/sql

- Added array slicing `arr[lo:hi]`. Bounds are 1-based and inclusive, and both
  are optional: `arr[lo:]`, `arr[:hi]` and `arr[:]` are accepted. Out-of-range
  bounds are clamped to the array, an empty range yields an empty array, and a
  `NULL` array or an explicit `NULL` bound yields `NULL`. Elements of any type
  are kept as they are, maps included, and a value of type `any` can be sliced.
  Subscripts and slices apply left to right: `arr[1:2][3]` is `NULL`.
- Added slices of JSON arrays: `j[lo:hi]` of a `json` value is `json`. Bounds
  count from 0 as in a JSON subscript, a negative bound counts from the end,
  and both are inclusive and optional: `'[10, 20, 30]'::json[1:]` is
  `[20, 30]`. A slice of a JSON object or scalar yields `NULL`.
