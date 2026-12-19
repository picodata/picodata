## fix/cli

- `picodata plugin configure` now accepts a value with a single quote.
  It works with instances of all versions. An older CLI that sends a
  value with `''` to a new instance stores one quote. Upgrade the CLI
  before the instances.
