## fix/config

- Fixed a tier's configured `wal_mode` not being applied to `box.cfg` on a
  clean deployment: `_pico_db_config` and `pico.config()` reported the
  configured mode (e.g. `fsync`) while Tarantool started with `write`
  ([!3650]).
