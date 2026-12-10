## fix/plugin

- Fixed an instance abort when a plugin called the CAS API under a user
  with no access to the internal `_raft_*` system spaces: the plugin CAS
  route did not elevate to admin, so the raft index read failed with
  AccessDenied and the error was unwrapped into a panic ([!4108]). The
  route now elevates to admin, like `pico.cas` and `pico.batch_cas` do.
- The CAS entry points elevate with a fiber-local user switch instead of
  a session-wide one: while a CAS or DDL request of a connection is in
  progress, other requests of the same connection no longer run with the
  elevated credentials ([!4108]).
