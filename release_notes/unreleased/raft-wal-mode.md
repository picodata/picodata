## feat/replication

- Added the `raft_wal_mode` ALTER SYSTEM parameter, which controls whether the
  rest of the raft state is synced durably too. In the default `write` mode the
  raft log entries and the commit/apply indexes are written but not fsynced, so
  an acknowledgement does not guarantee the entry is on the disk; in the `sync`
  mode the transaction which persists the raft log entries is durable too, so
  an acknowledgement of an entry means it is on the disk ([!4160]).

----

A 26.1.7 cluster must upgrade straight to 26.2.2: the 26.2.1 binary aborts on
start on it, because it does not know the `raft_wal_mode` row which 26.1.7
seeds into `_pico_db_config`. The upgrade to 26.2.2 seeds the parameter's
default (`write`); a cluster which has configured `sync` on 26.1.7 comes out
with `write` after the upgrade, preserving the setting is a follow-up. A
cluster which never ran the 26.1.7 upgrade records the last block of its
binary's list and runs the blocks which follow that name: only the `26.2.2`
block for a cluster of 26.1.3-26.1.6 (their lists end with a block named
`26.2.1`, a quirk fixed in the 26.1.7 block), and the `26.2.1` block as
well for an earlier one (26.1.2 records `26.1.1`). The upgrade is a point of no return in the other direction as well:
once the `raft_wal_mode` row is seeded, an instance cannot be rolled back to
a 26.2.1 binary, it aborts on start on the unknown row the same way.
