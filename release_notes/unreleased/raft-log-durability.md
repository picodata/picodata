## feat/replication

- Topology changes, the raft term, the vote and the raft snapshots are now
  synced to disk durably: a topology change committed just before an abrupt
  shutdown of a quorum (for example, an `expel` or a membership change) can no
  longer be lost or reverted, and a node no longer risks granting the same vote
  twice after a crash ([!4160]).
