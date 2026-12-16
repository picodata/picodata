## perf/sql

- The router sends the requests of a distributed SQL query from Rust
  instead of Lua and the vshard router ([!3971]).
- SQL requests go through a connection pool of their own: a router opens one
  more iproto connection to each instance it sends SQL to, on the first such
  request, as `pico_service` and with the iproto TLS settings of the cluster
  ([!3971]).
- A query with `read_preference = leader`, and any DML, goes to the master
  named in `_pico_replicaset.current_master_name`, not to the master the
  vshard router knows. If that master is going Offline or is expelled, the
  query fails at once with `master <name> of replicaset <name> is going
  offline or is expelled`, as it did without a master in the vshard config.
  A query that waits for the connection to its master fails with the same
  error once the master is marked Offline, and with `instance with raft id
  <id> is no longer the master of replicaset <name>, the request is not sent`
  once the replicaset gets another master. A query that waits for a replica
  fails with `instance <name> is going offline or is expelled` once the
  replica is marked Offline ([!3971]).
- A query with `read_preference = any` goes to a replica only if the vshard
  router has connected to it and finds it healthy, and goes to the master at
  once otherwise. Before, the router waited for all the replicas of the
  replicaset to connect. A query with `read_preference = replica` waits for
  such a replica until its timeout ([!3971]).
- An error of a part of a query now reads
  `failed to execute SQL request on replicaset <uuid>: <error>`, or
  `failed to add bucket reference on replicaset <uuid>: <error>` for the refs
  of a two-step query, instead of `Error on replicaset <uuid>: <error>`. That
  holds for any error of the request: a failed connection, whose text now comes
  from the Rust client, a timeout, and an error raised by the storage, e.g.
  `retry is required: ...` or a failed bucket reference. The query fails as
  soon as one replicaset fails, without waiting for the others.
  A part of the query that still waits for the connection to its instance,
  e.g. a restarting one, is then never sent, so no part of a DML starts after
  the client has got the error ([!3971]).
