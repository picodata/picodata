## perf/sql

- The router sends the requests of a distributed SQL query from Rust
  instead of Lua and the vshard router ([!3971]).
- SQL requests go through a connection pool of their own: a router opens one
  more iproto connection to each instance it sends SQL to, on the first such
  request, as `pico_service` and with the iproto TLS settings of the cluster
  ([!3971]).
- A query with `read_preference = leader`, and any DML, goes to the master
  named in `_pico_replicaset.current_master_name`, not to the master the
  vshard router knows ([!3971]).
- A query with `read_preference = any` goes to a replica only if the vshard
  router has connected to it and finds it healthy, and goes to the master at
  once otherwise. Before, the router waited for all the replicas of the
  replicaset to connect. A query with `read_preference = replica` waits for
  such a replica until its timeout ([!3971]).
- A failed connection to an instance now fails the query with
  `failed to execute SQL request on replicaset <uuid>: <error>`, or with
  `failed to add bucket reference on replicaset <uuid>: <error>` for the refs
  of a two-step query, instead of `Error on replicaset <uuid>: <error>`. The
  query fails as soon as one replicaset fails, without waiting for the others
  ([!3971]).
