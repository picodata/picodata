## fix/network

- An instance checks that the peer it connects to is the instance it means:
  the UUID in the greeting of the peer must match `_pico_instance`. This holds
  for every connection between instances: Raft, plugin RPC and SQL. The
  connection to another instance, e.g. one that has got the address of an
  expelled instance, is not established, and the request fails as after any
  failed connection attempt; an SQL request tries to connect again until its
  deadline ([!3971]).
- The TLS and iproto handshakes of such a connection, authentication included,
  must complete within its connect timeout of 3 s, as the TCP connect did.
  Before, they ran under the timeout of the first request ([!3971]).
