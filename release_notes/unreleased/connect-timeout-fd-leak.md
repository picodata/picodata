## fix/cluster

- Fixed a leak of file descriptors while another instance is unreachable, e.g.
  its host is down. Every attempt to connect to it that timed out left a socket
  open, and in the end the instance failed with `Too many open files`
  ([!4164]).
