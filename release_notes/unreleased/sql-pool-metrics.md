## feat/metrics

- New metrics of the connection pool through which a router sends SQL
  requests to other instances, and a storage asks a router for a query plan,
  labeled with the instance name: `pico_sql_pool_requests_in_flight`, the
  requests sent or waiting for the connection, and
  `pico_sql_pool_reconnects_total`, how many times the pool tried to connect
  to the instance anew ([!3971]).
