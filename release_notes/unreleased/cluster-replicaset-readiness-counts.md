## feat/webui

- `GET /api/v1/cluster` now reports counts by replicaset state in
  `replicasetsState`, with `ready`, `notReady`, `expelled`, and
  `toBeExpelled` fields. The four counts sum to `replicasetsCount`.
