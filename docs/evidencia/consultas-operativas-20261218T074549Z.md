# Consultas operativas sobre `firms.events`

- Fecha (UTC): 20261218T074549Z
- Cuenta: `firms_ingest` (solo `find`, `insert`, `update`), vía `mongos`
- Repeticiones por consulta: 20 (más una de calentamiento)

| Consulta | Mediana (ms) | p95 (ms) | Plan en el router | Shards | Etapas en shard | Claves examinadas | Docs examinados | Devueltos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Detección por `_id` | 0.72 | 1.07 | `SINGLE_SHARD` | 1 | EXPRESS_IXSCAN | 1 | 1 | 1 |
| Últimas 100 detecciones de `VIIRS_NOAA21_NRT` | 2.98 | 3.38 | `SHARD_MERGE_SORT` | 2 | FETCH, IXSCAN, LIMIT, SHARDING_FILTER | 200 | 200 | 200 |
| Conteo de `VIIRS_NOAA21_NRT` en 24 h | 55.1 | 60.28 | `SHARD_MERGE` | 2 | COUNT, FETCH, IXSCAN, SHARDING_FILTER | 54,215 | 54,215 | 0 |
| Conteo nocturno de alta confianza (campos sin índice, contraste) | 3020.72 | 3350.34 | `SHARD_MERGE` | 2 | COLLSCAN, COUNT, SHARDING_FILTER | 0 | 7,856,820 | 0 |
