# Prueba de carga `carga-concurrente-spark` (100x)

- Inicio (UTC): 2026-12-18T07:35:19+00:00
- Fuente de eventos: CSV VIIRS_NOAA20_SP/2018-04-01_2018-04-05.csv
- Write concern: `w=majority, j=true, wtimeout=15000`
- Tasa objetivo: 138.0 eventos/s

| Métrica | Valor |
| --- | --- |
| Duración (s) | 60.25 |
| Eventos enviados (ids únicos) | 8,245 |
| Conteo final (`readConcern: majority`) | 8,245 |
| **Eventos perdidos** | **0** |
| **Duplicados** | **0** |
| Reintentos de lote | 0 |
| Throughput (eventos/s) | 136.9 |
| Latencia por lote p50 / p95 / p99 (ms) | 18.5 / 85.9 / 780.9 |
| Latencia máxima por lote (ms) | 880.0 |
| Documentos por shard | shard1RS: 4,128, shard2RS: 4,117 |
| Base temporal eliminada | sí |
