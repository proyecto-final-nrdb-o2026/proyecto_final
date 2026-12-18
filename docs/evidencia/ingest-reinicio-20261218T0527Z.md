# Reinicio automático del consumidor (servicio `ingest`)

- Fecha (UTC): 2026-12-18 05:26–05:29
- Servicio: `docker compose --profile ingest up -d ingest` con `restart: unless-stopped`, cuenta `firms_ingest`.

| Paso | Observación |
| --- | --- |
| Primer sondeo (05:27:13Z) | Ventana hoy + ayer UTC: 67,400 NOAA-20 + 62,560 NOAA-21 = **129,960 insertadas** |
| Falla inducida (05:27:30Z aprox.) | `kill -9` al proceso del contenedor desde el host (simula una caída, no un paro manual) |
| Reacción de Docker | `RestartCount` 0 → **1**, estado `running` sin intervención |
| Reconexión (05:27:48Z) | Conexión verificada a `mongo-router:27017/firms.events` |
| Sondeos tras reinicio (05:28:03Z, 05:28:54Z) | **0 nuevas** en ambos: la ventana se reprocesó con upserts y no se duplicó ninguna fila |
| Documentos en `firms.events` al terminar | 129960 |
