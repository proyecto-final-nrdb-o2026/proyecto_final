# Proposal

## Why

La presentación final es el 18 de diciembre de 2026. El pipeline FIRMS → MongoDB → Spark → Parquet en MinIO funciona, pero la rúbrica todavía no se cumple en varios puntos:

- La etapa 4 no enriquece con datos estáticos y no tiene una capa de negocio.
- La etapa 5 está vacía: no hay consultas, trazabilidad ni hallazgos.
- En las etapas 1 a 3 faltan evidencias reproducibles, un consumidor que se recupere solo y secciones del README que la rúbrica pide de forma explícita.

Este cambio completa las cinco etapas para que el repositorio (40%) y el README (30%) queden listos para evaluarse y den el material de la presentación (30%).

## What Changes

- **Etapa 1, README:** agregar una sección por pregunta de la rúbrica (Resumen, Origen, Diccionario, Cuantitativas, Cualitativas, Texto no estructurado, Series temporales, Ética). Completar el diccionario con los campos que agrega el pipeline. Corregir la codificación rota y quitar el tono de borrador.
- **Etapa 2, infraestructura:**
  - Enlazar el diagrama de arquitectura y actualizar el mermaid con las capas de enriquecimiento, gold y resultados.
  - Escribir una justificación CAP por componente y explicar el trade-off entre escritura rápida y `w:majority`.
  - Documentar el modelo de seguridad completo, incluida la falta de TLS como limitación del entorno local.
- **Etapa 3, ingesta:**
  - Nuevo servicio `ingest` en Compose con reinicio automático.
  - Script de prueba de carga reproducible: reproduce filas reales de FIRMS a un múltiplo del caudal real y verifica que no haya pérdida ni duplicados.
  - Script de prueba de caos: detiene un nodo primario durante la carga y verifica la recuperación automática.
  - Consultas operativas con su latencia medida.
  - Evidencias versionadas en `docs/evidencia/`.
- **Etapa 4, procesamiento:**
  - Tabla de referencia geográfica estática: grilla de 0.1° con país, continente, estado o provincia y bioma (Natural Earth y RESOLVE Ecoregions 2017), publicada en MinIO.
  - Job Spark de enriquecimiento y capa gold: detecciones enriquecidas con reglas de negocio y tablas agregadas por celda, día y país.
  - Pruebas de las reglas en Spark.
- **Etapa 5, análisis:**
  - Job Spark con cinco consultas analíticas complejas que escriben sus resultados en MinIO y localmente.
  - Gráficas en PNG.
  - Reporte de trazabilidad de una detección concreta, desde la fila CSV cruda hasta el resultado estratégico.
  - Sección de hallazgos en el README con su impacto.
- **Fuera de alcance:**
  - Diapositivas y guion de la presentación. Se planean en un paso posterior a partir de las gráficas y evidencias de este cambio.
  - Cargar más rangos históricos de FIRMS.
  - TLS en MongoDB y MinIO.
  - El mapa interactivo.

## Capabilities

### New Capabilities
- `ingesta-resiliente`: el consumidor se recupera solo y existen pruebas reproducibles de caudal, failover y consultas operativas sobre MongoDB.
- `referencia-geografica`: construcción y publicación del dataset estático de grilla geográfica (país, estado o provincia, bioma) para enriquecer.
- `capa-gold-analitica`: enriquecimiento de las detecciones limpias y tablas agregadas con lógica de negocio en Parquet.
- `consultas-analiticas`: las cinco consultas analíticas, sus resultados, gráficas y el reporte de trazabilidad del dato.
- `documentacion-proyecto`: contenido obligatorio del README según la rúbrica (stream, arquitectura, CAP, seguridad, pruebas, hallazgos).

### Modified Capabilities
<!-- No hay specs previas en openspec/specs/. -->

## Impact

- **Código nuevo:**
  - `etl/build_reference.py`
  - `etl/gold_job.py`
  - `etl/analytics_job.py`
  - `analysis/charts.py`
  - `analysis/traceability.py`
  - `scripts/load_test.py`
  - `scripts/chaos_test.sh`
  - `scripts/operational_queries.py`
- **Código modificado:**
  - `docker-compose.yaml`: servicios `ingest`, `spark-gold` y `spark-analytics`.
  - `docker/spark/Dockerfile`, `Dockerfile.dockerignore` y `submit.sh`, para que acepten varios jobs.
  - Nuevo `docker/ingest/Dockerfile`.
- **Dependencias nuevas en el host:** `geopandas`, `shapely`, `pyogrio` y `matplotlib` en `pyproject.toml`/`uv.lock`.
- **Datos:**
  - MinIO recibe los prefijos `reference/`, `gold/<versión>/` y `results/<versión>/`.
  - MongoDB recibe bases temporales (`firms_loadtest_*`) que se borran al terminar cada prueba.
- **Documentación:** se reescribe `README.md`. Se agregan `docs/evidencia/` y `assets/charts/`.
- **Datos analizados:** solo lo ya cargado: NOAA-20 SP de abril de 2018, NOAA-21 SP de marzo a julio de 2023 y NRT de diciembre de 2026, unos 7.9 millones de detecciones.
