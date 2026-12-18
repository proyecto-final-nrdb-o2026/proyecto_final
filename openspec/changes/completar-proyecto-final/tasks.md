# Tasks

> Orden de prioridad para la presentación: grupos 1 a 6 (procesamiento y análisis) primero, luego 7 y 8 (ingesta) y 9 (README de etapas 1 y 2). Cada grupo actualiza su propia sección del README.

## 1. Entorno con datos

- [x] 1.1 Decidir con el equipo la opción A (ejecutar en el equipo que tiene los volúmenes cargados) o la B (copiar los 32 CSV a `data/raw/firms/VIIRS_NOAA2{0,1}_SP/` en esta máquina). Verificar que `docker compose ps` muestra el clúster sano y que `firms.events` cuenta unos 7.9 millones de documentos desde `mongosh`.
- [x] 1.2 Solo en la opción B: ejecutar `bash scripts/prepare-env.sh`, `docker compose up -d`, `uv run python -m etl.load_history` y `docker compose run --rm spark-job`. Verificar que existe `versions/<v>/manifest/_SUCCESS` en MinIO con `mongo_rows` igual al conteo de Mongo.
- [x] 1.3 Anotar el identificador `<v>` de la versión limpia que se usará en el resto de tareas y verificar que contiene las particiones `2018-04`, `2023-03`…`2023-07` y `2026-12`.

## 2. Dependencias e imágenes

- [x] 2.1 Reorganizar `pyproject.toml` en dependencias base (`httpx`, `pymongo`, `python-dotenv`) y grupos `analysis` (`geopandas`, `shapely`, `pyogrio`, `matplotlib`, `pyarrow`, `boto3`, `pandas`) y `spark` (`pyspark`), con `default-groups`. Regenerar `uv.lock` y verificar que `uv sync --locked` funciona y que `uv run python -m unittest discover -s tests -v` sigue pasando.
- [x] 2.2 Crear `etl/firms_common.py` con la sesión S3A, la búsqueda de la última versión con `_SUCCESS` y la expresión `cell_id`. Mover allí la configuración que hoy está en `spark_job.py` sin cambiar su comportamiento. Verificar que `docker compose run --rm spark-job --output-prefix prueba-common` publica un manifiesto igual al de la versión base.
- [x] 2.3 Generalizar `docker/spark/Dockerfile`, `Dockerfile.dockerignore` y `submit.sh` para que copien los tres jobs, el módulo común y `etl/queries/*.sql`, y elijan el job por el primer argumento (`spark_job` por defecto). Agregar los servicios `spark-gold` y `spark-analytics` (perfil `etl`) a `docker-compose.yaml`. Verificar con `docker compose build spark-job` y `docker compose config`.

## 3. Referencia geográfica (etapa 4: dataset estático)

- [x] 3.1 Implementar `etl/build_reference.py`:
  - descarga en caché a `data/static/` de Natural Earth admin-0/admin-1 10m y RESOLVE 2017;
  - grilla de 0.1° por bandas;
  - `sjoin within`;
  - vecino más cercano solo para celdas costeras vecinas;
  - columnas del spec y `assignment`.

  Verificar que una ejecución informa el conteo de celdas, las celdas por continente y las celdas por `cercania`.
- [x] 3.2 Agregar `tests/test_reference.py` con la fórmula `cell_id` (caso 19.42, -99.13 → `1094*3600+808`, y bordes lat 90 y lon 180) y la asignación de puntos conocidos (CDMX → MEX, Ciudad de México; Kelowna → CAN, British Columbia). Verificar que pasa con `uv run python -m unittest`.
- [x] 3.3 Publicar `reference/grid_0p1/` y `reference/metadata.json` (fuentes, URL, licencias, fecha) en MinIO con `firms-spark`. Verificar desde la consola de MinIO o con boto3 que ambos existen y que una segunda ejecución con caché no descarga nada y da el mismo conteo.
- [x] 3.4 Documentar en el README (etapa 4, "Enriquecimiento"):
  - las fuentes, sus licencias y la resolución;
  - la fórmula de celda;
  - las limitaciones de frontera y costa;
  - el comando de construcción.

  Verificar que el comando documentado corre tal cual.

## 4. Capa gold (etapa 4: enriquecimiento y transformación)

- [x] 4.1 Implementar `etl/gold_job.py`:
  - lectura de `versions/<v>` (la última o `--source-version`);
  - semi-join de la referencia con los `cell_id` presentes y luego broadcast join;
  - `static_cells` desde SP;
  - columnas `frp_class`, `is_vegetation_fire`, `is_high_confidence`, `acq_week`, `local_solar_hour` y `region_label`;
  - escritura de `detections_enriched` particionada por `acq_month`.

  Verificar que `docker compose run --rm spark-gold` termina y que las filas enriquecidas son iguales a las de origen.
- [x] 4.2 Agregar al job las tablas `daily_cell_activity` y `daily_country_activity` y el manifiesto gold (versión de origen, filas por tabla, filas sin país, distribución de `frp_class`, excluidas por no ser de vegetación, `_SUCCESS`). Verificar que la suma de detecciones de `daily_cell_activity` es igual al conteo de `is_vegetation_fire = true`.
- [x] 4.3 Agregar `tests/test_gold_rules.py` (con `RUN_SPARK_TESTS=1`, en la imagen Spark) para los umbrales de `frp_class`, `is_vegetation_fire` por `type` y por `static_cells`, filas sin celda con `region_label` oceánico, y conservación de filas. Verificar que pasa con el comando de `docker compose run` documentado.
- [x] 4.4 Ejecutar el job sobre la versión `<v>` completa y registrar el manifiesto en `docs/evidencia/gold-<v>.json`. Verificar que existe `gold/<v>/manifest/_SUCCESS` y que la proporción de detecciones sin país es razonable (menos de 5%).
- [x] 4.5 Documentar en el README:
  - el diagrama de las capas (limpia → gold);
  - las reglas de negocio con sus umbrales y su justificación;
  - el esquema de las tres tablas gold;
  - las cifras del manifiesto;
  - el comando.

  Verificar que el diccionario de campos derivados incluye las nuevas columnas.

## 5. Consultas analíticas (etapa 5)

- [x] 5.1 Escribir `etl/queries/q1_ranking_paises.sql` y `q2_canada_2023.sql` según el spec (rangos, participación, rango previo; semanal por provincia, media móvil de 4 semanas, acumulado, semana pico).
- [x] 5.2 Escribir `etl/queries/q3_persistencia.sql` (gaps-and-islands por celda, top 25 y resumen por bioma), `q4_dia_noche_bioma.sql` (`percentile_approx` p50/p90/p99 y razón noche/día) y `q5_anomalias.sql` (z-score con ventana de 14 días previos y mínimo de 7 días de historia).
- [x] 5.3 Implementar `etl/analytics_job.py`: vistas sobre `gold/<v>`, ejecución de los cinco `.sql`, escritura en CSV y Parquet en `results/<v>/qN/` y log de filas y duración por consulta. Verificar que `docker compose run --rm spark-analytics` deja las cinco salidas en MinIO.
- [x] 5.4 Agregar `tests/test_queries.py` (con `RUN_SPARK_TESTS=1`) con datos sintéticos:
  - la racha 1, 2, 3, 5, 6 de Q3 da rachas de 3 y 2 días;
  - una sola semana pico por provincia en Q2;
  - con menos de 7 días de historia, Q5 no marca anomalía;
  - Q1 devuelve como máximo 10 países por mes.

  Verificar que pasa.

## 6. Gráficas, trazabilidad y hallazgos (etapa 5)

- [x] 6.1 Implementar `analysis/charts.py`: descarga `results/<v>/qN` a `docs/resultados/qN_*.csv` y genera al menos una PNG por consulta, además del mapa mundial de densidad de FRP, en `assets/charts/`. Todas con estilo común, unidades, fuente y la aclaración "detección ≠ incendio". Verificar que existen los 6 PNG o más y abrirlos para revisar que sean legibles.
- [x] 6.2 Implementar `analysis/traceability.py --event-id`, con una detección de Canadá 2023 tomada de la semana pico de Q2 por defecto. Debe producir `docs/trazabilidad.md` con las seis etapas (CSV, Mongo, limpia, enriquecida, agregado diario, resultado de consulta), tipos y cambios marcados. Verificar que se genera y que un id inexistente termina con error sin escribir el archivo.
- [x] 6.3 Redactar en el README la sección "Resultados y hallazgos". Para cada consulta: pregunta de negocio, fragmento SQL, gráfica, cifras reales de `docs/resultados/`, interpretación técnica e impacto. Agregar la tabla comparativa de trazabilidad, de evento crudo a información estratégica, y el mapa principal. Verificar que las cifras citadas coinciden con los CSV.

## 7. Ingesta resiliente (etapa 3)

- [x] 7.1 Crear `docker/ingest/Dockerfile` (`python:3.12-slim`, `uv sync --locked --no-default-groups`) y el servicio `ingest` (perfil `ingest`, `restart: unless-stopped`, `MONGO_HOST=mongo-router`, volumen `./data/raw/firms/actual`). Verificar que con `docker compose --profile ingest up -d ingest` el log muestra la conexión con `firms_ingest`, que tras `docker kill` el contenedor vuelve a arrancar solo y que el sondeo siguiente no duplica filas.
- [x] 7.2 Implementar `scripts/load_test.py` según D9:
  - base temporal fragmentada;
  - eventos reales;
  - modo `--rate-multiplier` y modo `--max`;
  - reintentos idempotentes;
  - conteo con `majority`;
  - borrado en `finally`;
  - reporte en `docs/evidencia/carga-<ts>.{json,md}` sin secretos.

  Verificar con ejecuciones a 100× durante 60 s y a `--max`: cero pérdidas y cero duplicados, y que la base temporal no queda creada.
- [x] 7.3 Implementar `scripts/chaos_test.sh` (carga en segundo plano, `docker stop` del primario de `shard1RS`, medición de la elección, nuevo arranque y verificación de `SECONDARY`, `trap` de restauración) que escriba `docs/evidencia/caos-<ts>.md`. Verificar que el reporte muestra cero pérdidas, el tiempo de elección y los reintentos.
- [x] 7.4 Ejecutar la prueba de cargas simultáneas: `load_test.py` a 100× mientras corre `spark-job --output-prefix carga-concurrente`. Verificar que el reporte compara throughput y p95 contra la ejecución base, con cero pérdidas.
- [x] 7.5 Implementar `scripts/operational_queries.py` (4 consultas de D10, 20 repeticiones, `explain executionStats`) que escriba `docs/evidencia/consultas-operativas-<ts>.md`. Verificar que la consulta por `_id` sale como `SINGLE_SHARD` con 1 clave examinada y menos de 50 ms.
- [x] 7.6 Documentar en el README (etapa 3):
  - un diagrama del flujo de ingesta (sondeo → upsert → write concern → shard);
  - el servicio con reinicio automático;
  - las cifras de carga, caos, cargas simultáneas y consultas operativas, con enlaces a `docs/evidencia/` y comandos.

  Verificar que cada cifra coincide con su reporte.

## 8. Verificación de los scripts de ingesta existentes

- [x] 8.1 Volver a ejecutar `docker compose run --rm --no-deps mongo-add-shards --verify-failover` y `uv run python -m unittest discover -s tests -v`, guardando la salida en `docs/evidencia/`. Verificar que ambos pasan después de los cambios de los grupos 2 y 7.

## 9. README: etapas 1 y 2 y forma final

- [x] 9.1 Reestructurar el README con una tabla de contenidos que siga el orden de la rúbrica y una sección de integrantes. Confirmar los nombres completos con el equipo y verificar que cada encabezado de etapa existe.
- [x] 9.2 Etapa 1: agregar encabezados propios para Resumen, Origen y autoría, Diccionario (incluidos `_id`, `source_product`, `source_kind`, `source_file`, `source_line`, `ingested_at`, `raw`, `acq_datetime_utc` y los campos gold y de referencia), Cuantitativas, Cualitativas, Texto no estructurado, Series temporales y Ética. Verificar contra el spec `documentacion-proyecto`.
- [x] 9.3 Etapa 2:
  - enlazar `assets/arquitectura_proyecto_final.jpeg` y actualizar el mermaid de punta a punta;
  - agregar la tabla CAP por componente (Mongo CP, MinIO y Spark con versiones inmutables) y explicar el trade-off entre escritura rápida y `w:majority`, con la cifra de holgura medida;
  - agregar la tabla de cuentas y permisos (Mongo y MinIO) y las limitaciones de seguridad (sin TLS, solo localhost).

  Verificar que el mermaid se renderiza en GitHub.
- [x] 9.4 Corregir la codificación (`anal?tica`, `Despu?s`), quitar el lenguaje de borrador ("alcance preliminar", "Plan de implementación", "acordar el enriquecimiento") y reubicar las cifras históricas del 2 y 16 de diciembre en su etapa. Verificar con `grep -nP '\w\?\w|preliminar|acordar el enriquecimiento' README.md` que no hay coincidencias.

## 10. Integración final

- [x] 10.1 Desde un estado limpio, en el equipo de la opción elegida, ejecutar la secuencia completa: `build_reference` → `spark-gold` → `spark-analytics` → `charts` → `traceability`. Verificar que todos los artefactos referenciados por el README existen y que los enlaces relativos funcionan.
- [x] 10.2 Verificar que no se versionan secretos ni datos: `git status` sin `.env` ni `data/`, y `grep -rn "MAP_KEY=\|PASSWORD=" docs/` sin valores reales.
- [x] 10.3 Ejecutar `openspec validate completar-proyecto-final` y revisar que cada requisito de los cinco specs tiene evidencia en el repositorio.

## Workflow follow-up

- Planear la presentación (diapositivas, guion y demo en vivo) a partir de `assets/charts/`, `docs/trazabilidad.md` y `docs/evidencia/`.
- Archivar el cambio después de la presentación con `openspec archive completar-proyecto-final`.
