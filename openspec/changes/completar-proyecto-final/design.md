# Design

## Context

El pipeline actual (ver `proposal.md` → Why) es:

- `etl/actual.py` y `etl/load_history.py` hacen upsert idempotente en `firms.events`, sobre un clúster de 2 shards × 3 réplicas detrás de `mongos`.
- `etl/spark_job.py` limpia los datos y publica `versions/<v>/{detections,rejected,manifest}` en MinIO.

Restricciones que condicionan el diseño:

- **Plazo:** la presentación es mañana. Se prioriza lo que mueve la calificación (etapas 4 y 5 y el README) y se evita tocar lo que ya funciona (esquema de Mongo, `_id`, `spark_job.py`).
- **Datos:** el clon de esta máquina no tiene `data/`, `.env` ni volúmenes de Docker. Los 7.9 millones de documentos y los 32 CSV históricos están en el equipo donde se hizo la carga del 16 de diciembre de 2026.
- **Recursos:** host de 12 núcleos y 15 GB. El worker de Spark tiene 2 núcleos y 1 GB y `spark.cores.max=2`.
- **Permisos:**
  - `firms_spark` puede leer y escribir en el bucket `firms-analytics`.
  - `firms_ingest` solo tiene `find`, `insert` y `update` sobre `firms.events`.
  - Cualquier base temporal requiere la cuenta root.

## Goals / Non-Goals

**Goals:**
- Agregar capas nuevas (referencia, gold, results) **a continuación** de la versión limpia existente, sin reescribir la ingesta ni el job de limpieza.
- Que todo se pueda ejecutar con `docker compose run` o `uv run` y deje evidencia versionada.
- Que el README apunte a artefactos reales del repositorio: CSV de resultados, PNG y reportes de evidencia.

**Non-Goals:**
- Orquestación (Airflow o cron) de los jobs Spark: siguen ejecutándose bajo demanda.
- Spark Structured Streaming. Las tablas gold se recalculan por versión completa.
- Índices geoespaciales en MongoDB ni consultas geo en la capa operativa.
- Cambiar el write concern o la clave de shard.

## Decisions

### D1. Enriquecimiento por grilla precalculada en vez de point-in-polygon en Spark
Se precalcula en el host, con geopandas, una tabla `cell_id → país / continente / admin1 / bioma / ecorregión` para celdas de 0.1°. Spark hace un **equi-join por `cell_id`**.

- *Alternativa:* Apache Sedona en Spark. Agrega jars, configuración del serializador Kryo y riesgo de incompatibilidad con Spark 4.1. Además, 7.9 millones de pruebas de punto en polígono con 1 GB de memoria es lento.
- *Alternativa:* un UDF de shapely en Python. Serializa geometrías a cada executor y es muy lento.
- *Costo:* en fronteras, una detección a menos de unos 5 km de la frontera puede quedar asignada al país vecino. Se documenta como limitación. Es irrelevante para los rankings agregados.
- *Resolución:* 0.1° (unos 11 km). Se descartó 0.25° porque mezcla más países en las fronteras y es demasiado gruesa para medir la persistencia de focos (Q3).

**Construcción eficiente (`etl/build_reference.py`):**
1. Generar los centros de la grilla mundial (6.48 millones de puntos) en bloques por banda de latitud para acotar la memoria.
2. `sjoin` (predicado `within`) contra admin-0 → celdas terrestres, unos 2 millones.
3. Para las celdas sin país, buscar el país más cercano solo en las que son **vecinas de una celda terrestre**, con `sjoin_nearest(max_distance=0.1)`. Así se evita calcular el vecino más cercano para 4 millones de puntos oceánicos.
4. `sjoin` de las celdas resultantes contra admin-1 y contra ecorregiones RESOLVE, con vecino más cercano como respaldo para las que queden sin asignar.
5. Escribir Parquet localmente en `data/reference/grid_0p1.parquet` (ignorado por Git) y subirlo con boto3 usando `firms-spark` a `reference/grid_0p1/`, junto con `reference/metadata.json`.

Fuentes:
- Natural Earth `ne_10m_admin_0_countries` y `ne_10m_admin_1_states_provinces`, desde naciscdn.org, de dominio público.
- RESOLVE Ecoregions 2017, desde `storage.googleapis.com/teow2016/Ecoregions2017.zip`, con licencia CC-BY 4.0.

Las descargas se guardan en `data/static/`.

### D2. Tres jobs Spark en una sola imagen
`docker/spark/Dockerfile` copia `spark_job.py`, `gold_job.py`, `analytics_job.py` y un módulo compartido `firms_common.py` con:

- la sesión con S3A configurado;
- la búsqueda de la última versión con `_SUCCESS` mediante la API Hadoop FileSystem (`spark._jvm`);
- la expresión `cell_id`.

`submit.sh` recibe el nombre del job como primer argumento, `spark_job` por defecto para mantener la compatibilidad. Compose define `spark-gold` y `spark-analytics` con el perfil `etl`, reutilizando la imagen. El paquete de Mongo solo lo necesita `spark_job`, pero se mantiene para todos para simplificar.

- *Alternativa:* integrar el enriquecimiento dentro de `spark_job.py`. Se descartó porque obliga a releer Mongo cada vez que se ajusta una regla de negocio, cuando un job gold sobre Parquet tarda minutos.

### D3. Versionado heredado
`gold/<v>/` y `results/<v>/` reutilizan el identificador `<v>` de la versión limpia de origen. Así la trazabilidad es inmediata: con una sola versión se pueden seguir todas las capas. La escritura usa `errorifexists`, igual que en `spark_job.py`, y el manifiesto con `_SUCCESS` se escribe al final.

### D4. Regla de fuente no vegetal para NRT
El histórico SP trae `type` y NRT no. En el job gold se calcula `static_cells` como `cell_id` donde más del 50% de las detecciones SP tienen `type ∈ {1, 2, 3}`, y se aplica a las filas con `type` nulo.

- *Alternativa descartada:* un umbral de persistencia sobre los datos NRT. El rango NRT es de unos pocos días, así que cualquier incendio de varios días se marcaría como fuente fija.

### D5. Consultas en Spark SQL con funciones de ventana
`analytics_job.py` registra vistas temporales sobre `gold/<v>/` y ejecuta cinco consultas SQL guardadas como archivos `.sql` en `etl/queries/q1_*.sql … q5_*.sql`. Así el README puede citarlas y la presentación puede mostrarlas. Técnicas por consulta:

| Consulta | Técnica principal |
|---|---|
| Q1 | `RANK()` por mes, `SUM() OVER` para la participación, `LAG()` sobre el rango |
| Q2 | Agregado semanal, `AVG() OVER (ROWS 3 PRECEDING)`, `SUM() OVER` acumulado, `ROW_NUMBER()` para el pico |
| Q3 | Gaps-and-islands: `acq_date - ROW_NUMBER()` sobre fechas distintas por celda |
| Q4 | `percentile_approx(frp, array(0.5, 0.9, 0.99))` por bioma y `daynight`, con pivot |
| Q5 | `AVG` y `STDDEV` sobre `ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING` por país, y `COUNT` para la historia mínima |

Cada resultado se escribe con `coalesce(1)` en CSV con encabezado y en Parquet en `results/<v>/qN/`.

### D6. Resultados y gráficas en el host
`analysis/charts.py` (con `uv run`) descarga `results/<v>/qN/*.csv` con boto3 a `docs/resultados/` y genera los PNG con matplotlib en `assets/charts/`. Además de una gráfica por consulta, genera una **gráfica principal**: mapa mundial de densidad de FRP por celda desde `daily_cell_activity`, con los contornos de Natural Earth ya descargados.

- *Alternativa:* escribir los CSV desde el driver de Spark a un volumen montado. Se descartó porque el contenedor corre con un UID distinto (185) al del host, lo que provoca fallos de permisos.

Estilo: una paleta coherente para todas las gráficas, fuente y aclaración "detección ≠ incendio" en el pie, y 150 dpi para proyectar.

### D7. Trazabilidad en el host
`analysis/traceability.py --event-id <id>` (por defecto una detección de Canadá 2023 elegida al ejecutar Q2):

1. Lee el documento con `firms_spark` vía `mongos` (`localhost:27017`).
2. Si existe el CSV en `data/raw/firms/<producto>/`, toma la línea `source_line` del archivo `source_file`. Si no existe, usa el subdocumento `raw`.
3. Lee las filas Parquet de `versions/`, `gold/detections_enriched` y `gold/daily_cell_activity` con `pyarrow.dataset` sobre S3 de MinIO, filtrando por la partición `acq_month` y por la clave.
4. Busca la celda o la provincia en los CSV de `docs/resultados/`.

Escribe `docs/trazabilidad.md` con una tabla por etapa: campo, valor y tipo, con los cambios marcados.

### D8. Servicio de ingesta en Compose
Se crea `docker/ingest/Dockerfile` a partir de `python:3.12-slim` con `uv` y se ejecuta `uv sync --locked --no-default-groups`. Esto instala solo las dependencias base (`httpx`, `pymongo`, `python-dotenv`). Para ello, `pyproject.toml` pasa a usar **grupos de dependencias** de uv:

- `analysis`: `geopandas`, `shapely`, `pyogrio`, `matplotlib`, `pyarrow`, `boto3`, `pandas`.
- `spark`: `pyspark`.

Ambos van en `default-groups`, así que `uv sync` en el host sigue instalando todo.

El servicio `ingest` tiene esta configuración:
- `restart: unless-stopped`;
- `MONGO_HOST=mongo-router` y `MAP_KEY` desde `.env`;
- el volumen `./data/raw/firms/actual` para el CSV de auditoría;
- `depends_on: mongo-add-shards` con `service_completed_successfully`.

El código de `actual.py` no cambia: ya termina con código 1 si Mongo no responde y `load_dotenv` no sobrescribe variables existentes. Va en un perfil `ingest` para no exigir `MAP_KEY` al levantar la infraestructura.

### D9. Prueba de carga y prueba de caos
`scripts/load_test.py` corre en el host:

1. Se conecta a `mongos` con root y crea `firms_loadtest_<ts>`, fragmentada por `_id` con un split en el punto medio, igual que `configure-firms.js`.
2. Genera eventos a partir de un CSV real si existe y, si no, desde una muestra de `firms.events` leída con `firms_spark`. Asigna `_id` = SHA-256 de la fila más un número de secuencia, para que los ids sean únicos y queden repartidos uniformemente.
3. Escribe con `bulk_write` sin orden, `w: majority` y `j: true`, a la tasa `--rate-multiplier × 1.38` eventos/s o sin límite (`--max`).
4. Ante `AutoReconnect`, `NotPrimaryError` o `WTimeoutError`, reintenta el lote completo con backoff hasta 60 segundos. Es seguro porque los upserts usan `$setOnInsert`.
5. Al final cuenta con `readConcern: majority`, compara contra los ids únicos enviados y borra la base en un `finally`.

El reporte JSON y Markdown va a `docs/evidencia/carga-<ts>.{json,md}` con throughput, p50/p95/p99 por lote, reintentos y pérdidas.

`scripts/chaos_test.sh`:
1. Lanza `load_test.py --rate-multiplier 100 --duration 120` en segundo plano.
2. A los 30 segundos identifica el primario de `shard1RS` con `docker compose exec shard1-1 mongosh … rs.isMaster().primary`.
3. Lo detiene con `docker stop` y mide el tiempo hasta que `rs.status()` reporta un nuevo primario.
4. A los 90 segundos vuelve a iniciar el nodo y verifica que aparezca como `SECONDARY`.
5. Espera el reporte de la carga.

Escribe `docs/evidencia/caos-<ts>.md`. Se elige `docker stop`/`kill` en vez de `replSetStepDown` (la prueba que ya existe) porque simula una caída real, no una transición ordenada.

La prueba de cargas simultáneas ejecuta `load_test.py` a 100× mientras corre `docker compose run --rm spark-job --output-prefix carga-concurrente`, que lee Mongo completo, y compara contra la ejecución base.

### D10. Consultas operativas
`scripts/operational_queries.py` usa `firms_ingest` y ejecuta cuatro consultas, cada una 20 veces:

1. Detección por `_id`.
2. Últimas 100 de un producto (`sort acq_datetime_utc desc`).
3. Conteo de un producto en un intervalo de 24 h.
4. Una consulta por un campo no indexado, por ejemplo `frp > 500`, como contraste de broadcast y COLLSCAN.

Para cada una toma `explain("executionStats")` y reporta la mediana y el p95 de la latencia del lado del cliente, `SINGLE_SHARD` o `SHARD_MERGE`, y `keysExamined` y `docsExamined`. Escribe `docs/evidencia/consultas-operativas-<ts>.md`.

### D11. README
Se reescribe con una tabla de contenidos que sigue el orden de la rúbrica (Etapas 1 a 5). Las cifras medidas se toman de `docs/evidencia/` y `docs/resultados/`; no se inventan ni se redondean.

Se mantiene la narrativa útil que ya existe: limitaciones, prueba de recuperación del 2 de diciembre y cifras del 16 de diciembre. Se reorganiza en las secciones correspondientes.

Mermaid de punta a punta:

```
API/Archive → Python → Mongo (CP) → Spark limpieza → versions/ → Spark gold (+ reference/) → gold/ → Spark SQL → results/ → gráficas y README
```

## Risks / Trade-offs

- **[Los datos y el clúster están en otro equipo]** → La tarea 0 resuelve el entorno antes de todo lo demás. Opción A (recomendada): ejecutar en el equipo que ya tiene los volúmenes cargados, a partir de esta rama. Opción B: copiar los 32 CSV (unos 1–2 GB) a `data/raw/firms/*_SP/` y recargar con `load_history`: unos 40 minutos a 3,500 filas/s, más la exportación Spark.
- **[Una URL de datos estáticos no responde]** → `build_reference.py` acepta `--admin0`, `--admin1` y `--ecoregions` con rutas locales. Si RESOLVE falla, el bioma queda nulo, se documenta y Q4 se agrupa por continente. El spec de Q4 se mantiene con "bioma"; avisar si ocurre.
- **[1 GB del worker con el join de 2 millones de celdas de referencia]** → Antes del join se hace un semi-join de la referencia con los `cell_id` distintos de las detecciones (como mucho cientos de miles de filas). Con eso se puede hacer broadcast. Respaldo: un sort-merge join con 32 particiones de shuffle.
- **[El rango temporal es fragmentado (2018-04, 2023-03 a 07, 2026-12)]** → Las consultas se plantean como comparaciones dentro de cada periodo y la historia de Canadá 2023. Q1 usa "mes anterior con datos" y Q5 exige 7 días de historia. Los hallazgos lo dicen explícitamente y no se presentan tendencias multianuales.
- **[Mezcla de satélites (NOAA-20 en 2018, NOAA-21 en 2023)]** → Los resultados conservan `satellite` y el README advierte que no se comparan recuentos entre periodos como tendencia.
- **[La prueba de caos deja el clúster degradado si falla a la mitad]** → `trap` en bash para iniciar de nuevo el contenedor detenido al salir.
- **[Asignación de país en fronteras y costas]** → Se informa la proporción de celdas con `assignment = cercania` y de detecciones sin país en el manifiesto y el README.
- **[El tiempo de construcción de la grilla]** → Procesamiento por bandas; estimado en menos de 10 minutos. Si tarda demasiado, se limita a las celdas con detecciones (`--cells-from` con los `cell_id` distintos exportados por Spark). Es un cambio que no afecta los specs.

## Migration Plan

Todo es aditivo: no se modifican `firms.events`, `versions/` ni el contrato Parquet existente.

Orden de despliegue:
1. Entorno con datos (tarea 0).
2. `uv sync`.
3. `build_reference.py`.
4. `docker compose build spark-job`.
5. `spark-gold`.
6. `spark-analytics`.
7. `charts.py` y `traceability.py`.
8. Pruebas de ingesta (independientes; pueden correr en paralelo con 4–7 si hay recursos, aunque conviene separarlas para que las cifras de carga queden limpias, salvo la prueba de cargas simultáneas).

Para revertir: borrar los prefijos `reference/`, `gold/` y `results/` del bucket y revertir la rama.

## Open Questions

- Lista exacta de integrantes y nombres completos para el README: se confirma con el equipo al escribir la sección. No afecta specs ni tareas.
- Si el profesor ya es miembro de la organización de GitHub: es una verificación manual.
