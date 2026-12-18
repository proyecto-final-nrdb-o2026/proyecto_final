# Detecciones de incendios y anomalías térmicas con NASA FIRMS

Proyecto final de **Bases de Datos No Relacionales (COM-22102, Otoño 2026, ITAM)**. Una arquitectura de datos distribuida de extremo a extremo convierte las detecciones satelitales de fuego de [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) en información para decidir dónde y cuándo vigilar. Las detecciones se ingieren en un clúster **MongoDB** replicado y fragmentado (capa operativa), se limpian, enriquecen y agregan con **Apache Spark** sobre un data lakehouse **Parquet en MinIO** (capa analítica) y se analizan con cinco consultas complejas.

![Mapa mundial de potencia radiativa acumulada](assets/charts/00_mapa_frp_mundial.png)

## Integrantes

| Integrante | GitHub |
| --- | --- |
| Job Alcántara | [@JobAlcantara](https://github.com/JobAlcantara) |
| Gerardo Villanueva | [@geraVillV](https://github.com/geraVillV) |
| Jorge Ruvalcaba | [@GeorgeRuv](https://github.com/GeorgeRuv) |
| Angel Castañeda | [@castaneda-a](https://github.com/castaneda-a) |

Repositorio de la organización [`proyecto-final-nrdb-o2026`](https://github.com/proyecto-final-nrdb-o2026/proyecto_final).

## Contenido

1. [Etapa 1 · El stream de datos](#etapa-1--el-stream-de-datos)
   - [Resumen](#resumen) · [Enlaces](#enlaces-a-la-api-y-documentación) · [Origen y autoría](#origen-y-autoría) · [Diccionario de datos](#diccionario-de-datos) · [Variables cuantitativas](#variables-cuantitativas) · [Variables cualitativas](#variables-cualitativas) · [Texto no estructurado](#texto-no-estructurado) · [Series temporales](#series-temporales) · [Caudal](#caudal-del-stream) · [Consideraciones éticas](#consideraciones-éticas)
2. [Etapa 2 · Infraestructura y configuración](#etapa-2--infraestructura-y-configuración)
3. [Etapa 3 · Capa de ingesta](#etapa-3--capa-de-ingesta)
4. [Etapa 4 · Capa de procesamiento analítico](#etapa-4--capa-de-procesamiento-analítico)
5. [Etapa 5 · Análisis de resultados](#etapa-5--análisis-de-resultados)
6. [Cómo reproducir todo](#cómo-reproducir-todo)
7. [Estructura del repositorio](#estructura-del-repositorio)

---

## Etapa 1 · El stream de datos

### Resumen

El *Fire Information for Resource Management System* (FIRMS) de NASA distribuye, casi en tiempo real, **detecciones de fuegos activos y otras anomalías térmicas** observadas desde satélites. Cada evento es un píxel de unos 375 m en el que el sensor VIIRS midió una temperatura de brillo anómala. Incluye sus coordenadas, el momento de adquisición, dos temperaturas de brillo, la geometría del píxel, la **potencia radiativa del fuego (FRP, en MW)**, la confianza de la detección y si la observación fue diurna o nocturna.

El proyecto consume los productos **VIIRS de NOAA-20 y NOAA-21** a escala mundial:

- **NRT** (*near real time*): se sondean cada minuto mediante la API.
- **SP** (*standard processing*, archivo histórico): se cargan desde CSV.

**Una detección no equivale necesariamente a un incendio distinto, a su ubicación exacta ni a su superficie quemada.** El punto es el centro del píxel observado, varios píxeles pueden pertenecer al mismo incendio y existen falsos positivos (industria, volcanes, reflejos).

**Por qué nos interesa:** los incendios forestales son un riesgo creciente para ecosistemas, salud pública (humo) e infraestructura. Saber dónde se concentra la energía del fuego, cuánto persisten los focos y cuándo un país se sale de su comportamiento normal sirve para planear vigilancia y asignar recursos de combate.

### Enlaces a la API y documentación

- [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/)
- [API Area de FIRMS: fuentes, formato de solicitud y área geográfica](https://firms.modaps.eosdis.nasa.gov/api/area/)
- [Atributos de datos de incendios activos MODIS y VIIRS](https://www.earthdata.nasa.gov/data/tools/firms/active-fire-data-attributes-modis-viirs)
- [Descripción del producto VIIRS de FIRMS](https://firms.modaps.eosdis.nasa.gov/content/descriptions/FIRMS_VIIRS_Firehotspots.html)
- [Preguntas frecuentes de FIRMS: significado de la detección, latencia y limitaciones](https://www.earthdata.nasa.gov/data/tools/firms/faq)
- [FIRMS Archive Download (históricos SP)](https://firms.modaps.eosdis.nasa.gov/download/)

La API Area usa una clave `MAP_KEY` y devuelve CSV para una fuente, un área (`world` o un rectángulo) y un rango de 1 a 5 días, con una fecha de inicio opcional. El patrón documentado es:

```text
https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[AREA_COORDINATES]/[DAY_RANGE]/[DATE]
```

Las fuentes que se usan son `VIIRS_NOAA20_NRT` y `VIIRS_NOAA21_NRT`. **La clave nunca se versiona:** vive en `.env` y el consumidor silencia los registros HTTP que la contienen.

### Origen y autoría

- **Sensores:** los VIIRS (*Visible Infrared Imaging Radiometer Suite*) a bordo de los satélites **NOAA-20** (JPSS-1) y **NOAA-21** (JPSS-2), operados por NOAA y NASA.
- **Procesamiento y distribución:** **NASA LANCE / FIRMS**, del Earth Science Data and Information System (ESDIS) del Goddard Space Flight Center. El algoritmo de detección VIIRS 375 m fue desarrollado por Schroeder et al. (Universidad de Maryland).
- **Latencia:** los productos NRT se publican minutos u horas después de cada paso del satélite. Los SP se reprocesan después con algoritmos y datos auxiliares definitivos y agregan el atributo `type`.
- **Atribución:** se respeta la [cita recomendada por FIRMS](https://www.earthdata.nasa.gov/data/tools/firms/faq).

### Diccionario de datos

**Atributos de origen (CSV VIIRS).** Los CSV NRT tienen 14 atributos y los SP agregan `type` (15 en total). Algunos servicios web usan los alias `brightness` y `brightness_2`.

| Campo | Tipo en origen → analítico | Unidad | Naturaleza | Descripción |
| --- | --- | --- | --- | --- |
| `latitude` | texto → `double` | grados | Cuantitativa / geográfica | Latitud del centro del píxel detectado. |
| `longitude` | texto → `double` | grados | Cuantitativa / geográfica | Longitud del centro del píxel detectado. |
| `bright_ti4` (`brightness`) | texto → `double` | K | Cuantitativa | Temperatura de brillo del canal I-4 (3.7 µm), sensible al fuego. |
| `scan` | texto → `double` | km | Cuantitativa | Tamaño del píxel en la dirección de barrido; crece hacia el borde de la órbita. |
| `track` | texto → `double` | km | Cuantitativa | Tamaño del píxel en la dirección de avance orbital. |
| `acq_date` | texto `YYYY-MM-DD` | — | Temporal | Fecha UTC de adquisición. |
| `acq_time` | texto `HHMM` | — | Temporal | Hora UTC de adquisición; solo tiene sentido junto con `acq_date`. |
| `satellite` | texto | — | Cualitativa | Plataforma: `N20` (NOAA-20) o `N21` (NOAA-21). |
| `instrument` | texto | — | Cualitativa | Instrumento: `VIIRS`. |
| `confidence` | texto | — | Cualitativa ordinal | Confianza VIIRS: `l` baja, `n` nominal, `h` alta. No es un porcentaje como en MODIS. |
| `version` | texto | — | Cualitativa | Colección y modalidad del producto (por ejemplo `2.0NRT`). |
| `bright_ti5` (`brightness_2`) | texto → `double` | K | Cuantitativa | Temperatura de brillo del canal I-5 (11 µm), fondo térmico. |
| `frp` | texto → `double` | MW | Cuantitativa | *Fire Radiative Power*: potencia radiativa estimada del píxel. |
| `daynight` | texto | — | Cualitativa | `D` observación diurna, `N` nocturna. |
| `type` (solo SP) | texto → `int` | — | Cualitativa | `0` probable incendio de vegetación, `1` volcán activo, `2` otra fuente fija terrestre, `3` detección sobre agua. |

**Campos que agrega el pipeline.**

| Campo | Capa | Tipo | Descripción |
| --- | --- | --- | --- |
| `_id` / `event_id` | Mongo / Parquet | texto (SHA-256) | Identidad determinista: hash del producto y de los valores de la fila. Hace idempotentes los upserts y enlaza todas las capas. |
| `source_product` | Mongo, limpia, gold | texto | Producto FIRMS de origen (`VIIRS_NOAA21_NRT`, `VIIRS_NOAA20_SP`, …). |
| `source_kind` | Mongo, limpia, gold | texto | `api` (sondeo NRT) o `archive` (carga de CSV histórico). |
| `source_file`, `source_line` | Mongo, limpia, gold | texto, `long` | Archivo CSV y línea física de origen (solo históricos). |
| `raw` | Mongo | documento | Copia literal de la fila CSV, para auditoría. |
| `acq_datetime_utc` | Mongo, limpia, gold | `Date` BSON / `timestamp` | `acq_date` y `acq_time` combinados en UTC. |
| `ingested_at` | Mongo, limpia, gold | `Date` / `timestamp` | Momento en que el pipeline insertó el evento. |
| `acq_date`, `acq_month` | limpia, gold | `date`, texto | Fecha UTC y mes `YYYY-MM` (partición). |
| `cell_id` | gold, referencia | `long` | Celda de 0.1°: `floor((lat+90)*10)*3600 + floor((lon+180)*10)`. |
| `cell_lat`, `cell_lon` | referencia, agregados | `double` | Centro de la celda. |
| `country_iso3`, `country_name`, `continent` | gold, referencia | texto | País y continente (Natural Earth). |
| `admin1_name` | gold, referencia | texto | Estado, provincia o territorio (Natural Earth admin-1). |
| `biome_name`, `ecoregion_name` | gold, referencia | texto | Bioma y ecorregión (RESOLVE Ecoregions 2017). |
| `assignment` | referencia | texto | `centroide` (el centro de la celda cae en el país) o `cercania` (celda costera o fronteriza asignada al país más cercano). |
| `region_label` | gold | texto | País o `Océano / sin país`. |
| `frp_class` | gold | texto | `bajo` (<5 MW), `moderado` (5–50), `alto` (50–500), `extremo` (≥500), `sin_dato`. |
| `is_vegetation_fire` | gold | `boolean` | Regla de negocio que separa incendios de vegetación de volcanes, fuentes fijas y agua. |
| `is_high_confidence` | gold | `boolean` | Confianza nominal o alta. |
| `acq_week` | gold | `date` | Lunes de la semana ISO (UTC). |
| `local_solar_hour` | gold | `double` | Hora solar local aproximada: hora UTC + longitud/15. |
| `detections`, `day_detections`, `night_detections`, `high_confidence_detections`, `frp_sum_mw`, `frp_max_mw`, `frp_mean_mw`, `active_cells`, `high_intensity_detections` | agregados gold | numéricos | Métricas de `daily_cell_activity` y `daily_country_activity`. |

### Variables cuantitativas

`latitude`, `longitude`, `bright_ti4`, `bright_ti5`, `scan`, `track` y `frp`. En la capa gold se agregan `local_solar_hour` y las métricas agregadas (conteos, sumas, máximos y medias de FRP, celdas activas). FIRMS las entrega como texto en el CSV; Spark las convierte a `double` y los valores no numéricos, `NaN` o infinitos pasan a nulo.

### Variables cualitativas

`satellite`, `instrument`, `confidence` (ordinal), `version`, `daynight` y `type`, más las etiquetas que agrega el pipeline: `source_product`, `source_kind`, `country_*`, `continent`, `admin1_name`, `biome_name`, `ecoregion_name`, `frp_class`, `region_label` y los indicadores booleanos.

### Texto no estructurado

**La fuente no tiene texto libre.** Todos los atributos son mediciones, códigos o fechas. Los únicos textos son los nombres de lugares y ecosistemas que aporta el enriquecimiento, que provienen de catálogos controlados.

### Series temporales

- **Adquisición:** `acq_date` y `acq_time` (separados en el CSV), combinados en `acq_datetime_utc`.
- **Linaje:** `ingested_at` registra cuándo llegó cada evento al pipeline. FIRMS no publica la hora exacta de publicación de cada fila.
- **Derivados:** `acq_month` (partición de Parquet), `acq_week` (análisis semanal) y `local_solar_hour` (ciclo diurno).

### Caudal del stream

La rúbrica exige un promedio de **≥ 1 evento por segundo**. El 8 de noviembre de 2026 VIIRS NOAA-20 y NOAA-21 reportaron **119,498 detecciones mundiales**, es decir, **1.38 detecciones por segundo** en promedio ese día, y el profesor confirmó que la fuente cumple el requisito. FIRMS publica en **lotes CSV** tras cada paso del satélite, no como un flujo *push* de eventos individuales. Por eso el consumidor sondea cada minuto y deduplica por identidad. Un solo sondeo real recogió 36,555 detecciones de NOAA-20 y 24,397 de NOAA-21.

### Consideraciones éticas

- **Sesgo de observación:** las nubes, el humo denso, la cobertura del dosel, el tamaño o la duración del fuego y la hora del paso del satélite pueden ocultar incendios. Las regiones nubladas o con fuegos pequeños quedan subrepresentadas, así que un menor número de detecciones no implica menos riesgo.
- **Falsos positivos:** industria, quema de gas, volcanes y superficies calientes. El proyecto los mitiga con la regla `is_vegetation_fire` y lo documenta.
- **No es daño ni riesgo humano:** las diferencias de resolución, latencia, cobertura y confianza entre satélites y periodos impiden leer los conteos o el FRP como número de incendios, superficie quemada o víctimas. Los resultados conservan satélite, producto, fechas e incertidumbre.
- **Datos sensibles:** las coordenadas pueden caer sobre propiedades privadas o comunidades. No se publican puntos como confirmación de un incendio sin verificación independiente; los resultados se agregan por celda de unos 11 km, provincia o país.
- **Fronteras:** los límites de Natural Earth representan fronteras *de facto* y no toman posición sobre territorios en disputa.
- **Uso responsable:** los hallazgos apoyan la priorización de vigilancia, no sustituyen la información oficial de protección civil.

---

## Etapa 2 · Infraestructura y configuración

### Arquitectura

```mermaid
flowchart LR
    API["FIRMS API Area<br/>CSV NRT cada minuto"] --> Ingest["Consumidor Python<br/>servicio ingest<br/>restart: unless-stopped"]
    Archive["FIRMS Archive<br/>CSV históricos SP"] --> Loader["etl.load_history"]
    Ingest -->|"upsert w:majority j:true"| Router
    Loader -->|"upsert w:majority j:true"| Router
    subgraph Mongo["Capa operativa · MongoDB 8 (CP)"]
        Router["mongos<br/>auth + RBAC"] --> S1["shard1RS<br/>3 réplicas"]
        Router --> S2["shard2RS<br/>3 réplicas"]
        Router -.-> Cfg["cfgRS<br/>3 config servers"]
    end
    Router -->|"readConcern majority<br/>cuenta firms_spark"| Clean
    subgraph Lake["Capa analítica · Spark 4.1 + Parquet en MinIO"]
        Clean["spark_job<br/>tipos, validación, dedup"] --> V[("versions/&lt;v&gt;/detections")]
        Ref[("reference/grid_0p1<br/>Natural Earth + RESOLVE")] --> Gold
        V --> Gold["gold_job<br/>enriquecimiento + reglas"]
        Gold --> G[("gold/&lt;v&gt;/<br/>detections_enriched<br/>daily_cell_activity<br/>daily_country_activity")]
        G --> SQL["analytics_job<br/>5 consultas Spark SQL"]
        SQL --> R[("results/&lt;v&gt;/qN")]
    end
    Static["build_reference.py<br/>(geopandas)"] --> Ref
    R --> Charts["charts.py · traceability.py<br/>assets/charts · docs/"]
```

El diagrama original de diseño del equipo está en [`assets/arquitectura_proyecto_final.jpeg`](assets/arquitectura_proyecto_final.jpeg). Ese diagrama incluye además MODIS y un backend con mapa en tiempo real, que quedaron fuera del alcance implementado.

| Componente | Imagen / versión | Contenedores | Rol |
| --- | --- | --- | --- |
| MongoDB config servers | `mongo:8.0.38` | `configsvr1-3` (replica set `cfgRS`) | Metadatos del clúster y de los chunks |
| MongoDB shards | `mongo:8.0.38` | `shard1-1..3` (`shard1RS`), `shard2-1..3` (`shard2RS`) | Datos operativos replicados ×3 |
| MongoDB router | `mongo:8.0.38` | `mongo-router` (`localhost:27017`) | Único punto de entrada; enruta por `_id` |
| Apache Spark | `spark:4.1.4` | `spark-master`, `spark-worker`, jobs bajo demanda | Limpieza, enriquecimiento, gold y SQL |
| MinIO (S3) | `RELEASE.2025-09-07` | `minio` (`localhost:9000`, consola `9001`) | Lakehouse Parquet versionado |
| Consumidor | `python:3.12-slim` | `ingest` (perfil `ingest`) | Sondeo FIRMS NRT con reinicio automático |

Inicializadores idempotentes (`docker/mongo/*.sh|js`, `docker/minio/init-bucket.sh`):

- crean el keyfile, los tres replica sets y el usuario root;
- registran ambos shards;
- fragmentan `firms.events` por `_id`, la dividen a la mitad del espacio SHA-256 y mueven un chunk a cada shard;
- crean el índice `{source_product: 1, acq_datetime_utc: -1}` y las cuentas de servicio;
- crean el bucket privado y la política de Spark.

### Capa de ingesta: MongoDB replicado y fragmentado

- **Replicación:** cada shard es un replica set de 3 miembros, así que tolera la caída de un nodo por shard sin perder escrituras confirmadas por mayoría.
- **Sharding:** la clave es `_id` (SHA-256 uniforme) con rangos. Distribuye la carga de escritura de forma pareja entre los shards y permite que un upsert o una consulta por `_id` vaya a **un solo shard**. Tras la carga completa, los shards alojaban 3,967,123 y 3,959,530 documentos.
- **Optimizado para escritura:**
  - `bulk_write` sin orden en lotes de 2,000;
  - upserts con `$setOnInsert`, sin lecturas previas;
  - un solo índice secundario;
  - escritura paralela en dos shards;
  - el clúster local sostuvo 3,501 filas/s en la carga histórica.

### Capa analítica (OLAP): Spark + Parquet en MinIO

Spark lee Mongo una vez por versión y todo lo demás ocurre sobre **Parquet columnar particionado por mes** en un almacenamiento de objetos compatible con S3. Esto separa la carga analítica de la operativa: las agregaciones masivas no compiten con las escrituras del consumidor. Cada capa se publica en un prefijo versionado e inmutable con un manifiesto `_SUCCESS`, de modo que cualquier análisis se puede reproducir sobre las mismas filas.

### Control de acceso y seguridad

| Cuenta | Sistema | Permisos | Uso |
| --- | --- | --- | --- |
| `MONGO_ROOT_USER` (root) | MongoDB `admin` | `root` | Solo inicialización, pruebas de carga y de caos (bases temporales) |
| `firms_ingest` | MongoDB `firms` | rol propio: `find`, `insert`, `update` **solo** sobre `firms.events` | Consumidor NRT, carga histórica, consultas operativas |
| `firms_spark` | MongoDB `firms` | rol propio: `find`, `collStats` sobre `firms.events` | Lectura de Spark y trazabilidad. Un intento de escritura recibe error de autorización (verificado). |
| `MINIO_ROOT_USER` | MinIO | administrador | Solo `minio-init` |
| `firms-spark` | MinIO | política `firms-spark`: listar, leer, escribir y borrar **solo** en `firms-analytics` | Jobs Spark, referencia, gráficas |

- **Autenticación interna:** los nodos de MongoDB se autentican entre sí con un **keyfile** generado en un volumen Docker (nunca versionado) y todos arrancan con `--auth`.
- **Mínimo privilegio:** cada proceso usa la cuenta con lo justo, y ninguna cuenta de servicio puede borrar la colección ni administrar el clúster.
- **Secretos:** las contraseñas son aleatorias, generadas por `scripts/prepare-env.{sh,ps1}` en `.env` (ignorado por Git). `MAP_KEY` se suministra por variable de entorno y se silencian los registros HTTP que la incluyen. Spark redacta las propiedades sensibles.
- **Exposición de red:** todos los puertos se publican solo en `127.0.0.1`; el tráfico entre servicios va por la red privada de Compose.
- **Limitaciones del entorno local:** no hay TLS entre clientes y `mongos` ni hacia MinIO (HTTP), y no hay redundancia de host, router ni almacenamiento de objetos. En producción se habilitaría `--tlsMode requireTLS` con certificados por nodo, HTTPS en MinIO y varios `mongos`.

### Justificación de arquitectura según el teorema CAP

Ante una partición de red se debe elegir entre consistencia (C) y disponibilidad (A). Cada capa elige según su función:

| Componente | Prioridad | Configuración que la materializa | Justificación |
| --- | --- | --- | --- |
| MongoDB (ingesta y verdad operativa) | **CP** | `w: "majority"`, `j: true`, `readConcern: "majority"`, elecciones por mayoría | Es la **fuente de verdad**: una detección confirmada no puede perderse con un *rollback* tras una elección. Si un shard pierde el quórum, sus escrituras se rechazan en lugar de aceptar datos que podrían descartarse. La disponibilidad se recupera con la elección automática (~1–2 s medidos) y el consumidor reintenta de forma idempotente, así que se sacrifica muy poca A. |
| Consumidor y carga | Idempotencia en lugar de exactamente-una-vez | `_id` determinista + `$setOnInsert` | Permite reintentar lotes y ventanas completas sin duplicar, lo que hace segura la elección CP. |
| MinIO + Parquet (lakehouse) | Consistencia por **inmutabilidad** | Versiones nuevas con `errorifexists` y `_SUCCESS` | Los analistas leen versiones cerradas que no cambian. Una versión a medio escribir no tiene `_SUCCESS` y no se usa. |
| Spark | Tolerancia a fallos por **recomputación** | Linaje de RDD; jobs por lotes reejecutables | Si un executor cae, Spark recalcula las particiones perdidas. Al ser jobs por lotes sobre datos inmutables, la disponibilidad inmediata no es crítica. |

**Escritura rápida frente a durabilidad.** `w: majority` + `j: true` no es la configuración de escritura más rápida posible (`w: 1` lo sería). Se eligió durabilidad porque el caudal real (1.38 eventos/s) es tres órdenes de magnitud menor que lo que el clúster sostiene con esa garantía (ver [Etapa 3](#garantía-de-caudal-pruebas-de-carga)). Sobra margen para pagar la confirmación por mayoría sin perder rendimiento útil, y la velocidad se obtiene con escrituras en lote, sin orden y distribuidas en dos shards.

---

## Etapa 3 · Capa de ingesta

### Flujo de ingesta

```mermaid
sequenceDiagram
    autonumber
    participant F as FIRMS API / CSV SP
    participant C as Consumidor (ingest) o load_history
    participant R as mongos
    participant P as Primario del shard (por rango de _id)
    participant S as Secundarios (2)
    C->>F: GET CSV (hoy + ayer UTC, cada 60 s)
    F-->>C: Lote CSV (miles de filas)
    C->>C: _id = SHA-256(producto, fila) · acq_datetime_utc · raw · ingested_at
    C->>R: bulk_write sin orden de UpdateOne($setOnInsert, upsert) · w:majority, j:true
    R->>P: Sub-lote enrutado por _id a cada shard
    P->>S: Replicación del oplog
    S-->>P: Confirmación (mayoría = 2 de 3)
    P-->>R: Ack durable
    R-->>C: upserted / matched
    Note over C: Fila ya existente = matched, nunca duplicado.<br/>Error de elección = se reintenta el lote completo.
```

- **Sondeo NRT (`etl/actual.py`):** cada minuto consulta `VIIRS_NOAA20_NRT` y `VIIRS_NOAA21_NRT` para el mundo, con una ventana de dos fechas UTC. Así un reinicio recupera lo publicado mientras estuvo caído. Guarda en `data/raw/firms/actual/` un CSV de auditoría con lo que efectivamente insertó.
- **Histórico SP (`etl/download_history.py` + `etl.load_history`):** descarga de la API Area en bloques de 5 días (32 CSV: NOAA-20 del 1 al 20 de abril de 2018 y NOAA-21 del 1 de marzo al 18 de julio de 2023) y carga archivo por archivo, guardando `source_file` y `source_line`. La API cobra por volumen (unas 250 de 5,000 transacciones cada 10 minutos por bloque mundial), así que el descargador espera a que se renueve la ventana y omite los archivos ya bajados.
- **Idempotencia:** el `_id` determinista y `$setOnInsert` hacen que repetir un sondeo, un lote o un CSV completo no duplique nada. Si FIRMS corrige un campo, la revisión entra con otro `_id` y conserva su propia historia.

### Estado de verdad operativa

`firms.events` es la fuente de verdad: cada documento conserva la fila cruda (`raw`), su linaje y los tipos nativos para consultar. Las consultas puntuales van a un solo shard (por `_id`) o usan el índice `source_product + acq_datetime_utc`.

Latencia de las consultas operativas, medida con [`scripts/operational_queries.py`](scripts/operational_queries.py): usuario `firms_ingest`, 20 repeticiones cada una, plan `explain("executionStats")`, con los 7.86 M de documentos ya cargados. Reporte: [consultas-operativas](docs/evidencia/consultas-operativas-20261218T074549Z.md).

| Consulta | Mediana | p95 | Plan en `mongos` | Claves / docs examinados |
| --- | --- | --- | --- | --- |
| Detección por `_id` | **0.72 ms** | 1.07 ms | `SINGLE_SHARD`, `EXPRESS_IXSCAN` | 1 / 1 |
| Últimas 100 de `VIIRS_NOAA21_NRT` | 2.98 ms | 3.38 ms | `SHARD_MERGE_SORT` (2 shards), `IXSCAN` + `LIMIT` | 200 / 200 |
| Conteo de `VIIRS_NOAA21_NRT` en 24 h | 55.1 ms | 60.3 ms | `SHARD_MERGE`, `IXSCAN` | 54,215 / 54,215 |
| Contraste: conteo nocturno de alta confianza (sin índice) | 3,020.7 ms | 3,350.3 ms | `SHARD_MERGE`, `COLLSCAN` | 0 / 7,856,820 |

La clave de fragmentación (`_id`) dirige la búsqueda puntual a un solo shard. El índice compuesto `source_product + acq_datetime_utc` resuelve las consultas recientes en milisegundos sin leer documentos de más. El contraste muestra por qué los análisis amplios van a Spark y no a la base operativa: un filtro sin índice recorre las 7.86 M de filas en 3 s y compite con la ingesta.

### Garantía de caudal: pruebas de carga

[`scripts/load_test.py`](scripts/load_test.py) reproduce **filas reales de FIRMS** hacia una base temporal fragmentada igual que `firms.events`:

- usa el mismo write concern (`w: majority`, `j: true`);
- compara el conteo final, leído con `readConcern: majority`, contra los ids únicos enviados;
- borra la base temporal al terminar.

| Prueba | Eventos | Rendimiento | Latencia por lote p50 / p95 / p99 | Perdidos | Duplicados | Reporte |
| --- | --- | --- | --- | --- | --- | --- |
| 100× el caudal real (138 ev/s), 60 s | 8,222 | 136.9 ev/s | 14.7 / 25.6 / 34.2 ms | **0** | **0** | [carga-100x](docs/evidencia/carga-100x-20261218T054646Z.md) |
| Sin límite, 60 s | 424,000 | **7,053.6 ev/s** | 122.5 / 198.4 / 370.9 ms | **0** | **0** | [carga-max](docs/evidencia/carga-max-20261218T054753Z.md) |

Con la garantía de mayoría, el clúster local sostiene unas **5,100 veces el caudal medio real** de FIRMS (1.38 eventos/s). Los 424,000 documentos quedaron repartidos 211,969 / 212,031 entre los dos shards. La carga real de los 32 CSV históricos corrió a unas 3,200 filas/s por archivo y al repetir un CSV completo no se insertó ningún duplicado.

**Carga simultánea: ingesta + escaneo analítico.** Se repitió la prueba a 100× mientras `spark-job` leía los 7.86 M de documentos de `firms.events` (dos cursores `getMore` de `firms_spark` activos durante toda la ventana, confirmados con `$currentOp`):

| Escenario | Eventos | Rendimiento | p50 / p95 / p99 por lote | Perdidos | Duplicados | Reporte |
| --- | --- | --- | --- | --- | --- | --- |
| 100× sin otra carga | 8,222 | 136.9 ev/s | 14.7 / 25.6 / 34.2 ms | 0 | 0 | [carga-100x](docs/evidencia/carga-100x-20261218T054646Z.md) |
| 100× con Spark leyendo todo Mongo | 8,245 | 136.9 ev/s | 18.5 / 85.9 / 780.9 ms | **0** | **0** | [carga-concurrente](docs/evidencia/carga-concurrente-spark-100x-20261218T073519Z.md) |

El escaneo analítico no redujo el caudal ni provocó pérdidas, pero la cola de latencia creció (p95 ×3.4, p99 ×23) porque Spark compite por caché y disco en los mismos nodos. En producción el escaneo iría contra un secundario con `readPreference: secondaryPreferred` o un nodo analítico oculto; aquí Spark usa la preferencia por defecto (primario) y la prueba mide el peor caso.

### Resiliencia y recuperación automática

**1. El consumidor se reinicia solo.** El servicio `ingest` corre con `restart: unless-stopped`. Prueba del 18 de diciembre de 2026 ([evidencia](docs/evidencia/ingest-reinicio-20261218T0527Z.md)):

1. El primer sondeo insertó 129,960 detecciones NRT.
2. Se mató el proceso con `kill -9` desde el host.
3. Docker lo reinició sin intervención (`RestartCount` 0 → 1).
4. Al volver, el consumidor reprocesó la ventana y registró **0 filas nuevas**: no perdió ni duplicó nada.

**2. Caída abrupta del primario de un shard durante la carga.**

[`scripts/chaos_test.sh`](scripts/chaos_test.sh) lanza la carga a 100× durante 120 s. A los 30 s localiza el primario de `shard1RS` con `db.hello()` y lo mata con `SIGKILL`, sin apagado ordenado. Luego mide cuánto tarda la elección, vuelve a arrancar el nodo y espera a que regrese como `SECONDARY`. Reporte: [caos-shard1RS](docs/evidencia/caos-shard1RS-20261218T074859Z.md).

| Métrica | Valor |
| --- | --- |
| Primario eliminado → nuevo primario | `shard1-2` → `shard1-1` |
| Tiempo hasta el nuevo primario | **10.18 s** (el `electionTimeoutMillis` por defecto es 10 s) |
| Nodo reiniciado | Volvió como `SECONDARY` en 2 s y se puso al día por oplog |
| Eventos enviados / conteo final `majority` | 16,507 / 16,507 |
| **Perdidos / duplicados** | **0 / 0** |
| Latencia máxima de un lote | 10.3 s: el lote quedó en espera durante la elección y el driver lo reintentó solo (*retryable writes*) |

Durante la elección la escritura se pausa (consistencia por encima de disponibilidad, como se justifica en la tabla CAP). Ninguna escritura confirmada se pierde, y la reanudación es automática, sin intervención humana.

En el primer intento la carga terminó sin reporte. La causa más probable es que `load_test.py` solo reintentaba una lista corta de códigos de error, y `mongos` puede devolver otros transitorios (por ejemplo `HostUnreachable` o `NetworkTimeout`) mientras un shard elige primario. Se amplió esa lista (`TRANSIENT_CODES`), lo cual es seguro porque los upserts son idempotentes, y se hizo que el script de caos muestre el log de la carga si vuelve a fallar. La segunda ejecución, documentada arriba, pasó sin pérdidas.

**3. Elección controlada de primario.** `docker compose run --rm --no-deps mongo-add-shards --verify-failover` fuerza `replSetStepDown` en el shard que aloja una base temporal. En el ensayo, `shard2-2` reemplazó a `shard2-1` como primario en **1.04 s** y los 400 identificadores escritos antes y después de la elección siguieron consultables.

**4. Recuperación de interrupciones del consumidor (2 de diciembre de 2026).** Se detuvo el consumidor unos diez minutos. Al reiniciarlo encontró en Mongo las cuatro filas nuevas de NOAA-21 publicadas mientras estaba caído, y el siguiente sondeo no insertó duplicados.

---

## Etapa 4 · Capa de procesamiento analítico

```mermaid
flowchart LR
    M[(MongoDB<br/>firms.events)] -->|spark_job.py<br/>limpieza| V["versions/&lt;v&gt;/detections<br/>Parquet por acq_month"]
    NE[Natural Earth admin-0/1<br/>RESOLVE Ecoregions] -->|build_reference.py<br/>geopandas| R["reference/grid_0p1<br/>2.2 M celdas"]
    V -->|gold_job.py<br/>join por cell_id| G1["gold/&lt;v&gt;/detections_enriched"]
    R --> G1
    G1 --> G2["gold/&lt;v&gt;/daily_cell_activity"]
    G1 --> G3["gold/&lt;v&gt;/daily_country_activity"]
    G1 & G2 & G3 -->|analytics_job.py<br/>Spark SQL| Q["results/&lt;v&gt;/q1…q5"]
```

Cada capa se escribe con `mode("errorifexists")` bajo un prefijo versionado y publica un `manifest/_SUCCESS` al final. Las capas posteriores solo leen versiones con manifiesto, así que un job interrumpido nunca se consume a medias. La versión `<v>` es la misma en limpia, gold y resultados: la cadena se audita de punta a punta.

### Limpieza (`etl/spark_job.py` → `versions/<v>`)

Spark lee `firms.events` desde `mongos` con el usuario de solo lectura `firms_spark` y `readConcern: majority`, de modo que solo ve escrituras confirmadas por mayoría.

| Regla | Implementación |
| --- | --- |
| Tipos | Medidas (`latitude`, `longitude`, `bright_ti4/5`, `scan`, `track`, `frp`) a `double` con `try_cast`; `type` a `int`; fechas a `timestamp` UTC |
| Valores imposibles | NaN o infinito → `null` (el valor original sigue en Mongo) |
| Validación | Se rechazan filas sin `_id`, sin fecha de adquisición o con latitud o longitud fuera de rango; van a `rejected/` con la lista de `errores` |
| Normalización | `satellite`, `instrument`, `daynight` en mayúsculas; `confidence` en minúsculas; espacios recortados |
| Deduplicación | `dropDuplicates(["_id"])`, que se renombra a `event_id` |
| Particionado | `acq_month` (`yyyy-MM`), para que los filtros por mes solo lean su carpeta |

Versión publicada `20261218T073455189843Z` ([manifiesto](docs/evidencia/limpieza-20261218T073455189843Z.json)): **7,856,812 documentos leídos de Mongo = 7,856,812 filas Parquet**, 0 rechazadas, 0 duplicadas, en 8 min 51 s con un ejecutor de 2 núcleos y 1 GB. Particiones: `2018-04`, `2023-03` a `2023-07` y `2026-12` (NRT).

```bash
docker compose build spark-job && docker compose run --rm spark-job
```

### Enriquecimiento con datos estáticos (`etl/build_reference.py` → `reference/grid_0p1`)

Una detección trae solo latitud y longitud. Para saber **en qué país, provincia y ecosistema** ocurrió, se cruzan con tres datasets geográficos públicos:

| Dataset | Aporta | Licencia |
| --- | --- | --- |
| [Natural Earth 1:10m Admin 0](https://www.naturalearthdata.com/downloads/10m-cultural-vectors/) v5.1 | País (ISO-3; 241 en la grilla), nombre, continente | Dominio público |
| [Natural Earth 1:10m Admin 1](https://www.naturalearthdata.com/downloads/10m-cultural-vectors/) v5.1 | Estado / provincia | Dominio público |
| [RESOLVE Ecoregions 2017](https://ecoregions.appspot.com/) (Dinerstein et al., *BioScience* 2017) | Bioma (14) y ecorregión (832 con presencia terrestre en la grilla) | CC-BY 4.0 |

Probar 8 millones de puntos contra polígonos en Spark sería caro y requeriría librerías geoespaciales en cada ejecutor. En su lugar el mundo se divide en una **grilla de 0.1° (≈ 11 km)** y se precalcula, una sola vez, a qué país, provincia y bioma pertenece cada celda:

```text
cell_id = floor((lat + 90) * 10) * 3600 + floor((lon + 180) * 10)
```

- **Construcción:** `geopandas.sjoin` del centroide de cada celda contra los polígonos, por franjas de latitud. Las celdas costeras cuyo centroide cae en el mar se asignan al país más cercano a ≤ 0.1° (83,449 celdas marcadas como `cercania`).
- **Resultado:** 2,226,122 celdas con tierra, 2,142,673 por centroide. Las 623,379 sin bioma son casi todas de la Antártida (617,654), que RESOLVE no cubre como ecorregión.
- **Reproducible:** los zip se descargan una vez a `data/static/` y el parquet tiene un hash de contenido (`abb87e32…`) que se mantiene al reconstruir. Metadatos: [`docs/evidencia/referencia-grid_0p1-metadata.json`](docs/evidencia/referencia-grid_0p1-metadata.json).
- **Join en Spark:** `etl/gold_job.py` calcula el mismo `cell_id` con una expresión Spark equivalente (probada contra la función de Python), filtra la referencia a las celdas con detecciones (semi-join) y la difunde a los ejecutores (`broadcast`). El cruce de 8 M de filas se resuelve sin shuffle de la tabla grande.

### Transformación: reglas de negocio y capa gold (`etl/gold_job.py` → `gold/<v>`)

| Columna | Regla | Para qué |
| --- | --- | --- |
| `country_iso3`, `country_name`, `continent`, `admin1_name`, `biome_name`, `ecoregion_name` | Join por `cell_id` | Dónde ocurrió |
| `region_label` | País, o `Océano / sin país` | Etiqueta legible sin nulos |
| `frp_class` | `bajo` < 5 MW ≤ `moderado` < 50 ≤ `alto` < 500 ≤ `extremo`; `sin_dato` si falta FRP | Intensidad en lenguaje operativo |
| `is_vegetation_fire` | `type` 0 → sí; 1 (volcán), 2 (fuente estática), 3 (costa/agua) → no. Sin `type` (NRT): sí, salvo que la celda sea **estática**, es decir que más de la mitad de sus detecciones SP sean tipo 1–3 | Excluye refinerías, volcanes y quemadores de gas del análisis de incendios |
| `is_high_confidence` | `confidence` nominal o alta | Filtro de calidad |
| `acq_week` | Lunes de la semana UTC | Series semanales |
| `local_solar_hour` | Hora UTC + longitud / 15 | Comparar día y noche locales en todo el planeta |

Tablas gold:

| Tabla | Grano | Uso |
| --- | --- | --- |
| `detections_enriched` | Una fila por detección (particionada por `acq_month`) | Trazabilidad, percentiles de FRP (Q4) |
| `daily_cell_activity` | Celda × día × satélite (solo vegetación) | Mapas, persistencia (Q3), temporada de Canadá (Q2) |
| `daily_country_activity` | País × día × satélite (solo vegetación) | Rankings (Q1) y anomalías (Q5) |

El job verifica que entren y salgan las mismas filas y que la suma de `daily_cell_activity.detections` sea igual al número de detecciones de vegetación; si no, falla sin publicar el manifiesto.

Manifiesto de la versión `20261218T073455189843Z` ([gold-20261218T073455189843Z.json](docs/evidencia/gold-20261218T073455189843Z.json)), 3 min 43 s:

| Métrica | Valor |
| --- | --- |
| Filas de entrada = filas enriquecidas | 7,856,812 = 7,856,812 |
| Sin país (océano, plataformas, islas fuera de Natural Earth) | 31,610 (**0.40 %**) |
| Detecciones de vegetación | 7,177,557 (91.4 %) |
| Excluidas como fuente no vegetal (volcán, industria, agua o celda estática) | 679,255 (8.6 %) |
| `frp_class`: bajo / moderado / alto / extremo | 3,478,679 / 4,093,263 / 282,286 / 2,584 |
| `daily_cell_activity` | 2,130,653 filas, cuya suma de `detections` es 7,177,557 ✔ |
| `daily_country_activity` | 21,011 filas |

```bash
uv run python etl/build_reference.py      # una vez: grilla -> reference/grid_0p1
docker compose run --rm spark-gold        # última versión limpia -> gold/<v>
docker compose run --rm spark-analytics   # gold/<v> -> results/<v>/q1..q5 (44 s)
```

**Limitaciones.** La asignación es por celda de ~11 km, así que una detección a pocos kilómetros de una frontera puede quedar del lado vecino. Las islas pequeñas y las plataformas marinas quedan como `Océano / sin país`. Las detecciones NRT no traen `type`, por lo que para ellas la exclusión de fuentes estáticas depende del histórico SP de su celda.

---

## Etapa 5 · Análisis de resultados

Todas las cifras salen de `results/20261218T073455189843Z/` (copiados en [`docs/resultados/`](docs/resultados/)) y las gráficas se regeneran con `uv run python analysis/charts.py`. Las consultas están en [`etl/queries/`](etl/queries/) y corren con Spark SQL sobre las tablas gold; las cinco juntas tardan 44 s ([manifiesto](docs/evidencia/resultados-20261218T073455189843Z.json)).

> **Detección ≠ incendio.** Cada detección es un píxel VIIRS de 375 m con una anomalía térmica. Un incendio grande genera cientos de detecciones al día. Por eso los indicadores se expresan en detecciones y en potencia radiativa (FRP, MW), no en "número de incendios".

### Mapa general

![Mapa de FRP acumulado por celda](assets/charts/00_mapa_frp_mundial.png)

Unas 332 mil celdas de 0.1° tuvieron actividad de vegetación. Destacan tres patrones: el cinturón de sabana africano (Sahel en marzo y abril, R. D. del Congo y Angola de mayo a julio), el sudeste asiático en la temporada seca, y los núcleos boreales de Canadá (Alberta, Saskatchewan, Québec) y Siberia, que concentran la mayor energía por celda.

### Q1 · ¿Qué países concentran la actividad cada mes y cómo cambia el ranking?

**Técnica:** agregación mensual, participación con `SUM() OVER (PARTITION BY acq_month)`, `ROW_NUMBER()` con desempate determinista y `LAG` sobre el mes previo con datos para el cambio de posición.

```sql
ROW_NUMBER() OVER (PARTITION BY acq_month ORDER BY detections DESC, frp_total_mw DESC, country_iso3) AS rank_detections,
ROUND(100 * detections / SUM(detections) OVER (PARTITION BY acq_month), 2)                      AS share_detections_pct
...
LEFT JOIN ranked p ON p.acq_month = m.previous_month AND p.country_iso3 = r.country_iso3
```

![Q1](assets/charts/q1_ranking_paises.png)

| Mes | 1.º | 2.º | 3.º |
| --- | --- | --- | --- |
| 2023-03 | Myanmar 10.7 % | India 8.5 % | Laos 7.5 % (1.º en FRP, 13.4 %) |
| 2023-04 | Myanmar 12.3 % | India 9.4 % | Laos 7.9 % (1.º en FRP, 13.8 %) |
| 2023-05 | **Canadá 16.3 %** (venía del puesto 55) | Australia 13.4 % | Rusia 11.5 % |
| 2023-06 | **Canadá 22.8 %**, con 36.6 % de toda la FRP del planeta | R. D. del Congo 17.1 % | Angola 13.4 % |
| 2023-07 | R. D. del Congo 24.5 % | Canadá 20.0 % (1.º en FRP, 26.4 %) | Angola 16.2 % |

**Interpretación.** El ranking sigue la estación seca de cada región: el sudeste asiático en marzo y abril, África austral desde junio. El salto de Canadá del puesto 55 al 1 en un solo mes es la firma estadística de una temporada extraordinaria. En junio Canadá aportó 23 % de las detecciones pero 37 % de la energía: sus incendios son más intensos que las quemas agrícolas y de sabana que dominan en el resto del mundo. Laos muestra el patrón contrario, porque es 3.º en detecciones pero 1.º en FRP.

**Impacto.** Ordenar por FRP en lugar de solo por conteo prioriza los países donde cada detección pesa más. Es el criterio útil para asignar apoyo internacional o capacidad satelital de seguimiento.

### Q2 · ¿Cómo evolucionó la temporada de incendios de Canadá 2023 por provincia?

**Técnica:** calendario completo con `sequence()` y `CROSS JOIN` provincias × semanas (las semanas sin fuego cuentan como 0, no como faltantes), media móvil de 4 semanas, suma acumulada y semana pico con `ROW_NUMBER`.

```sql
WITH weeks AS (SELECT explode(sequence(DATE'2023-02-27', DATE'2023-07-10', INTERVAL 1 WEEK)) AS week_start)
...
AVG(frp_total_mw) OVER (PARTITION BY admin1_name ORDER BY week_start ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS frp_moving_avg_4w,
SUM(frp_total_mw) OVER (PARTITION BY admin1_name ORDER BY week_start ROWS UNBOUNDED PRECEDING)             AS frp_cumulative_mw
```

![Q2](assets/charts/q2_canada_2023.png)

| Provincia | Semana pico | Detecciones en la semana | FRP en la semana | FRP de la temporada |
| --- | --- | --- | --- | --- |
| Québec | 19 jun | 83,707 | 1,710 GW | 4,867 GW |
| Alberta | 15 may | 45,913 | 877 GW | 4,069 GW |
| Saskatchewan | 15 may | 34,965 | 848 GW | 2,331 GW |
| Northwest Territories | 10 jul | 36,969 | 689 GW | 2,094 GW |
| British Columbia | 5 jun | 21,209 | 522 GW | 2,425 GW |

Datos del 1 de marzo al 16 de julio: 745,630 detecciones de vegetación en Canadá.

**Interpretación.** La temporada fue una sucesión de olas que se desplazaron de oeste a este y luego al norte. Primero Alberta y Saskatchewan a mediados de mayo, después British Columbia a principios de junio. La ola más intensa de toda la serie fue la de Québec en la semana del 19 de junio, con 686 celdas activas en una provincia que hasta la semana del 22 de mayo registraba menos de 40 detecciones semanales. Por último, en julio subieron los Territorios del Noroeste. La semana nacional más alta fue la del 10 de julio (2,856 GW), con varias provincias activas a la vez.

**Impacto.** La media móvil y el acumulado permiten ver qué provincias ya están por encima de su ritmo y anticipar el traslado de brigadas y aeronaves entre provincias. Es justo lo que ocurrió en 2023, cuando Québec tuvo que pedir apoyo nacional e internacional en junio.

### Q3 · ¿Qué focos persisten más tiempo y en qué ecosistemas?

**Técnica:** *gaps-and-islands*. En días consecutivos, la fecha menos su número de fila es constante, así que agrupar por esa diferencia produce cada racha. Las rachas se resumen después con `percentile_approx` por bioma.

```sql
date_sub(acq_date, CAST(ROW_NUMBER() OVER (PARTITION BY cell_id ORDER BY acq_date) AS INT)) AS island
...
GROUP BY cell_id, island   -- una fila por racha: MIN/MAX(acq_date), COUNT(*) = streak_days
```

![Q3 rachas](assets/charts/q3_persistencia.png)
![Q3 biomas](assets/charts/q3_persistencia_biomas.png)

| Bioma | Rachas | Duración media | p90 | % rachas ≥ 5 días |
| --- | --- | --- | --- | --- |
| Bosque boreal / taiga | 22,727 | **2.18 d** | 5 d | **10.9 %** |
| Tundra | 1,712 | 1.87 d | 4 d | 7.1 % |
| Sabanas tropicales | 502,738 | 1.53 d | 3 d | 3.2 % |
| Bosque templado mixto | 98,217 | 1.23 d | 2 d | 0.9 % |
| Pastizal templado | 73,274 | 1.21 d | 2 d | 0.7 % |

**Interpretación.**

- **Biomas.** En la taiga un foco permanece activo casi el doble que en pastizales templados, y una de cada diez rachas dura 5 días o más. Es el comportamiento de los incendios de copa y de turba boreales, que arden durante semanas, frente a las quemas agrícolas de un día.
- **Celdas.** El top 25 por celda muestra otro fenómeno. Las rachas más largas son Juzestán, Irán (58 días), Ash Sharqiyah, Arabia Saudita, Matruh, Egipto, y Ghat, Libia. Están en campos petroleros y suman poca energía por día (Juzestán acumula 1,459 MW en 58 días, unos 25 MW diarios). Son, con alta probabilidad, **quemadores de gas** que FIRMS no etiquetó como fuente estática (`type` 2) y que la regla de celda estática no alcanzó a excluir.
- **Fuegos de vegetación persistentes.** Las rachas de Mato Grosso (55 días, 9,796 MW), Tete (50 días) y Attapu (46 días) sí lo son.

**Impacto.** La duración de la racha separa dos problemas distintos. Los incendios boreales persistentes requieren contención sostenida. Las fuentes industriales persistentes de baja intensidad deberían ir a una lista de exclusión para que no generen alertas falsas; es la mejora siguiente a la regla `is_vegetation_fire`.

### Q4 · ¿Cómo cambia la intensidad del fuego entre el día y la noche en cada bioma?

**Técnica:** percentiles aproximados con `percentile_approx(frp, array(0.5, 0.9, 0.99), 10000)` agrupados por bioma y periodo, y luego pivote condicional (`MAX(IF(daynight = 'D', pct[0], NULL))`) para comparar día y noche en la misma fila.

![Q4](assets/charts/q4_dia_noche_bioma.png)

| Bioma | Detecciones | % nocturnas | Mediana FRP día | Mediana FRP noche | p99 día |
| --- | --- | --- | --- | --- | --- |
| Sabanas tropicales | 2,508,730 | 13.8 % | 7.8 MW | 1.6 MW | 108 MW |
| Bosque tropical húmedo | 1,638,470 | 20.4 % | 7.1 MW | 1.6 MW | 147 MW |
| Bosque boreal / taiga | 871,629 | **48.4 %** | **13.3 MW** | 2.3 MW | **331 MW** |
| Bosque templado de coníferas | 143,956 | **55.8 %** | 12.7 MW | 2.6 MW | 329 MW |

**Interpretación.** En todos los biomas la mediana nocturna es entre 17 % y 26 % de la diurna, porque el fuego se calma cuando baja la temperatura y sube la humedad. La diferencia está en la proporción. En las sabanas solo 14 % de las detecciones son nocturnas, porque son quemas que se apagan al anochecer. En la taiga y los bosques de coníferas la mitad de las detecciones son nocturnas, y su p99 diurno triplica al de las sabanas: son incendios que siguen ardiendo toda la noche y alcanzan intensidades extremas.

**Impacto.** Un alto porcentaje nocturno es un indicador temprano de incendio fuera de control, porque un fuego que no se apaga de noche no es una quema controlada. En esos biomas conviene mantener la vigilancia y las operaciones de noche.

### Q5 · ¿Qué días un país se salió de su propio comportamiento normal?

**Técnica:** ventana deslizante de 14 días previos por país y año (`ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING`, que excluye el propio día), con `AVG` y `STDDEV_SAMP` como línea base. Se calcula el z-score y se exigen 7 días de historia o más y z ≥ 3.

```sql
AVG(frp_total_mw)         OVER w AS baseline_mean_mw,
STDDEV_SAMP(frp_total_mw) OVER w AS baseline_std_mw,
COUNT(*)                  OVER w AS history_days
...
WINDOW w AS (PARTITION BY country_iso3, YEAR(acq_date) ORDER BY acq_date ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING)
```

![Q5](assets/charts/q5_anomalias.png)

954 días-país en 173 países superaron z ≥ 3; 115 superaron z ≥ 10. Los mayores coinciden con incendios documentados:

| País · día | Detecciones | FRP del día | Línea base (media 14 d) | z |
| --- | --- | --- | --- | --- |
| Mongolia · 8 abr 2023 | 2,528 | 91,102 MW | 29 MW | 2,527 |
| España · 15 jul 2023 (incendio de La Palma) | 134 | 13,368 MW | 68 MW | 224 |
| Corea del Sur · 2 abr 2023 (incendios simultáneos de primavera) | 165 | 7,430 MW | 47 MW | 168 |
| **Canadá · 5 may 2023** | 7,704 | 448,288 MW | 5,800 MW | 33.5 |

**Interpretación.** Para Canadá la consulta marca anomalías el 28, 29 y 30 de abril y el 3, 4 y 5 de mayo, **diez días antes** de la semana pico de Alberta (15 de mayo). El z-score por país detecta el cambio de régimen cuando el volumen absoluto todavía no destaca en el ranking global de Q1. Con línea base relativa, un país con poca actividad habitual, como Mongolia o Corea, también aparece con alertas propias.

**Impacto.** Es una alerta temprana barata: la consulta corre en 1.5 s sobre la tabla gold diaria y podría recalcularse con cada lote NRT para avisar a protección civil cuando su país rompe su propia línea base.

### Trazabilidad: de un evento crudo a información estratégica

[`docs/trazabilidad.md`](docs/trazabilidad.md) sigue una detección real, la más intensa de la semana pico de Québec (`event_id 96e04765…`), por todas las capas. Se regenera con `uv run python analysis/traceability.py [--event-id <id>]`.

| Etapa | Qué es | Qué responde |
| --- | --- | --- |
| CSV FIRMS (`2023-06-19_2023-06-23.csv`, línea 218,727) | 15 textos: `52.76651`, `-75.37371`, `acq_time = 1854`, `frp = 1432.38` | Nada por sí sola: es la medición de un píxel |
| MongoDB `firms.events` | `_id` SHA-256, `acq_datetime_utc = 2023-06-22T18:54Z` (BSON Date), `source_file`, `source_line` | ¿Qué se detectó, cuándo y desde qué archivo? Consulta puntual en < 1 ms |
| Parquet limpio | Medidas como `double`, `type` como `int`, `acq_month = 2023-06` | ¿Es una observación válida y única? |
| Gold enriquecida | Canadá · Québec · Bosque boreal (Eastern Canadian Shield taiga) · `frp_class = extremo` · hora solar 13.9 | ¿Dónde, en qué ecosistema y con qué intensidad? |
| Agregado diario de su celda | 219 detecciones (105 nocturnas), 12,446 MW ese día | ¿Cuánta actividad hubo en ese lugar ese día? |
| Q2 | Semana pico de Québec: 83,707 detecciones, 1,710 GW, 686 celdas | ¿Cuándo y dónde llegó el pico de la temporada? |
| Q1 | Canadá 1.º en junio 2023 con 36.6 % de la FRP mundial | ¿Qué país concentra la actividad? |
| Q5 | Canadá · 22 jun 2023: z = 3.9, 4.3 veces su línea base | ¿Es un día fuera de lo normal? |

### Visualización en tiempo real: globo de incendios

![Globo de incendios en tiempo real](assets/charts/globo_tiempo_real.png)

El análisis por lotes responde preguntas sobre el pasado; el globo muestra **lo que está ardiendo ahora**. Es un servicio aparte (`globe`) que lee la verdad operativa de MongoDB. Toma las detecciones NRT que el consumidor `ingest` acaba de insertar y las dibuja sobre un globo 3D con imagen satelital.

```mermaid
flowchart LR
    F[FIRMS API] -->|ingest, cada 60 s| M[(MongoDB<br/>firms.events)]
    M -->|firms_spark · readConcern majority<br/>readPreference secondaryPreferred| A[viz/globe_server.py<br/>GET /api/fires?hours=24]
    A -->|JSON gzip, caché 30 s| B[Navegador<br/>globe.gl + three.js<br/>teselas Esri]
    B -->|fetch cada 60 s| A
```

**Servidor** (`viz/globe_server.py`, solo biblioteca estándar + `pymongo`):
- **Consulta:** `{source_product: {$in: [NRT]}, acq_datetime_utc: {$gte: ahora − h}}`. Usa el índice `source_product + acq_datetime_utc` y responde unas 112 mil detecciones de 24 h en ~1 s (1.1 MB comprimido).
- **Cuenta de solo lectura `firms_spark`:** el globo no puede escribir en la base.
- **`secondaryPreferred`:** lee de un secundario para no cargar al primario que recibe la ingesta. Es la recomendación que salió de la [prueba de carga simultánea](#garantía-de-caudal-pruebas-de-carga).
- **Caché de 30 s por ventana:** muchos navegadores abiertos no multiplican las consultas a Mongo.
- **Rutas fijas:** `/`, `/api/fires`, `/api/health`. Cualquier otra devuelve 404 y no se sirve ningún archivo por ruta.

**Página** (`viz/static/index.html`, basada en la maqueta original del equipo):
- **Teselas:** imagen satelital de Esri que gana detalle al acercarse, hasta nivel ciudad.
- **Fuegos con brillo propio:** cada detección es un punto incandescente dibujado con un sombreador WebGL (núcleo blanco y halo del color de su `frp_class`, la misma de la capa gold). Los de FRP alto parpadean levemente y los más recientes brillan más.
- **Día y noche reales:** la sombra se calcula con la posición del Sol (fórmulas de la NOAA) y el lado nocturno muestra las luces de las ciudades (NASA Black Marble).
- **Línea de tiempo:** histograma de detecciones por hora. Se puede arrastrar para viajar en el tiempo o pulsar ▶ para ver la ventana completa en 16 s; la sombra de la noche se mueve con el cursor. Al repetir, cada instante muestra lo mismo que habría mostrado el mapa en vivo a esa hora: solo las detecciones de las *h* horas previas al cursor (ventana deslizante). Por eso la página pide el doble de la ventana (hasta 96 h).
- **Incendios estimados, no solo detecciones:** un incendio ocupa varios píxeles y se ve en varias pasadas, así que el panel agrupa las detecciones a menos de *r* km (componentes conexas con union-find sobre una rejilla) y reporta cuántos incendios distintos hay, con un **intervalo del 95 %** obtenido por Monte Carlo (500 escenarios en un Web Worker). Cada escenario sortea:
  - el radio *r* entre 0.75 y 3 km;
  - la probabilidad de falso positivo por confianza (a priori Beta con medias de 30 % baja, 3 % nominal y 1 % alta);
  - la fracción de fuentes industriales o volcanes (a priori Beta con media de 8.6 %, la tasa de la capa gold).

  Los incendios se separan en **pequeños (< 10 MW), medianos (10–100 MW) y grandes (≥ 100 MW)** según la FRP sumada en su pasada más fuerte, cada categoría con su propio intervalo. Ejemplo del 18 dic 2026, 24 h: 86,084 detecciones ≈ 22,200 incendios (IC 95 %: 18,600–26,400), de los cuales ≈ 14,600 son pequeños, ≈ 7,000 medianos y ≈ 720 grandes. La estimación se recalcula en vivo con cada actualización y al mover la línea de tiempo. La ficha de cada punto dice a qué incendio pertenece. No corrige fuegos ocultos por nubes.
- **Zonas más activas:** las 6 celdas de 2° con más detecciones, con su país (Natural Earth). Un clic vuela hasta ahí y abre el fuego más intenso.
- **Actualización:** cada 60 s. Las detecciones que llegaron desde la actualización anterior aparecen con anillos y con un aviso que lleva a la más intensa.
- **Ficha al hacer clic:** país, hace cuánto, FRP sobre una escala logarítmica, hora solar local, satélite, confianza, hora de ingesta, copiar coordenadas y enlace al mapa de FIRMS.
- **Controles:** ventanas de 6, 24 y 48 h; regiones predefinidas; fronteras, día/noche y giro activables. Atajos: `Espacio` giro, `P` reproducir, `R` vista inicial, `Esc` cerrar.
- **Vista inicial por URL:** `http://127.0.0.1:8090/#9,-1,0.15` abre directamente sobre el Sahel.

![Zoom sobre República Centroafricana con la ficha de una detección](assets/charts/globo_zoom_detalle.png)

![Repetición a las 00:27 UTC: África de noche con luces de ciudades y fuegos](assets/charts/globo_repeticion_noche.png)

```bash
docker compose --profile ingest --profile globe up -d ingest globe
# abrir http://127.0.0.1:8090
```

Se probó así:
- Pruebas unitarias del servidor (`tests/test_globe_server.py`).
- Chrome sin pantalla con Playwright:
  - carga en vivo y vista global;
  - zoom con teselas y clic desde «Zonas más activas» que abre la ficha;
  - luces nocturnas alineadas con las costas de Japón y Corea;
  - reproducción completa con `P` (pasa a «Repetición» y vuelve a «En vivo» al terminar);
  - cambio de ventana de 24 h (72,026) a 6 h (16,108);
  - sin errores de JavaScript ni advertencias de three.js.

### Conclusiones

1. **La arquitectura cumple su papel.**
   - MongoDB sostiene la ingesta durable sin pérdidas, incluso con un primario muerto y con Spark leyendo toda la colección.
   - Spark sobre Parquet en MinIO resuelve en segundos lo que en la base operativa costaría escaneos de 3 s por filtro.
   - Las versiones inmutables permiten auditar de punta a punta.
2. **El enriquecimiento estático es lo que vuelve útiles los datos.** Sin la grilla país/provincia/bioma no existirían Q2, Q3 por bioma ni Q4.
3. **Hallazgos.**
   - En 2023 Canadá concentró más de un tercio de la energía de fuego del planeta en junio, con olas que se movieron de Alberta a Québec y a los Territorios del Noroeste.
   - Los biomas boreales arden más tiempo, más de noche y con más intensidad.
   - Una línea base por país detectó la temporada canadiense diez días antes de su pico.
4. **Siguientes pasos.**
   - Lista de exclusión de quemadores de gas a partir de las rachas largas de baja intensidad (Q3).
   - Lecturas analíticas desde secundarios.
   - Recalcular Q5 de forma incremental con cada lote NRT.

---

## Cómo reproducir todo

### Requisitos

- Docker Engine con Compose v2 (o Docker Desktop con contenedores Linux) y al menos 8 GB asignados: la topología local tiene 3 config servers, 6 nodos de datos, un router, Spark master y worker y MinIO.
- [`uv`](https://docs.astral.sh/uv/) con Python 3.12.

### Preparación

```bash
bash scripts/prepare-env.sh        # PowerShell: .\scripts\prepare-env.ps1
uv sync --locked
docker compose pull && docker compose up -d
docker compose ps                  # todos los nodos healthy; los init en Exited (0)
```

El script de preparación crea `.env` o agrega las variables que falten, con contraseñas aleatorias, sin reemplazar valores existentes. Agrega `MAP_KEY=<tu clave>` a `.env` para usar el consumidor.

### Pipeline completo

```bash
# 1. Ingesta histórica: descarga los 32 CSV SP de la API Area (requiere MAP_KEY) y los carga
uv run python -m etl.download_history
uv run python -m etl.load_history
# 2. Ingesta continua NRT con reinicio automático
docker compose --profile ingest up -d ingest
# 3. Limpieza: Mongo -> versions/<v>
docker compose build spark-job && docker compose run --rm spark-job
# 4. Referencia geográfica estática -> reference/grid_0p1
uv run python etl/build_reference.py
# 5. Enriquecimiento y gold -> gold/<v>
docker compose run --rm spark-gold
# 6. Consultas analíticas -> results/<v>
docker compose run --rm spark-analytics
# 7. Resultados locales, gráficas y trazabilidad
uv run python analysis/charts.py
uv run python analysis/traceability.py
# 8. Globo de incendios en tiempo real -> http://127.0.0.1:8090
docker compose --profile globe up -d globe
```

### Pruebas

```bash
uv run python -m unittest discover -s tests -v
for t in test_spark_normalization test_gold_rules test_queries; do
  docker compose run --rm --no-deps -e RUN_SPARK_TESTS=1 -e PYTHONPATH=/opt/firms \
    -v "$PWD/tests/$t.py:/tmp/$t.py:ro" --entrypoint /opt/spark/bin/spark-submit \
    spark-job --master "local[2]" /tmp/$t.py
done
docker compose run --rm --no-deps mongo-add-shards --verify-failover
uv run python scripts/load_test.py --rate-multiplier 100 --duration 60
uv run python scripts/load_test.py --max --duration 60
bash scripts/chaos_test.sh shard1RS 100 120
uv run python scripts/operational_queries.py
```

## Estructura del repositorio

```text
etl/actual.py                 Consumidor FIRMS NRT (sondeo + upsert)
etl/download_history.py       Descarga de CSV históricos SP desde la API Area
etl/load_history.py           Carga de CSV históricos SP
etl/historic.py               Preparación local del archivo FIRMS Archive
etl/spark_job.py              Spark: Mongo -> Parquet limpio (versions/<v>)
etl/build_reference.py        Grilla estática 0.1° país/provincia/bioma -> reference/
etl/gold_job.py               Spark: enriquecimiento + tablas gold (gold/<v>)
etl/analytics_job.py          Spark SQL: ejecuta etl/queries/*.sql -> results/<v>
etl/queries/                  Las cinco consultas analíticas
etl/firms_common.py           Sesión S3A, versiones, cell_id
analysis/charts.py            Descarga resultados y genera assets/charts/*.png
analysis/traceability.py      Reporte de trazabilidad docs/trazabilidad.md
viz/globe_server.py           API de solo lectura sobre Mongo + globo en tiempo real
viz/static/index.html         Globo 3D (globe.gl) con detecciones NRT
scripts/load_test.py          Prueba de carga sin pérdida
scripts/chaos_test.sh         Caída del primario durante la carga
scripts/operational_queries.py  Latencia y planes de consultas puntuales
docker/                       Inicializadores de Mongo/MinIO e imágenes Spark/ingest
docs/evidencia/               Reportes de pruebas (carga, caos, consultas, manifiestos)
docs/resultados/              CSV de las cinco consultas
assets/charts/                Gráficas
tests/                        Pruebas unitarias y de Spark
```

Los datos crudos (`data/`), `.env` y los volúmenes Docker no se versionan.
