# Proyecto final: detecciones de incendios y anomalías térmicas con NASA FIRMS

Proyecto del curso **Bases de Datos No Relacionales (Otoño 2026)**. El pipeline convierte los CSV recientes e históricos de [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) en eventos operativos en MongoDB y datasets Parquet en MinIO mediante Apache Spark.

## Fuente de datos y alcance preliminar

El *Fire Information for Resource Management System* (FIRMS) de NASA distribuye detecciones de fuegos activos y otras anomalías térmicas derivadas de sensores satelitales. Cada fila identifica un píxel donde se detectó una anomalía, con coordenadas, momento de adquisición y mediciones asociadas. **Una detección no equivale necesariamente a un incendio distinto, a su ubicación exacta ni a su superficie quemada**: el punto representa el centro del píxel observado y pueden existir otras fuentes de calor o falsos positivos.

El alcance inicial consulta datos **VIIRS de NOAA-20 y NOAA-21 a escala mundial**; S-NPP y MODIS no se incluyen en esta etapa. NASA FIRMS publica resultados de la API en **lotes CSV**, no mediante un flujo de eventos individual de tipo push. `etl/actual.py` consulta cada minuto, reprocesa la ventana reciente al arrancar e inserta en MongoDB las filas que no estaban guardadas. La cadencia real de publicación, las correcciones y el caudal sostenido deben medirse.

### Enlaces oficiales

- [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/)
- [API Area de FIRMS: fuentes, formato de solicitud y área geográfica](https://firms.modaps.eosdis.nasa.gov/api/area/)
- [Atributos de datos de incendios activos MODIS y VIIRS](https://www.earthdata.nasa.gov/data/tools/firms/active-fire-data-attributes-modis-viirs)
- [Preguntas frecuentes de FIRMS: significado de la detección, latencia y limitaciones](https://www.earthdata.nasa.gov/data/tools/firms/faq)

La API Area utiliza una clave `MAP_KEY` y permite solicitar CSV con una fuente, un área (`world` o límites geográficos), un rango de 1 a 5 días y, opcionalmente, una fecha de inicio. Para el alcance preliminar, las fuentes son `VIIRS_NOAA20_NRT` y `VIIRS_NOAA21_NRT`. El patrón documentado por NASA es `https://firms.modaps.eosdis.nasa.gov/api/area/csv/[MAP_KEY]/[SOURCE]/[AREA_COORDINATES]/[DAY_RANGE]`, con un segmento opcional `[DATE]`. **No publicar claves reales ni URL que las incluyan** en el repositorio, incidencias, capturas o registros. La clave se suministrará mediante una variable de entorno al ejecutar el consumidor.

## Origen y autoría

Los sensores VIIRS a bordo de NOAA-20 y NOAA-21 producen las observaciones satelitales; NASA LANCE FIRMS procesa y distribuye las detecciones de incendios activos para su consulta. Los datos NRT se publican después del paso del satélite y su latencia global puede ser de hasta unas horas según el producto y la disponibilidad. La periodicidad de publicación no equivale a una detección nueva por segundo en cada instante.

## Diccionario de datos VIIRS

Los CSV NRT probados contienen 14 atributos de origen y los CSV históricos agregan `type`. Algunos servicios web usan los alias `brightness` para `bright_ti4` y `brightness_2` para `bright_ti5`. [Descripción del producto VIIRS de FIRMS](https://firms.modaps.eosdis.nasa.gov/content/descriptions/FIRMS_VIIRS_Firehotspots.html).

| Campo | Naturaleza | Descripción |
| --- | --- | --- |
| `latitude` | Cuantitativa / geográfica | Latitud del centro del píxel detectado, en grados. |
| `longitude` | Cuantitativa / geográfica | Longitud del centro del píxel detectado, en grados. |
| `bright_ti4` (`brightness` en servicios web) | Cuantitativa | Temperatura de brillo del canal VIIRS I-4, en kelvin. |
| `scan` | Cuantitativa | Dimensión del píxel en la dirección de barrido; varía con la geometría de observación. |
| `track` | Cuantitativa | Dimensión del píxel en la dirección de avance orbital. |
| `acq_date` | Temporal | Fecha de adquisición de la detección. |
| `acq_time` | Temporal | Hora de adquisición en UTC; debe interpretarse junto con `acq_date`. |
| `satellite` | Cualitativa | Plataforma de origen, por ejemplo `N20` o `N21`. |
| `instrument` | Cualitativa | Instrumento que realizó la observación, VIIRS para estos productos. |
| `confidence` | Cualitativa | Confianza VIIRS baja, nominal o alta; no es un porcentaje como en MODIS. |
| `version` | Cualitativa | Colección y modalidad de procesamiento del producto. |
| `bright_ti5` (`brightness_2` en servicios web) | Cuantitativa | Temperatura de brillo del canal VIIRS I-5, en kelvin. |
| `frp` | Cuantitativa | Potencia radiativa estimada del píxel, en megavatios (MW). |
| `daynight` | Cualitativa | Indicador de observación diurna (`D`) o nocturna (`N`). |
| `type` | Cualitativa | Clasificación del producto histórico. `0` indica posible incendio de vegetación, `1` volcán activo, `2` otra fuente fija terrestre y `3` detección sobre agua. |

La fuente no ofrece texto libre. El CSV conserva fecha y hora por separado. En MongoDB y Parquet, `acq_datetime_utc` indica la observación e `ingested_at` indica cuándo la recogió el pipeline. FIRMS no incluye la hora exacta de publicación en cada fila.

## Arquitectura objetivo

La arquitectura procesa detecciones VIIRS de NOAA-20 y NOAA-21, con los productos recientes NRT y los productos históricos SP identificados por separado.

### Flujo de Datos

```mermaid
flowchart LR
    API["API FIRMS · CSV recientes"] --> Poll["Sondeo Python"]
    Archive["FIRMS Archive · CSV históricos"] --> Import["Carga CSV por CSV"]
    Poll --> Mongo["MongoDB · firms.events"]
    Import --> Mongo
    Mongo --> Spark["Spark · tipos, deduplicación y calidad"]
    Spark --> MinIO["MinIO · versiones Parquet"]
```

1. **Ingesta en Python.** `etl/actual.py` sondea FIRMS y `etl/load_history.py` recorre los CSV históricos de uno en uno. Ambos hacen upsert en `firms.events`, conservan la fila cruda y combinan fecha y hora de adquisición como fecha BSON UTC. Los registros históricos nuevos incluyen archivo y línea de origen.
2. **Capa operativa.** MongoDB distribuye `firms.events` por `_id` entre dos shards con tres réplicas cada uno. El índice compuesto por producto y hora de adquisición facilita buscar observaciones de un producto por intervalo.
3. **Procesamiento distribuido.** Spark lee MongoDB, convierte los campos analíticos a tipos nativos, normaliza categorías, deduplica por identidad de origen y valida fechas y coordenadas.
4. **Capa analítica.** Spark publica detecciones y rechazos en Parquet en el bucket privado `firms-analytics`. El `event_id` en Parquet corresponde a `_id` en MongoDB.

### Control de acceso y CAP

MongoDB autentica el tráfico entre nodos con un keyfile y exige autenticación mediante cuentas separadas. `firms_ingest` puede leer, insertar y actualizar la colección y `firms_spark` puede leerla y consultar estadísticas. MinIO reserva su cuenta administrativa para la inicialización y da a Spark acceso únicamente al bucket analítico. La configuración publica los servicios en localhost y usa la red privada de Compose para el tráfico interno. El entorno local usa HTTP para MinIO y carece de redundancia del host, del router y del almacenamiento de objetos.

La ingesta prioriza consistencia durante particiones de red. Cada escritura requiere confirmación por mayoría y utiliza el journal. Si el shard pierde el quorum, el consumidor puede dejar de confirmar escrituras hasta que se elija un primario con mayoría. El upsert por identificador determinista permite reintentar la ventana reciente o volver a cargar un CSV. La lectura de Spark usa `readConcern=majority` y materializa los registros del lote en disco local durante el procesamiento para acotar el consumo de memoria. Varias particiones de lectura pueden consultar Mongo en instantes distintos.

## Entorno local reproducible

### Requisitos

- Windows con Docker Desktop configurado para contenedores Linux, o Docker Engine con Docker Compose v2.
- `uv` para Python 3.12.
- Asignar recursos suficientes a Docker: la topología local incluye tres config servers, seis nodos de datos MongoDB, un router, Spark master/worker y MinIO.

### Preparación

Elige los comandos de tu terminal. Los bloques de PowerShell se usan en PowerShell; los bloques Bash funcionan en Linux/macOS y en zsh. Desde zsh, el script Bash se puede ejecutar con `bash scripts/prepare-env.sh`.

#### PowerShell

1. Generar o completar las credenciales locales sin reemplazar variables ya existentes:

   ```powershell
   .\scripts\prepare-env.ps1
   ```

2. Crear el entorno virtual e instalar las dependencias fijadas en `uv.lock`:

   ```powershell
   uv sync --locked
   ```

3. Descargar las imágenes fijadas en Compose e iniciar los servicios:

   ```powershell
   docker compose pull
   docker compose up -d
   ```

#### Bash (Linux/macOS/zsh)

1. Generar o completar las credenciales locales sin reemplazar variables ya existentes:

   ```bash
   bash scripts/prepare-env.sh
   ```

   El script requiere Python 3.12 o posterior disponible como `python3`. Crea `.env` si falta o agrega las variables de infraestructura ausentes, genera contraseñas aleatorias para MongoDB y MinIO, y conserva los valores que ya existían. Agrega `MAP_KEY` manualmente a `.env` si usarás el consumidor FIRMS; no se necesita para iniciar la infraestructura.

2. Crear el entorno virtual e instalar las dependencias fijadas en `uv.lock`:

   ```bash
   uv sync --locked
   ```

3. Descargar las imágenes fijadas en Compose e iniciar los servicios:

   ```bash
   docker compose pull
   docker compose up -d
   ```

En ambas plataformas, la inicialización configura los tres replica sets, registra ambos shards, distribuye la colección y crea el bucket y las cuentas de servicio. En un clon existente vuelve a ejecutar el script de preparación para añadir las nuevas contraseñas sin cambiar las anteriores.

### Servicios locales

| Servicio | Dirección desde el host | Función |
| --- | --- | --- |
| MongoDB `mongos` | `localhost:27017` (usuario y contraseña de `.env`, autenticación en `admin`) | Router hacia dos shards replicados (tres miembros de datos por shard). |
| MinIO API | `http://localhost:9000` | Almacenamiento de objetos compatible con S3 para Parquet. |
| MinIO Console | `http://localhost:9001` | Consola local para inspeccionar el bucket analítico. |
| Spark master UI | `http://localhost:8080` | Estado del clúster de procesamiento. |
| Spark worker UI | `http://localhost:8081` | Estado del worker local. |

Las interfaces se enlazan a `localhost`; las credenciales están en `.env`. El keyfile de autenticación interna de MongoDB se genera dentro de un volumen Docker y no se guarda en el repositorio. Los datos persisten en volúmenes nombrados; `docker compose down` detiene los servicios y conserva los datos.

Para revisar el estado y la inicialización:

```powershell
docker compose ps
docker compose logs mongo-config-init mongo-shard1-init mongo-shard2-init mongo-add-shards minio-init
```

El Compose fija versiones de MongoDB, Spark y MinIO. MinIO usa el espejo `dappros/minio` para desarrollo local. El inicializador utiliza el cliente `mc` incluido en esa imagen para configurar el bucket y su política.
### Extracción histórica de FIRMS

`etl/historic.py` coloca en `data/raw/firms/historic/` el archivo obtenido con **FIRMS Archive Download** y lo nombra `extraction-<timestamp-UTC>.<extensión>`. La salida local de `data/` está excluida de Git.

La orden de archivo se solicita manualmente en [FIRMS Archive Download](https://firms.modaps.eosdis.nasa.gov/download/): selecciona los productos NOAA-20 y NOAA-21, área mundial, el intervalo de fechas requerido y CSV. FIRMS procesa la solicitud y envía por correo el enlace para descargarla. Guarda el archivo descargado localmente y luego pásale la ruta al script:

```bash
uv run python etl/historic.py --archive-file "/ruta/al/archivo_firms.csv"
```

En PowerShell, por ejemplo:

```powershell
uv run python etl/historic.py --archive-file "C:\Users\usuario\Downloads\archivo_firms.csv"
```

El script de descarga manual prepara el archivo localmente. Para cargar los CSV históricos, colócalos en `data/raw/firms/VIIRS_NOAA20_SP/` y `data/raw/firms/VIIRS_NOAA21_SP/` y ejecuta:

```bash
uv run python -m etl.load_history
```

Para cargar un archivo fuera de esas carpetas, indica su producto de origen:

```bash
uv run python -m etl.load_history --product VIIRS_NOAA20_SP ./data/archivo.csv
```

Si la carga se interrumpe, vuelve a ejecutar el mismo comando. La identidad combina el producto con los valores de la fila, por lo que los registros ya confirmados no vuelven a insertarse. El cargador informa las filas leídas, insertadas, existentes y procesadas por segundo para cada CSV. Ante un formato inválido informa archivo y línea.

### Polling de datos recientes

`etl/actual.py` verifica la conexión con la cuenta `firms_ingest`. Si Mongo responde, consulta cada minuto los productos NRT de NOAA-20 y NOAA-21 en el área mundial y procesa también el primer sondeo. El `_id` determinista evita duplicar filas idénticas al reiniciar el proceso. También conserva en CSV los eventos efectivamente insertados en `data/raw/firms/actual/extraction-<inicio-UTC>.csv`. La consola informa los conteos de inserciones por satélite. Usa `--once` para ejecutar un único sondeo.

Con `MAP_KEY` configurada en `.env`, inicia el polling desde la raíz del proyecto:

```bash
uv run python etl/actual.py
```

Detén con `Ctrl+C`. Para cambiar el intervalo o el área, consulta `uv run python etl/actual.py --help`. Cada sondeo consulta hoy y ayer en UTC, incluida la primera consulta tras un reinicio. El upsert recupera las filas todavía disponibles y evita duplicar filas idénticas. La recuperación de interrupciones más largas requiere cargar adicionalmente las fechas que salieron de la ventana. Si cambia un campo de origen, MongoDB registra esa revisión con otro `_id`. [API Area de FIRMS](https://firms.modaps.eosdis.nasa.gov/api/area/).

El 2 de diciembre de 2026 se detuvo el consumidor de prueba durante aproximadamente diez minutos. Se consultó FIRMS hasta observar cuatro filas nuevas de NOAA-21 y, al reiniciar, las cuatro se encontraron en MongoDB; el siguiente sondeo no insertó filas adicionales. La prueba muestra recuperación en ese escenario concreto, no ausencia general de pérdida ni tolerancia a fallos de MongoDB.

### MongoDB → Spark → Parquet

Con los servicios activos y eventos cargados:

```bash
docker compose build spark-job
docker compose run --rm spark-job
```

El job se ejecuta bajo demanda. Cada ejecución genera una versión nueva bajo `s3://firms-analytics/versions/<inicio-UTC>/`. Spark escribe los datos tipados en `detections/acq_month=YYYY-MM/`, deja las filas con fecha o coordenadas inválidas y su motivo en `rejected/` y publica en `manifest/` los conteos de origen, detecciones, rechazos y duplicados. Usa como versión publicada solo aquella cuyo manifiesto tenga `_SUCCESS`. Las versiones anteriores permanecen disponibles para reproducir análisis sobre las mismas filas. Para una prueba puedes pasar `--output-prefix prueba-firms` con un prefijo nuevo.

Para seguir una detección, busca `event_id` de Parquet como `_id` en MongoDB. El documento contiene `raw` con los valores del CSV y, para el histórico, `source_file` y `source_line`. En Parquet, coordenadas, brillo, dimensiones y FRP se guardan como números, `acq_datetime_utc` como timestamp y `acq_date` como fecha derivada en UTC. Los documentos anteriores a este pipeline pueden carecer de `raw`, `source_kind` e `ingested_at`.

El dataset conserva la hora de adquisición y la de ingesta para que un servicio de consultas pueda servir puntos por intervalo y reproducirlos en orden de observación. El equipo acordó aplicar al futuro mapa un retraso de un día. La latencia hasta que un dato está disponible incluye la publicación de FIRMS, el sondeo y la ejecución de Spark. Los 32 CSV históricos locales abarcan del 1 al 20 de abril de 2018 para NOAA-20 y del 1 de marzo al 18 de julio de 2023 para NOAA-21. Para reproducir un año completo se requiere cargar los intervalos faltantes del año elegido.

### Pruebas del pipeline

El 16 de diciembre de 2026 la carga del primer CSV histórico insertó las 196,309 filas a 3,501 filas por segundo. Al repetir ese CSV, las 196,309 filas ya existían y se insertaron cero duplicados. En un sondeo real reciente se insertaron 36,555 detecciones de NOAA-20 y 24,397 de NOAA-21. El conteo de un sondeo corresponde a la ventana de entrada que recogió el consumidor y por sí solo no mide un caudal sostenido de la fuente.

El primer sondeo con la ventana de dos fechas UTC insertó 128,213 detecciones del 15 de diciembre y 15,925 adicionales del 16. También se verificó que la cuenta de Spark puede leer MongoDB y recibe un error de autorización al intentar escribir.

La carga completa leyó 7,721,563 registros en 32 CSV. Insertó 7,525,254 registros y reconoció como existentes los 196,309 del primer archivo cargado durante la prueba inicial.

La primera prueba de integración leyó 587,896 documentos de MongoDB y se volvieron a leer 587,896 filas de Parquet desde MinIO, con cero rechazos y cero duplicados. Se contrastó la fila 18,110 de `2018-04-06_2018-04-10.csv` con el documento Mongo y su fila Parquet. La latitud original `"47.41035"` quedó como `double`, y `2018-04-06` y `942` quedaron como el timestamp UTC `2018-04-06T09:42:00Z`. La clave que enlaza las tres etapas es `00002f8609b120b69e995588e592a60e7a6fa9c97e0fc9869649b759ba650066`.

La versión fechada `20261216T142311306160Z` se publicó y verificó en MinIO mientras seguía la carga histórica. Contiene 1,864,365 detecciones, sin rechazos ni duplicados, en las particiones `2018-04`, `2023-03` y `2026-12`.

La exportación completa publicó la versión `20261216T151353893956Z`. Se verificó el marcador `manifest/_SUCCESS` y se contaron 7,926,653 filas desde los metadatos de los archivos Parquet en MinIO, igual que en MongoDB. Los dos shards alojaban 3,967,123 y 3,959,530 documentos respectivamente. Se publicaron siete particiones mensuales, con cero rechazos y cero duplicados.

Durante la carga histórica, una consulta puntual por `_id` devolvió un documento en 41 ms según `explain`. El plan `SINGLE_SHARD` examinó una clave y un documento.

```bash
uv run python -m unittest discover -s tests -v
docker compose run --rm --no-deps -e RUN_SPARK_TESTS=1 -e PYTHONPATH=/opt/firms -v "${PWD}/tests/test_spark_normalization.py:/tmp/test_spark_normalization.py:ro" --entrypoint /opt/spark/bin/spark-submit spark-job --master "local[2]" /tmp/test_spark_normalization.py
docker compose run --rm --no-deps mongo-add-shards --verify-failover
```

La última prueba induce una elección de primario en un shard del clúster local. Escribe en una base temporal con el mismo write concern de la ingesta y comprueba que todos sus identificadores permanezcan consultables después de la elección.

En el ensayo en `shard2RS`, `shard2-2` sustituyó a `shard2-1` como primario en 1.043 segundos. Se confirmaron 200 registros antes de la elección y 200 adicionales al reintentar el primer grupo y añadir el segundo. La consulta posterior encontró los 400 identificadores esperados.

## Caudal y viabilidad del requisito de stream

La rúbrica exige un promedio mínimo de **1 evento por segundo** y permite combinar fuentes. El equipo confirmó con el profesor que la fuente elegida cumple el requisito. Para el 8 de noviembre de 2026 el equipo había reportado 119,498 detecciones mundiales de VIIRS NOAA-20 y NOAA-21, equivalentes a 1.38 detecciones por segundo en promedio ese día. La prueba de carga de MongoDB valida la capacidad del pipeline con los CSV históricos.

## Consideraciones éticas y limitaciones

Las detecciones pueden omitirse por nubosidad, humo, cobertura vegetal, tamaño o duración del fuego, e incluir otras anomalías o artefactos. Las diferencias de resolución, latencia, cobertura y confianza entre productos impiden comparar recuentos o potencia radiativa como si representaran automáticamente número de incendios, daños o riesgo humano. Las consultas y visualizaciones deben conservar el origen del satélite, el producto, las marcas temporales y la incertidumbre; no se publicarán coordenadas como confirmación de un incendio puntual sin verificación independiente. El uso de los datos respetará la atribución recomendada por [NASA FIRMS](https://www.earthdata.nasa.gov/data/tools/firms/faq).

## Plan de implementación y documentación

1. **Procesamiento:** acordar el enriquecimiento con datos estáticos de acuerdo con el análisis elegido.
2. **Visualización y resultados:** definir las cinco consultas, ejecutar el análisis, documentar resultados y preparar la presentación.

## Trabajo en equipo

Las ramas de anal?tica y mapa pueden avanzar en paralelo sobre el contrato Parquet del README. Acuerden primero los cambios que afecten tanto al consumidor como al servicio de consultas, como un renombre de campos o un cambio en la identidad de las detecciones. Despu?s de integrar un cambio compartido, revisen la autorizaci?n de MongoDB y vuelvan a ejecutar la exportaci?n a MinIO.

Conserven `.env`, los CSV descargados y los resultados generados fuera de Git. Versionen el c?digo, las consultas, los cambios de arquitectura y la evidencia de validaci?n.
