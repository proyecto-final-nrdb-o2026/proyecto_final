# Spec Delta

## Purpose

Transformar las detecciones limpias de la capa Parquet en información de negocio: enriquecerlas con contexto geográfico y aplicar reglas de clasificación y agregación que faciliten las consultas masivas.

## ADDED Requirements

### Requirement: Fuente versionada y trazable
El job gold SHALL leer una versión publicada de `versions/<v>/detections`, es decir, una con `manifest/_SUCCESS`. Por defecto SHALL tomar la más reciente y SHALL aceptar una versión explícita. La salida SHALL escribirse en `gold/<v>/` con el mismo identificador de versión. No SHALL sobrescribir una salida existente.

#### Scenario: Versión por defecto
- **WHEN** se ejecuta el job sin indicar versión
- **THEN** procesa la versión más reciente con `_SUCCESS` y escribe en `gold/<esa versión>/`

#### Scenario: Salida existente
- **WHEN** ya existe `gold/<v>/manifest/_SUCCESS`
- **THEN** el job termina con error sin modificar los datos

### Requirement: Detecciones enriquecidas
El job SHALL producir `detections_enriched`, particionado por `acq_month`. Debe contener todas las columnas de la capa limpia más `cell_id`, los atributos de la referencia geográfica y las columnas de negocio. El número de filas SHALL ser igual al de la versión de origen; las detecciones sin celda de referencia conservan los atributos geográficos nulos.

#### Scenario: Conservación de filas
- **WHEN** termina el job
- **THEN** el manifiesto registra filas de entrada, filas enriquecidas y filas sin país, con entrada igual a enriquecidas

#### Scenario: Detección en el océano
- **WHEN** una detección cae en una celda ausente de la referencia
- **THEN** aparece en `detections_enriched` con `country_iso3` nulo y `region_label = "Océano / sin país"`

### Requirement: Clasificación de intensidad, confianza y tiempo
Cada detección enriquecida SHALL incluir:

- `frp_class`: `bajo` si FRP < 5 MW, `moderado` si va de 5 a < 50, `alto` si va de 50 a < 500, `extremo` si es ≥ 500, y `sin_dato` si es nulo.
- `is_high_confidence`: verdadero si `confidence` es `n` o `h` (`nominal` o `high`).
- `acq_week`: inicio de la semana ISO en UTC.
- `local_solar_hour`: hora UTC + longitud/15, en módulo 24.

#### Scenario: Clasificación de FRP
- **WHEN** una detección tiene `frp = 50`
- **THEN** su `frp_class` es `alto`

#### Scenario: Confianza baja
- **WHEN** una detección tiene `confidence = l`
- **THEN** `is_high_confidence` es falso

### Requirement: Identificación de incendios de vegetación
Cada detección enriquecida SHALL incluir `is_vegetation_fire`: verdadero si `type = 0`; falso si `type` vale 1, 2 o 3. Si `type` es nulo, como en NRT, es verdadero salvo que la celda pertenezca al conjunto de fuentes no vegetales conocidas: celdas donde la mayoría de las detecciones SP tienen `type` 1, 2 o 3.

#### Scenario: Fuente fija histórica
- **WHEN** una detección SP tiene `type = 2`
- **THEN** `is_vegetation_fire` es falso

#### Scenario: Fuente fija conocida en NRT
- **WHEN** una detección NRT sin `type` cae en una celda donde la mayoría de las detecciones SP tienen `type` 1, 2 o 3
- **THEN** `is_vegetation_fire` es falso

#### Scenario: Celda sin historial SP
- **WHEN** una detección NRT sin `type` cae en una celda sin detecciones SP
- **THEN** `is_vegetation_fire` es verdadero

### Requirement: Agregado diario por celda
El job SHALL producir `daily_cell_activity`, con una fila por `acq_date`, `cell_id` y `satellite`. Cada fila incluye los atributos geográficos y, sobre detecciones de vegetación: total de detecciones, detecciones diurnas, detecciones nocturnas, detecciones de alta confianza, suma de FRP, FRP máximo y FRP medio.

#### Scenario: Consistencia con el detalle
- **WHEN** se suman las detecciones de `daily_cell_activity`
- **THEN** el total es igual al número de detecciones con `is_vegetation_fire = true` en `detections_enriched`

### Requirement: Agregado diario por país
El job SHALL producir `daily_country_activity`, con una fila por `acq_date`, `country_iso3` y `satellite`. Cada fila incluye detecciones, FRP total, celdas activas distintas y detecciones de clase `alto` o `extremo`.

#### Scenario: Celdas activas
- **WHEN** un país tiene detecciones en 12 celdas distintas en un día
- **THEN** su fila de ese día registra `active_cells = 12`

### Requirement: Manifiesto de la capa gold
El job SHALL publicar `gold/<v>/manifest/` con:

- versión de origen, filas por tabla y filas sin país;
- distribución por `frp_class`;
- detecciones excluidas por no ser de vegetación;
- marca `_SUCCESS`.

#### Scenario: Manifiesto publicado
- **WHEN** el job termina correctamente
- **THEN** existe `gold/<v>/manifest/_SUCCESS` con todos esos conteos
