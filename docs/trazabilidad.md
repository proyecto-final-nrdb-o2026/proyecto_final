# Trazabilidad de una detección: del evento crudo a la información estratégica

Detección `96e0476581d1b1cadd36193628c5c9743d29d9a41e1a2eaa80af8f59684689c6`, versión `20261218T073455189843Z`. La misma clave es `_id` en MongoDB y `event_id` en Parquet; las etapas agregadas se enlazan por `cell_id`, fecha, país y provincia.

```
CSV FIRMS --> MongoDB firms.events --> versions/<v>/detections --> gold/<v>/detections_enriched
                                                                   --> gold/<v>/daily_cell_activity --> results/<v>/qN
```

## 1. Evento crudo (CSV de FIRMS)

Origen: `data/raw/firms/VIIRS_NOAA21_SP/2023-06-19_2023-06-23.csv`, línea 218727. Todo es texto; la fecha y la hora vienen separadas y la hora es `HHMM`.

| Campo | Valor | Tipo | Cambio |
| --- | --- | --- | --- |
| `latitude` | 52.76651 | string |  |
| `longitude` | -75.37371 | string |  |
| `bright_ti4` | 367 | string |  |
| `scan` | 0.55 | string |  |
| `track` | 0.68 | string |  |
| `acq_date` | 2023-06-22 | string |  |
| `acq_time` | 1854 | string |  |
| `satellite` | N21 | string |  |
| `instrument` | VIIRS | string |  |
| `confidence` | l | string |  |
| `version` | 2 | string |  |
| `bright_ti5` | 337.55 | string |  |
| `frp` | 1432.38 | string |  |
| `daynight` | D | string |  |
| `type` | 0 | string |  |

## 2. Verdad operativa (MongoDB `firms.events`)

Upsert idempotente con `w: majority`. El `_id` es SHA-256 del producto y la fila; fecha y hora se combinan en un `Date` BSON UTC y se agregan los metadatos de linaje.

| Campo | Valor | Tipo | Cambio |
| --- | --- | --- | --- |
| `_id` | 96e0476581d1b1cadd36193628c5c9743d29d9a41e1a2eaa80af8f59684689c6 | string | **nuevo** |
| `acq_datetime_utc` | 2023-06-22T18:54:00Z | timestamp | **nuevo** |
| `bright_ti4` | 367 | string |  |
| `bright_ti5` | 337.55 | string |  |
| `confidence` | l | string |  |
| `daynight` | D | string |  |
| `frp` | 1432.38 | string |  |
| `ingested_at` | 2026-12-18T06:50:04Z | timestamp | **nuevo** |
| `instrument` | VIIRS | string |  |
| `latitude` | 52.76651 | string |  |
| `longitude` | -75.37371 | string |  |
| `satellite` | N21 | string |  |
| `scan` | 0.55 | string |  |
| `source_file` | 2023-06-19_2023-06-23.csv | string | **nuevo** |
| `source_kind` | archive | string | **nuevo** |
| `source_line` | 218727 | int64 | **nuevo** |
| `source_product` | VIIRS_NOAA21_SP | string | **nuevo** |
| `track` | 0.68 | string |  |
| `type` | 0 | string |  |
| `version` | 2 | string |  |

## 3. Capa limpia (Parquet `versions/<v>/detections`)

Spark convierte medidas a `double`, normaliza categorías, valida coordenadas y fecha y deduplica por identidad.

| Campo | Valor | Tipo | Cambio |
| --- | --- | --- | --- |
| `event_id` | 96e0476581d1b1cadd36193628c5c9743d29d9a41e1a2eaa80af8f59684689c6 | string |  |
| `source_product` | VIIRS_NOAA21_SP | string |  |
| `source_kind` | archive | string |  |
| `source_file` | 2023-06-19_2023-06-23.csv | string |  |
| `source_line` | 218727 | int64 |  |
| `satellite` | N21 | string |  |
| `instrument` | VIIRS | string |  |
| `confidence` | l | string |  |
| `version` | 2 | string |  |
| `daynight` | D | string |  |
| `type` | 0 | int64 | **tipo:** string → int64 |
| `acq_datetime_utc` | 2023-06-22T18:54:00Z | timestamp |  |
| `ingested_at` | 2026-12-18T06:50:04Z | timestamp |  |
| `latitude` | 52.7665 | double | **tipo:** string → double |
| `longitude` | -75.3737 | double | **tipo:** string → double |
| `bright_ti4` | 367 | double | **tipo:** string → double |
| `bright_ti5` | 337.55 | double | **tipo:** string → double |
| `scan` | 0.55 | double | **tipo:** string → double |
| `track` | 0.68 | double | **tipo:** string → double |
| `frp` | 1,432.38 | double | **tipo:** string → double |
| `acq_date` | 2023-06-22 | date | **nuevo** |
| `acq_month` | 2023-06 | string | **nuevo** |

## 4. Capa gold enriquecida (`gold/<v>/detections_enriched`)

Cruce con la grilla estática de 0.1° (Natural Earth y RESOLVE Ecoregions) y reglas de negocio.

| Campo | Valor | Tipo | Cambio |
| --- | --- | --- | --- |
| `cell_id` | 5138246 | int64 | **nuevo** |
| `event_id` | 96e0476581d1b1cadd36193628c5c9743d29d9a41e1a2eaa80af8f59684689c6 | string |  |
| `source_product` | VIIRS_NOAA21_SP | string |  |
| `source_kind` | archive | string |  |
| `source_file` | 2023-06-19_2023-06-23.csv | string |  |
| `source_line` | 218727 | int64 |  |
| `satellite` | N21 | string |  |
| `instrument` | VIIRS | string |  |
| `confidence` | l | string |  |
| `version` | 2 | string |  |
| `daynight` | D | string |  |
| `type` | 0 | int64 |  |
| `acq_datetime_utc` | 2023-06-22T18:54:00Z | timestamp |  |
| `ingested_at` | 2026-12-18T06:50:04Z | timestamp |  |
| `latitude` | 52.7665 | double |  |
| `longitude` | -75.3737 | double |  |
| `bright_ti4` | 367 | double |  |
| `bright_ti5` | 337.55 | double |  |
| `scan` | 0.55 | double |  |
| `track` | 0.68 | double |  |
| `frp` | 1,432.38 | double |  |
| `acq_date` | 2023-06-22 | date |  |
| `country_iso3` | CAN | string | **nuevo** |
| `country_name` | Canada | string | **nuevo** |
| `continent` | North America | string | **nuevo** |
| `admin1_name` | Québec | string | **nuevo** |
| `biome_name` | Boreal Forests/Taiga | string | **nuevo** |
| `ecoregion_name` | Eastern Canadian Shield taiga | string | **nuevo** |
| `region_label` | Canada | string | **nuevo** |
| `frp_class` | extremo | string | **nuevo** |
| `is_vegetation_fire` | True | boolean | **nuevo** |
| `is_high_confidence` | False | boolean | **nuevo** |
| `acq_week` | 2023-06-19 | date | **nuevo** |
| `local_solar_hour` | 13.88 | double | **nuevo** |
| `acq_month` | 2023-06 | string |  |

## 5. Agregado diario por celda (`gold/<v>/daily_cell_activity`)

La detección deja de ser un punto y pasa a ser parte de un indicador diario por celda, satélite y región.

| Campo | Valor | Tipo | Cambio |
| --- | --- | --- | --- |
| `acq_date` | 2023-06-22 | date |  |
| `cell_id` | 5138246 | int64 |  |
| `satellite` | N21 | string |  |
| `region_label` | Canada | string |  |
| `country_iso3` | CAN | string |  |
| `country_name` | Canada | string |  |
| `continent` | North America | string |  |
| `admin1_name` | Québec | string |  |
| `biome_name` | Boreal Forests/Taiga | string |  |
| `ecoregion_name` | Eastern Canadian Shield taiga | string |  |
| `detections` | 219 | int64 |  |
| `day_detections` | 114 | int64 |  |
| `night_detections` | 105 | int64 |  |
| `high_confidence_detections` | 186 | int64 |  |
| `frp_sum_mw` | 12,446.44 | double |  |
| `frp_max_mw` | 1,432.38 | double |  |
| `frp_mean_mw` | 56.833 | double |  |
| `cell_lat` | 52.75 | double |  |
| `cell_lon` | -75.35 | double |  |
| `acq_month` | 2023-06 | string |  |

## 6. Información estratégica (resultados de las consultas)

**Q2 · semana de la provincia en la temporada de Canadá 2023**

| admin1_name   | week_start   |   detections |   frp_total_mw |   active_cells |   frp_moving_avg_4w |   frp_cumulative_mw | is_peak_week   |
|:--------------|:-------------|-------------:|---------------:|---------------:|--------------------:|--------------------:|:---------------|
| Québec        | 2023-06-19   |        83707 |    1,710,314.8 |            686 |           768,218.6 |         3,073,641.6 | True           |

**Q1 · posición del país en el ranking mensual**

| acq_month   |   rank_detections | country_iso3   | country_name   | continent     |   detections |   share_detections_pct |   frp_total_mw |   share_frp_pct |   rank_frp | previous_month   |   previous_rank_detections |   rank_change |
|:------------|------------------:|:---------------|:---------------|:--------------|-------------:|-----------------------:|---------------:|----------------:|-----------:|:-----------------|---------------------------:|--------------:|
| 2023-06     |                 1 | CAN            | Canada         | North America |       301118 |                   22.8 |    6,949,191.1 |            36.6 |          1 | 2023-05          |                        1.0 |           0.0 |

**Q3 · racha de persistencia de su celda (si está en el top 25)**

Sin fila para esta detección.

**Q5 · día anómalo del país (si superó z ≥ 3)**

| country_iso3   | country_name   | acq_date   |   detections |   frp_total_mw |   baseline_mean_mw |   baseline_std_mw |   history_days |   z_score |   ratio_vs_baseline |
|:---------------|:---------------|:-----------|-------------:|---------------:|-------------------:|------------------:|---------------:|----------:|--------------------:|
| CAN            | Canada         | 2023-06-22 |        28670 |      841,625.3 |          194,473.4 |         165,725.5 |             14 |       3.9 |                 4.3 |

## Lectura comparativa

| Etapa | Qué es | Qué responde |
| --- | --- | --- |
| CSV | 15 textos; `acq_time` = `1854` | Nada por sí sola: es una medición de un píxel |
| MongoDB | Documento con `_id` determinista, fecha BSON y linaje | ¿Qué se detectó, cuándo, y desde qué archivo? (consulta puntual en ms) |
| Limpia | Fila tipada; FRP `1,432.38` MW como `double` | ¿Es una observación válida y única? |
| Gold | Canada · Québec · Boreal Forests/Taiga; `frp_class` = extremo | ¿Dónde, en qué ecosistema y con qué intensidad? |
| Agregado | 219 detecciones de la celda ese día | ¿Cuánta actividad hubo en ese lugar ese día? |
| Resultado | Semana de la provincia, ranking del país y rachas | ¿Dónde y cuándo concentrar vigilancia y recursos? |
