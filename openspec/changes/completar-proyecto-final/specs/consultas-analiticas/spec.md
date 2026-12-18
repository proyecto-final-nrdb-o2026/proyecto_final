# Spec Delta

## Purpose

Generar inteligencia de negocio a partir de la capa gold mediante cinco consultas analíticas complejas, sus gráficas y un reporte que demuestre la evolución de una detección desde el evento crudo hasta la información estratégica.

## ADDED Requirements

### Requirement: Ejecución versionada de las consultas
Las consultas analíticas SHALL ejecutarse con el motor distribuido sobre una versión publicada de `gold/<v>/`. Cada consulta SHALL escribir su resultado en `results/<v>/<consulta>/` en MinIO y una copia CSV en `docs/resultados/`. El texto SQL o el código de cada consulta SHALL estar versionado en el repositorio.

#### Scenario: Ejecución completa
- **WHEN** se ejecuta el job de consultas sobre una versión gold publicada
- **THEN** existen las cinco salidas en MinIO y sus cinco CSV locales, y la consola informa filas y duración por consulta

### Requirement: Q1 Ranking mensual de países
La consulta Q1 SHALL clasificar los países de cada mes por detecciones de vegetación y por FRP total. Para cada país SHALL calcular su participación porcentual en el total mundial del mes y su posición en el mes anterior con datos. El resultado SHALL limitarse a los 10 primeros por mes.

#### Scenario: Top 10 mensual
- **WHEN** se ejecuta Q1
- **THEN** cada mes presente tiene como máximo 10 países, con rango, detecciones, FRP total, participación porcentual y rango previo (nulo si no aparecía)

### Requirement: Q2 Evolución de la temporada de incendios de Canadá 2023
La consulta Q2 SHALL producir, para Canadá entre marzo y julio de 2023, la serie semanal por provincia o territorio con detecciones, FRP total, media móvil de 4 semanas y FRP acumulado. Debe identificar la semana pico de cada provincia.

#### Scenario: Semana pico
- **WHEN** se ejecuta Q2
- **THEN** cada provincia con detecciones tiene exactamente una fila marcada como semana pico, la de mayor FRP total

### Requirement: Q3 Persistencia de focos activos
La consulta Q3 SHALL calcular, por celda de 0.1°, las rachas de días consecutivos con detecciones de vegetación. Debe reportar las 25 rachas más largas, con país, subdivisión, bioma, fecha de inicio, fecha de fin, duración y FRP acumulado. También debe reportar la duración media y máxima de racha por bioma.

#### Scenario: Racha interrumpida
- **WHEN** una celda tiene actividad los días 1, 2, 3, 5 y 6
- **THEN** Q3 registra dos rachas para esa celda, de 3 y de 2 días

### Requirement: Q4 Perfil diurno y nocturno por bioma
La consulta Q4 SHALL calcular por bioma y por indicador día/noche: número de detecciones, proporción nocturna y percentiles 50, 90 y 99 de FRP. Para cada bioma debe incluir la razón entre la mediana de FRP nocturna y la diurna.

#### Scenario: Percentiles por bioma
- **WHEN** se ejecuta Q4
- **THEN** cada bioma con detecciones diurnas y nocturnas tiene p50, p90 y p99 de FRP para ambas y su razón noche/día

### Requirement: Q5 Detección de días anómalos por país
La consulta Q5 SHALL calcular para cada país y día el z-score del FRP total frente a la media y la desviación estándar de los 14 días previos con datos. Debe reportar los días con z-score ≥ 3 y al menos 7 días de historia previa, ordenados por z-score.

#### Scenario: Historia insuficiente
- **WHEN** un país tiene menos de 7 días previos con datos
- **THEN** ese día no se evalúa como anómalo

### Requirement: Gráficas de resultados
El repositorio SHALL generar desde los CSV de resultados al menos una gráfica PNG por consulta en `assets/charts/`. Cada gráfica debe tener título, ejes con unidades, fuente (NASA FIRMS VIIRS) y la aclaración de que una detección no equivale a un incendio.

#### Scenario: Generación de gráficas
- **WHEN** se ejecuta el generador con los cinco CSV presentes
- **THEN** existen al menos cinco PNG en `assets/charts/` referenciados desde el README

### Requirement: Reporte de trazabilidad del dato
El repositorio SHALL generar un reporte en Markdown que siga un `event_id` concreto a través de todas las etapas:

1. La fila del CSV de origen.
2. El documento en MongoDB.
3. La fila en la capa limpia.
4. La fila enriquecida con sus reglas de negocio.
5. La fila agregada de `daily_cell_activity` a la que contribuye.
6. Su aparición en el resultado de al menos una consulta.

El reporte debe mostrar los tipos de cada campo y resaltar qué cambió en cada etapa.

#### Scenario: Seguimiento de una detección
- **WHEN** se genera el reporte con un `event_id` de Canadá 2023
- **THEN** el reporte muestra las seis etapas con el mismo identificador o la misma clave de agregación y lo que se agregó en cada una

#### Scenario: Identificador inexistente
- **WHEN** el `event_id` no existe en MongoDB
- **THEN** el generador termina con error y no escribe un reporte parcial
