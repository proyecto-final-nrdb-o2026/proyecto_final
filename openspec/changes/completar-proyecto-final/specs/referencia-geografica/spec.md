# Spec Delta

## Purpose

Proveer un dataset estático y reproducible que asigne a cada celda geográfica de 0.1° un país, un continente, una subdivisión de primer nivel y un bioma, para enriquecer las detecciones FIRMS con contexto de negocio.

## ADDED Requirements

### Requirement: Construcción reproducible de la grilla de referencia
El repositorio SHALL incluir un proceso que descargue desde fuentes públicas oficiales los límites de países y de subdivisiones de primer nivel (Natural Earth 1:10m) y las ecorregiones RESOLVE 2017. Con ellos SHALL construir una tabla con una fila por celda terrestre de 0.1°. La misma ejecución con las mismas fuentes SHALL producir el mismo contenido.

#### Scenario: Construcción desde cero
- **WHEN** se ejecuta la construcción sin archivos en caché
- **THEN** se descargan las fuentes, se genera la tabla de referencia y se informa el número de celdas, la cobertura por continente y las celdas sin país

#### Scenario: Reejecución con caché
- **WHEN** se ejecuta de nuevo con las fuentes ya descargadas
- **THEN** no se vuelve a descargar nada y el resultado es idéntico

### Requirement: Identificador de celda determinista
Cada celda SHALL identificarse con `cell_id = floor((lat + 90) * 10) * 3600 + floor((lon + 180) * 10)`, con latitud 90 y longitud 180 recortadas al índice máximo. La misma fórmula SHALL ser la que usa la capa analítica para unir detecciones con la referencia.

#### Scenario: Cálculo de celda
- **WHEN** una detección tiene latitud 19.42 y longitud -99.13
- **THEN** su `cell_id` es `1094 * 3600 + 808`

### Requirement: Atributos de la referencia
Cada fila SHALL contener:

- `cell_id`, `cell_lat` y `cell_lon` (centro de la celda);
- `country_iso3`, `country_name`, `continent` y `admin1_name`;
- `biome_name` y `ecoregion_name`;
- `assignment`, que indica si la celda se asignó por contención del centro (`centroide`) o por cercanía a la costa o a una frontera (`cercania`).

#### Scenario: Celda costera
- **WHEN** el centro de una celda cae en el mar a menos de 0.1° de tierra
- **THEN** la celda recibe el país más cercano con `assignment = cercania`

#### Scenario: Celda en océano abierto
- **WHEN** una celda está a más de 0.1° de cualquier país
- **THEN** no aparece en la referencia y sus detecciones quedan con país nulo en la capa analítica

### Requirement: Publicación en el almacenamiento analítico
La tabla de referencia SHALL publicarse como Parquet en `s3://firms-analytics/reference/grid_0p1/` con las credenciales de servicio de Spark. Junto a ella SHALL publicarse un archivo de metadatos con las fuentes, sus URL, sus licencias y la fecha de construcción.

#### Scenario: Publicación
- **WHEN** termina la construcción
- **THEN** la referencia y sus metadatos son legibles desde Spark en MinIO
