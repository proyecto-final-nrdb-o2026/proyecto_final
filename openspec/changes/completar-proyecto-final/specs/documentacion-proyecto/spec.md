# Spec Delta

## Purpose

Definir el contenido obligatorio del README como entregable formal del proyecto, de modo que cubra cada criterio de la rúbrica del curso con evidencia verificable dentro del repositorio.

## ADDED Requirements

### Requirement: Descripción del stream por pregunta de la rúbrica
El README SHALL contener una sección identificable para cada pregunta de la rúbrica sobre el stream, además de los enlaces a la API y su documentación:

- Resumen
- Origen y autoría
- Diccionario de datos
- Variables cuantitativas
- Variables cualitativas
- Texto no estructurado
- Series temporales
- Consideraciones éticas

#### Scenario: Revisión de la etapa 1
- **WHEN** un evaluador busca cada pregunta de la etapa 1 en la tabla de contenidos del README
- **THEN** encuentra un encabezado propio para cada una con una respuesta específica a FIRMS VIIRS

### Requirement: Diccionario completo de campos
El diccionario de datos SHALL describir los atributos de origen y también los campos que agrega el pipeline en cada capa (operativa, limpia, gold y referencia), con tipo, unidad y capa.

#### Scenario: Campo derivado
- **WHEN** se busca `frp_class` o `ingested_at` en el diccionario
- **THEN** aparece con definición, tipo y capa en la que existe

### Requirement: Arquitectura, CAP y seguridad justificadas
El README SHALL incluir:

- el diagrama de arquitectura de extremo a extremo;
- una tabla CAP por componente con la prioridad elegida y su justificación técnica;
- la explicación del trade-off entre escritura rápida y durabilidad;
- el modelo de control de acceso por cuenta y permiso;
- las limitaciones de seguridad del entorno local.

#### Scenario: Revisión de la etapa 2
- **WHEN** un evaluador revisa la sección de arquitectura
- **THEN** ve el diagrama, la prioridad CAP de MongoDB, Spark y MinIO con su justificación, y una tabla de cuentas con sus permisos

### Requirement: Evidencia de ingesta
El README SHALL resumir los resultados de las pruebas de carga, caos y consultas operativas, con sus cifras y un enlace a los reportes de `docs/evidencia/`. Debe incluir los comandos para reproducirlas.

#### Scenario: Revisión de la etapa 3
- **WHEN** un evaluador busca la garantía de caudal y la resiliencia
- **THEN** encuentra cifras medidas, el comando para reproducirlas y el enlace al reporte completo

### Requirement: Documentación del procesamiento
El README SHALL describir los jobs de limpieza, enriquecimiento y gold con un diagrama, las fuentes estáticas con su licencia, las reglas de negocio y el esquema de cada tabla de salida.

#### Scenario: Revisión de la etapa 4
- **WHEN** un evaluador busca el enriquecimiento
- **THEN** encuentra qué datasets se cruzaron, cómo se unen y qué columnas agregan

### Requirement: Hallazgos y trazabilidad
El README SHALL incluir, para cada una de las cinco consultas:

- la pregunta de negocio;
- un fragmento de la consulta;
- su gráfica;
- la interpretación técnica;
- su impacto en los objetivos del proyecto.

También SHALL incluir el análisis de trazabilidad del dato, de evento crudo a información estratégica.

#### Scenario: Revisión de la etapa 5
- **WHEN** un evaluador lee la sección de resultados
- **THEN** encuentra cinco hallazgos con gráfica e interpretación y una tabla comparativa de una detección a través de todas las capas

### Requirement: Redacción final y correcta
El README SHALL estar en español, codificado en UTF-8 sin caracteres corruptos y sin lenguaje de borrador o de planificación pendiente. Debe incluir la lista de integrantes y una tabla de contenidos.

#### Scenario: Revisión de forma
- **WHEN** se busca `?` dentro de palabras o frases como "alcance preliminar" o "acordar el enriquecimiento"
- **THEN** no hay coincidencias
