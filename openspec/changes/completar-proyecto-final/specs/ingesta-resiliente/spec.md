# Spec Delta

## Purpose

Garantizar que la capa de ingesta en MongoDB funcione como verdad operativa resiliente, con un consumidor que se recupera solo y con evidencia reproducible de caudal sin pérdida, de failover y de consultas puntuales de baja latencia.

## ADDED Requirements

### Requirement: Consumidor con reinicio automático
El consumidor de FIRMS NRT SHALL poder ejecutarse como servicio del entorno Compose con una política de reinicio automático. Al reiniciarse, SHALL recuperar la ventana reciente sin duplicar detecciones. Además, SHALL autenticarse con la cuenta `firms_ingest` y nunca con la cuenta administrativa.

#### Scenario: El proceso del consumidor termina inesperadamente
- **WHEN** el contenedor del consumidor se detiene con `docker kill` mientras el clúster está sano
- **THEN** Docker lo vuelve a iniciar sin intervención manual
- **AND** el siguiente sondeo inserta solo las filas que no existían en `firms.events`

#### Scenario: MongoDB no está disponible al arrancar
- **WHEN** el consumidor inicia y `mongos` todavía no responde
- **THEN** el proceso termina con un código distinto de cero y la política de reinicio lo vuelve a intentar hasta que Mongo responda

### Requirement: Prueba de carga reproducible sin pérdida
El repositorio SHALL incluir una prueba de carga ejecutable que reproduzca filas reales de FIRMS hacia una base temporal del clúster. La prueba SHALL usar el mismo write concern que la ingesta, a una tasa configurable expresada como múltiplo del caudal real de 1.38 eventos/s. Debe informar enviados, confirmados, presentes al final, duplicados y throughput.

#### Scenario: Carga sostenida a cien veces el caudal real
- **WHEN** se ejecuta la prueba a 100× durante al menos 60 segundos
- **THEN** el conteo final de documentos en la base temporal es igual al número de eventos únicos enviados
- **AND** el reporte registra cero eventos perdidos y cero duplicados

#### Scenario: Carga a máxima velocidad
- **WHEN** se ejecuta la prueba sin límite de tasa
- **THEN** el reporte incluye el throughput máximo sostenido en eventos por segundo y la latencia p50/p95/p99 por lote

#### Scenario: Carga operativa y analítica simultánea
- **WHEN** la prueba a 100× corre al mismo tiempo que un job Spark lee `firms.events`
- **THEN** el reporte registra cero pérdidas y el throughput y la latencia p95 de esa ejecución junto a los de una ejecución sin Spark

#### Scenario: Limpieza
- **WHEN** la prueba termina, con éxito o con error
- **THEN** la base temporal se elimina y `firms.events` no se modifica

### Requirement: Prueba de caos con recuperación automática
El repositorio SHALL incluir una prueba que, con la carga en curso, detenga abruptamente el nodo primario de un shard. La prueba SHALL verificar que el clúster elige un nuevo primario sin intervención y que no se pierde ningún evento confirmado.

#### Scenario: Caída del primario durante la carga
- **WHEN** se ejecuta `docker stop` sobre el primario actual de un shard mientras corre la prueba de carga
- **THEN** un secundario se elige como primario y la carga continúa tras reintentar
- **AND** el conteo final coincide con los eventos únicos enviados
- **AND** el reporte registra el tiempo hasta el nuevo primario y los reintentos realizados

#### Scenario: Reincorporación del nodo caído
- **WHEN** el nodo detenido vuelve a iniciarse
- **THEN** se reincorpora al replica set como secundario y se sincroniza

### Requirement: Consultas operativas de baja latencia
El repositorio SHALL incluir consultas operativas puntuales sobre `firms.events` ejecutadas con la cuenta `firms_ingest`. Para cada consulta SHALL reportar la latencia medida, el plan (shard único o broadcast) y las claves y documentos examinados.

#### Scenario: Búsqueda por identificador
- **WHEN** se consulta una detección por `_id`
- **THEN** el plan es de shard único, examina una clave y responde en menos de 50 ms en el entorno local

#### Scenario: Detecciones recientes de un producto
- **WHEN** se consultan las detecciones de un producto en un intervalo de `acq_datetime_utc`
- **THEN** el plan usa el índice `source_product + acq_datetime_utc`

### Requirement: Evidencia versionada
Cada prueba de carga, caos y consultas operativas SHALL escribir su reporte en `docs/evidencia/` en un formato legible. El reporte SHALL incluir la fecha UTC y los parámetros usados. Ningún reporte SHALL contener contraseñas, `MAP_KEY` ni URL con credenciales.

#### Scenario: Reporte generado
- **WHEN** termina una prueba
- **THEN** existe un archivo nuevo en `docs/evidencia/` con sus resultados y sin secretos
