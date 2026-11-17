# Entrega 1 — Tom Baladrón

## 1. Objetivo final del proyecto

La integración entre el catálogo de Food.com y los relojes inteligentes permite transformar una biblioteca estática de recetas en un motor de prescripción nutricional adaptativo. El proyecto implementa un sistema analítico que predice la satisfacción y probabilidad de preparación de una receta para usuarios activos, condicionando las sugerencias al balance metabólico y fatiga acumulada en las últimas 24 horas.

* **Resultado:** Un motor de inferencia que calcula un índice de afinidad y predice la calificación (1 a 5 estrellas) de recetas candidatas. Alimenta el feed de la aplicación móvil y un planificador de comidas, descartando recetas cuya carga calórica o tiempo de preparación resulten excesivos frente al desgaste físico del usuario en el día.
* **Datos involucrados:** Se integran 522.517 recetas (metadatos de tiempo, ingredientes y nutrientes), 1.401.982 reseñas de 271.907 usuarios, 315 relojes de 300 usuarios activos (con 43.316 reseñas históricas y 2.604 reseñas directas sobre comidas preparadas), 22.106 registros de preparación efectiva, 4.840 sesiones deportivas y ~14,7 millones de mediciones biométricas (frecuencia cardíaca, pasos y calorías). Los datos transaccionales ingresan mediante peticiones web y móviles, mientras que la telemetría arriba en sincronizaciones asíncronas por lotes cuando el reloj conecta con el teléfono.
* **Operaciones:** En la capa operacional se ejecutan transacciones ACID de baja latencia para registrar comidas, consultar perfiles y almacenar reseñas. En la capa analítica se procesan series de tiempo continuas con agregaciones en ventanas móviles (gasto energético en 24 horas y 7 días), se cruzan recetas preparadas con calificaciones para entrenar modelos predictivos de regresión y ranking, y se generan recomendaciones por lotes.
* **Exigencias:** La app exige latencias inferiores a 200 ms en transacciones operacionales. El pipeline analítico y reentrenamiento de modelos tolera ejecuciones batch nocturnas de hasta 45 minutos, mientras que la consulta interactiva de recomendaciones en el feed móvil exige respuesta en menos de 500 ms. El almacenamiento operacional no tolera pérdidas ni inconsistencias (garantías ACID estrictas). La capa analítica tolera valores nulos en sensores de pulso (2,24% en datos reales) y aplica reprocesamiento idempotente ante datos desfasados.
* **Recursos:** Equipo de dos ingenieros de datos y un científico de datos sobre nube con cómputo desacoplado del almacenamiento: almacenamiento de objetos para el lago crudo, base relacional administrada para OLTP, y Lakehouse con Delta Lake sobre Parquet para analítica. Para pruebas locales se utiliza DuckDB, manteniendo compatibilidad con Apache Spark ante escalamiento horizontal. Costo mensual estimado de infraestructura piloto: 200 a 300 USD.

## 2. Fuentes y modo de recepción de datos

* **Recetas (`recipes.parquet`):** Catálogo de 522.517 registros. Combina atributos estructurados (identificadores, tiempos, porciones, calorías, proteínas, grasas y carbohidratos) con listas complejas (ingredientes e instrucciones). Crecimiento estimado: 2.000 a 5.000 recetas mensuales. Recepción por lotes mensuales o ingesta editorial vía API interna (latencia tolerable de horas). Problemas esperados: duraciones ISO 8601 mal formateadas o tiempos nulos. Aplica Schema-on-write en el catálogo operacional y Schema-on-read en la capa analítica para operar sobre listas sin rigidez relacional.
* **Reseñas (`reviews.parquet`):** Calificaciones de 0 a 5 estrellas y comentarios de usuarios (1.401.982 registros). Crecimiento proyectado: 20.000 a 40.000 reseñas mensuales. Recepción mediante transacciones OLTP en línea desde la app (latencia requerida < 200 ms). Problemas esperados: duplicados por reintentos de red y calificaciones fuera de rango. Requiere Schema-on-write estricto para impedir datos huérfanos.
* **Dispositivos (`dispositivos.csv`):** 315 relojes vinculados a 300 usuarios. Crecimiento de decenas a cientos mensuales. Recepción transaccional al emparejar hardware vía Bluetooth/OAuth. Presenta cambios de reloj por usuario (15 casos registrados con desvinculación previa) y nombres heterogéneos de zonas horarias. Exige Schema-on-write.
* **Comidas (`comidas.csv`):** Registro de 22.106 preparaciones efectivas. Crecimiento de 10.000 a 15.000 registros mensuales. Recepción por transacciones en línea en la app móvil. Problema crítico detectado: 48 recetas registradas no existen en el catálogo maestro, además de duplicados por reintentos. Aplica Schema-on-write para validar claves foráneas.
* **Sesiones (`sesiones.jsonl`):** 4.840 bloques de ejercicio (caminar, correr, bicicleta, fuerza). Recepción como eventos asíncronos vía API al finalizar la actividad. Presenta distancias nulas en fuerza e inconsistencias en duraciones. Se ingesta bajo Schema-on-read en el lago y se tipa en la capa analítica.
* **Mediciones continuas (`mediciones/`):** Telemetría de alta frecuencia (~14,7 millones de registros en 1.449 archivos horarios por momento de recepción). Crecimiento: ~7,35 millones de registros mensuales para la cohorte actual. Recepción en lotes asíncronos al sincronizar el reloj. Problemas graves: desfase de horas entre medición y recepción, duplicados por reintentos HTTP, 2,24% de nulos en frecuencia cardíaca, y disparidad absoluta de esquemas entre fabricantes (Pulso S usa `device_id`, marcas ISO 8601, `frecuencia_cardiaca`, `pasos`, `calorias`, mientras que FitBand 2 usa `dev`, epoch ms, `fc`, `steps`, `kcal`).

**Estrategia de esquemas:** La telemetría exige Schema-on-read. Imponer Schema-on-write en la puerta de entrada rechazaría los paquetes de FitBand 2 por diferencias de claves y tipos, perdiendo datos irreversibles. Almacenar el dato crudo en almacenamiento de objetos permite absorber cualquier carga y posterga la normalización al pipeline analítico.

## 3. Estructura de los datos

### 3.1. Nivel operacional (OLTP)
Se utiliza un modelo relacional en PostgreSQL. El patrón de acceso se basa en transacciones ACID de grano fino (una o pocas filas por petición), búsquedas por clave primaria con índices B-Tree en milisegundos, y control de integridad referencial estricto.

* **Tablas principales:** `usuarios` (`usuario_id` PK, `nombre`, `email`, `zona_horaria`), `recetas` (`receta_id` PK, `nombre`, `autor_id`, `tiempo_total_min`, `calorias`, `proteinas`, `calificacion_promedio`, `cantidad_resenas`), `dispositivos` (`dispositivo_id` PK, `usuario_id` FK, `modelo`, `fecha_vinculacion`, `fecha_desvinculacion`, `activo`), `comidas_registradas` (`comida_id` PK, `usuario_id` FK, `receta_id` FK, `fecha_hora`, `porciones`) y `resenas` (`resena_id` PK, `receta_id` FK, `usuario_id` FK, `calificacion`, `texto_resena`, `fecha_envio`, `UNIQUE(usuario_id, receta_id)`).

#### Regla de integridad transaccional
La inserción de una reseña debe actualizar atómicamente el promedio y conteo en `recetas` evitando calificaciones duplicadas:

```sql
BEGIN TRANSACTION
INSERT INTO resenas (resena_id, receta_id, usuario_id, calificacion, texto_resena, fecha_envio)
VALUES (nextval('secuencia_resenas'), 105893, 64203, 5, 'Excelente receta tras correr', NOW())

UPDATE recetas
SET cantidad_resenas = cantidad_resenas + 1,
    calificacion_promedio = ((calificacion_promedio * cantidad_resenas) + 5) / (cantidad_resenas + 1)
WHERE receta_id = 105893
COMMIT
```

*Justificación:* Sin transacción, una falla tras insertar la reseña dejaría el catálogo con un promedio y contador desactualizados. Si ocurre un reintento no controlado, el promedio se alteraría sin respaldo en las reseñas. La frontera transaccional asegura atomicidad y aislamiento: ambas operaciones persisten juntas o ninguna lo hace.

```mermaid
erDiagram
    USUARIOS ||--o{ DISPOSITIVOS : vincula
    USUARIOS ||--o{ COMIDAS_REGISTRADAS : registra
    USUARIOS ||--o{ RESENAS : publica
    RECETAS ||--o{ COMIDAS_REGISTRADAS : preparada_en
    RECETAS ||--o{ RESENAS : evaluada_en

    USUARIOS {
        int usuario_id PK
        string nombre
        string email
        string zona_horaria
    }
    DISPOSITIVOS {
        string dispositivo_id PK
        int usuario_id FK
        string modelo
        timestamp fecha_vinculacion
        boolean activo
    }
    RECETAS {
        int receta_id PK
        string nombre
        int autor_id
        int tiempo_total_min
        float calorias
        float proteinas
        float calificacion_promedio
        int cantidad_resenas
    }
    COMIDAS_REGISTRADAS {
        string comida_id PK
        int usuario_id FK
        int receta_id FK
        timestamp fecha_hora
        int porciones
    }
    RESENAS {
        int resena_id PK
        int receta_id FK
        int usuario_id FK
        int calificacion
        string texto_resena
        timestamp fecha_envio
    }
```

### 3.2. Nivel analítico (OLAP)
Se diseña un modelo en estrella centrado en la tabla de hechos `hechos_evaluacion_consumo`.

* **Granularidad:** Una fila por cada evento de evaluación o preparación de una receta por parte de un usuario con reloj inteligente.
* **Claves y medidas:** Claves foráneas hacia `dim_fecha`, `dim_usuario`, `dim_receta` y `dim_dispositivo`. Medidas: `calificacion_otorgada` (1 a 5 o NULL), `porciones_preparadas`, `calorias_consumidas_estimadas`, `gramos_proteina_consumidos`, `pasos_acumulados_24h` (telemetría previa al evento), `calorias_gastadas_24h` y `minutos_ejercicio_24h`.
* **Dimensiones:** `dim_usuario` (`usuario_id` PK, `zona_horaria`, `antiguedad_dias`, `segmento_actividad`), `dim_receta` (`receta_id` PK, `categoria`, `tiempo_preparacion_min`, `calorias_porcion`, `contenido_proteico_g`, `indice_complejidad`), `dim_fecha` (`fecha_id` PK YYYYMMDD, `fecha`, `dia_semana`, `es_fin_de_semana`, `mes`, `anio`) y `dim_dispositivo` (`dispositivo_id` PK, `modelo`, `fabricante`, `intervalo_muestreo_seg`).
* **Ubicación física y formato:** Arquitectura Lakehouse. Los datos crudos persisten en almacenamiento de objetos (Data Lake). La capa analítica curada reside en el mismo almacenamiento bajo tablas Delta Lake en formato columnar Parquet. Parquet agrupa los datos por columnas con compresión por bloques y codificación por diccionario. Por ello, las consultas analíticas que agregan solo métricas de interés leen únicamente las columnas requeridas, reduciendo el I/O en disco en más de un 80% frente a formatos de filas.
* **Organización y particionamiento:** La tabla de hechos se particiona por `fecha_id` (año-mes). Permite poda de particiones (*partition pruning*): los pipelines que analizan ventanas temporales (ej. último mes) descartan los directorios ajenos sin abrirlos, evitando el escaneo innecesario de almacenamiento.

## 4. Consultas de ejemplo y justificación

### Q1 · OLTP (Escritura de preparación de comida)
Registra la preparación de una receta en la app móvil.
```sql
BEGIN TRANSACTION
INSERT INTO comidas_registradas (comida_id, usuario_id, receta_id, fecha_hora, porciones)
VALUES ('C00022107', 64203, 105893, NOW(), 2)
COMMIT
```
*Justificación:* Toca 1 fila. Escritura. Frecuencia alta (picos en almuerzo y cena). Latencia < 50 ms. Concurrencia masiva. Optimización: clave primaria en `comida_id` e índice B-Tree en `(usuario_id, receta_id)`.

### Q2 · OLTP (Lectura de perfil y reloj activo)
Carga los datos del usuario al abrir la app.
```sql
SELECT u.nombre, u.zona_horaria, d.dispositivo_id, d.modelo 
FROM usuarios u
LEFT JOIN dispositivos d ON u.usuario_id = d.usuario_id AND d.activo = TRUE 
WHERE u.usuario_id = 64203
```
*Justificación:* Toca 1 a 2 filas por búsqueda indexada. Solo lectura. Frecuencia continua por apertura de app. Latencia < 20 ms. Concurrencia muy alta. Optimización: índice B-Tree en `usuario_id` y caché de sesión en memoria.

### Q3 · OLTP (Reemplazo atómico de reloj)
Desvincula un dispositivo y asocia uno nuevo en una transacción.
```sql
BEGIN TRANSACTION
UPDATE dispositivos SET activo = FALSE, fecha_desvinculacion = NOW() WHERE usuario_id = 55882 AND activo = TRUE
INSERT INTO dispositivos (dispositivo_id, usuario_id, modelo, fecha_vinculacion, activo)
VALUES ('W00026', 55882, 'FitBand 2', NOW(), TRUE)
COMMIT
```
*Justificación:* Modifica 2 filas. Lectura y escritura. Frecuencia baja. Latencia < 100 ms. Concurrencia baja. Optimización: claves primarias y bloqueos por fila.

### Q4 · OLAP (Extracción para scoring de recetas según desgaste)
Responde al objetivo analítico correlacionando gasto calórico previo (`calorias_gastadas_24h`), tiempo de cocina y calificación:
```sql
SELECT r.categoria,
       CASE WHEN h.calorias_gastadas_24h > 600 THEN 'Alto'
            WHEN h.calorias_gastadas_24h > 300 THEN 'Medio' ELSE 'Bajo' END AS desgaste,
       AVG(h.calificacion_otorgada) AS calificacion_media, 
       AVG(r.tiempo_preparacion_min) AS tiempo_medio, 
       COUNT(*) AS total_preparaciones
FROM hechos_evaluacion_consumo h
JOIN dim_receta r ON h.receta_id = r.receta_id 
JOIN dim_fecha f ON h.fecha_id = f.fecha_id
WHERE f.anio = 2008 
GROUP BY 1, 2 
HAVING COUNT(*) >= 30 
ORDER BY 1, calificacion_media DESC
```
*Justificación:* Escanea cientos de miles a millones de filas. Solo lectura con agregaciones intensivas. Frecuencia diaria/semanal. Latencia de segundos a minutos. Concurrencia baja. Optimización: almacenamiento columnar Parquet y poda por `anio`.

### Q5 · OLAP (Consumo de recetas proteicas según actividad deportiva)
Evalúa la adopción de recetas según el segmento de actividad habitual del usuario:
```sql
SELECT u.segmento_actividad, f.mes, 
       COUNT(DISTINCT h.usuario_id) AS usuarios_activos,
       AVG(h.gramos_proteina_consumidos) AS proteina_prom, 
       SUM(h.porciones_preparadas) AS total_comidas
FROM hechos_evaluacion_consumo h
JOIN dim_usuario u ON h.usuario_id = u.usuario_id 
JOIN dim_fecha f ON h.fecha_id = f.fecha_id
GROUP BY 1, 2 
ORDER BY 2, 1
```
*Justificación:* Análisis histórico masivo. Solo lectura. Frecuencia mensual. Latencia de minutos. Prioridad en throughput analítico. Optimización: proyección estricta de columnas y vistas precalculadas.

### Q6 · Consulta en la frontera (Balance calórico del día en curso en tiempo real)
```sql
SELECT :uid AS usuario_id,
       (SELECT COALESCE(SUM(calorias), 0) FROM mediciones_dia_actual WHERE dispositivo_id = :dev) AS gastadas_hoy,
       (SELECT COALESCE(SUM(c.porciones * r.calorias), 0) FROM comidas_registradas c
        JOIN recetas r ON c.receta_id = r.receta_id WHERE c.usuario_id = :uid AND DATE(c.fecha_hora) = CURRENT_DATE) AS consumidas_hoy
```
*Discusión y solución:* Esta consulta posee requerimiento de consumo OLTP (solicitada por el usuario en la app, latencia < 200 ms, alta concurrencia), pero cálculo OLAP (agrega cientos de mediciones de telemetría y comidas del día). Ejecutarla en la base operacional generaría bloqueos y saturación de CPU, mientras que en el Lakehouse tardaría segundos. Se resuelve desacoplándola mediante una Serving Layer en memoria (Redis). El proceso de ingesta actualiza de forma asíncrona contadores diarios por usuario, permitiendo lecturas clave-valor en < 5 ms sin competir con las transacciones operacionales.

## 5. Arquitectura inicial de la plataforma

La plataforma integra cinco capacidades desacopladas:
1. **Fuentes:** Relojes (Pulso S, FitBand 2), app móvil/web y catálogo Food.com.
2. **Recepción:** API Gateway síncrono para operaciones web y buffer asíncrono para telemetría.
3. **Almacenamiento:** PostgreSQL (ACID) para OLTP, junto con Data Lake para telemetría cruda y Delta Lake en Parquet para analítica.
4. **Procesamiento:** Pipeline de normalización, limpieza y modelamiento dimensional (DuckDB en piloto, Spark a escala).
5. **Consumo:** Serving Layer en memoria (Redis) para tiempo real, motor de inferencia ML y vistas analíticas.

*(Consulte la carpeta `anexos/` para los diagramas conceptuales, mindmaps y matrices técnicas).*
