# Anexos Técnicos · Entrega 1
**Autor:** Tom Baladrón

---

## 1. Mindmap Conceptual de la Arquitectura
```mermaid
mindmap
  root((Plataforma de Datos))
    1. Fuentes
      Relojes Pulso S
      Relojes FitBand 2
      App Movil
      Web Food.com
    2. Recepcion
      API REST Sincrona
      Buffer Asincrono
      Cola de Mensajes
    3. Almacenamiento
      Operacional OLTP PostgreSQL
      Lago Crudo Object Storage
      Tablas Curadas Delta Lake Parquet
    4. Procesamiento
      Normalizacion Lexica
      Control de Calidad
      Modelamiento Dimensional
      Motor DuckDB y Spark
    5. Consumo
      Serving Layer Redis
      Inferencia ML Scoring
      Feed App Movil
      Dashboards Analiticos
```

---

## 2. Diagrama de Flujo Arquitectónico por Capacidades
```mermaid
flowchart LR
    F1[Relojes Wearables] -->|Sync asincrono| R1[Buffer Ingesta]
    F2[App Movil / Web] -->|Transacciones| R2[API Gateway]
    F3[Catalogo Food.com] -->|Batch mensual| R2

    R1 -->|Schema-on-read| A2[(Data Lake S3)]
    R2 -->|Escritura ACID| A1[(PostgreSQL OLTP)]

    A1 -.->|Sync diario| A2
    A2 -->|Limpieza| P1[DuckDB / Spark]
    P1 -->|Parquet Columnar| A3[(Delta Lake Gold)]

    A3 --> C2[Inferencia ML]
    A3 --> C3[Dashboards OLAP]
    R1 -.->|Stream updates| C1[Serving Redis]
    A3 -.->|Precalculo| C1
    C1 --> C4[Feed App Movil]
```

---

## 3. Diagrama Entidad-Relación Operacional (PostgreSQL)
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

---

## 4. Mindmap del Modelo Dimensional (Esquema en Estrella)
```mermaid
mindmap
  root((Hechos Evaluacion Consumo))
    Dimensiones
      dim_usuario
        usuario_id
        zona_horaria
        antiguedad_dias
        segmento_actividad
      dim_receta
        receta_id
        categoria
        tiempo_preparacion_min
        calorias_porcion
        contenido_proteico_g
        indice_complejidad
      dim_fecha
        fecha_id YYYYMMDD
        fecha
        dia_semana
        es_fin_de_semana
        mes
        anio
      dim_dispositivo
        dispositivo_id
        modelo
        fabricante
        intervalo_muestreo_seg
    Medidas
      calificacion_otorgada
      porciones_preparadas
      calorias_consumidas_estimadas
      gramos_proteina_consumidos
      pasos_acumulados_24h
      calorias_gastadas_24h
      minutos_ejercicio_24h
```

---

## 5. Síntesis de Fuentes y Consultas
| Ítem | Clase | Registros | Operación | Latencia | Aceleración Arquitectónica |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Recetas** | Catálogo | 522.517 | Batch mensual | Horas | Schema-on-write OLTP / Parquet analítico |
| **Reseñas** | Interacción | 1.401.982 | Transacción OLTP | < 200 ms | Índice B-Tree en FKs y restricción UNIQUE |
| **Mediciones** | Telemetría | ~14,7 M | Sync asíncrono | Minutos | Schema-on-read en lago, normalización batch |
| **Q1 (Comida)** | OLTP | 1 fila | Escritura | < 50 ms | Clave primaria indexada y B-Tree en FKs |
| **Q2 (Perfil)** | OLTP | 1 a 2 filas | Lectura | < 20 ms | B-Tree primario en usuario_id y caché sesión |
| **Q3 (Reloj)** | OLTP | 2 filas | Escritura | < 100 ms | Transacción ACID con bloqueo a nivel de fila |
| **Q4 (Scoring)** | OLAP | Millones | Lectura / Agregación | Segundos | Almacenamiento columnar Parquet y poda por año |
| **Q5 (Adopción)** | OLAP | Cientos de miles | Lectura / Agregación | Minutos | Proyección de columnas y vistas analíticas |
| **Q6 (Balance)** | Frontera | Cientos (día) | Agregación puntual | < 200 ms | Serving Layer en memoria Redis (< 5 ms) |
