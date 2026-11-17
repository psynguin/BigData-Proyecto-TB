# Datos del Proyecto · Instrucciones de Obtención y Disposición Local

Este directorio documenta la estructura esperada y las directrices para la descarga y ubicación de los datos del proyecto, conforme a lo establecido en la sección 2.2 del enunciado.

> **Importante:** Siguiendo las pautas de control de versiones y tamaño de repositorios, **los archivos de datos crudos NO se suben a Git**. Deben descargarse localmente según las instrucciones a continuación.

---

## 1. Obtención de los Datos

1. Ingrese a la plataforma **Canvas** del curso *INF3862 Plataformas Big Data para Data Science*.
2. Descargue el archivo comprimido del dataset (`datos_proyecto_INF3862.zip`).
3. Descomprima el archivo directamente en la raíz de su espacio de trabajo o enlace su contenido en la carpeta `datos/` respetando la siguiente estructura de carpetas:

```
datos/
├── foodcom/
│   ├── recipes.parquet       # 522.517 recetas culinarias con ingredientes y nutrición
│   └── reviews.parquet       # 1.401.982 reseñas y calificaciones de usuarios
└── wearable/
    ├── dispositivos.csv      # Maestro de 315 relojes vinculados a usuarios
    ├── comidas.csv           # 22.106 preparaciones registradas desde la app
    ├── sesiones.jsonl        # 4.840 sesiones deportivas categorizadas
    ├── LEEME.md              # Diccionario de datos del wearable
    └── mediciones/           # Telemetría de sensores por AAAA-MM-DD/HH.jsonl.gz (1.449 archivos)
```

---

## 2. Selección de Muestra para Desarrollo Local (E2)

Para las pruebas locales en DuckDB o Pandas durante la Entrega 2, se recomienda trabajar con una muestra acotada:
* Un subconjunto de usuarios activos (por ejemplo, los primeros 50 `AuthorId`).
* Las primeras dos semanas de telemetría de mediciones (`2007-12-16` a `2007-12-31`).

Esto permite validar el pipeline de limpieza y control de calidad en pocos segundos antes de correr el procesamiento sobre el histórico completo.
