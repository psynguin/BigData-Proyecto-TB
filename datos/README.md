# Datos del Proyecto · Instrucciones de Obtención y Disposición Local

Este directorio documenta la estructura esperada y las directrices para la descarga y ubicación de los datos del proyecto, conforme a lo establecido en la sección 2.2 del enunciado.

> **Importante:** Siguiendo las pautas de control de versiones y tamaño de repositorios, **los archivos de datos crudos NO se suben a Git**. Deben descargarse localmente según las instrucciones a continuación.

---

## 1. Obtención de los Datos

1. Ingrese a la plataforma **Canvas** del curso *INF3862 Plataformas Big Data para Data Science*.
2. Descargue el archivo comprimido del dataset (`datos_proyecto_INF3862.zip`).
3. Descomprima el archivo directamente en la raíz de su espacio de trabajo o enlace su contenido en la carpeta `datos/` respetando la siguiente estructura de carpetas.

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

## 2. Muestra que E3 reconstruye a partir de E2

El notebook usa la cohorte de 300 usuarios con reloj. Selecciona los eventos del 27 de diciembre de 2007 al 9 de enero de 2008, ambos inclusive en UTC. Lee el día anterior para completar las primeras ventanas de 24 horas y las carpetas de recepción de telemetría hasta el 16 de enero inclusive para recuperar mediciones tardías. Usa el catálogo completo y filtra las reseñas por usuario y fecha de envío.

La primera opción del notebook es buscar `foodcom/` y `wearable/` dentro de `datos/` en la raíz del proyecto. También busca una carpeta `datos_proyecto_INF3862/` en la raíz o en un directorio padre. Si usas otra ubicación, define `INF3862_DATOS` con la ruta a la carpeta que contiene ambas fuentes. En PowerShell puedes usar esta instrucción.

```powershell
$env:INF3862_DATOS = (Resolve-Path 'C:\ruta\datos_proyecto_INF3862').Path
```

Cada ejecución registra las rutas relativas, tamaños y huellas SHA-256 en `entregas/E3/resultados/<lote>/modelo/entradas_con_sha256.json`. El archivo `entregas/E3/resultados/actual.json` identifica el lote publicado.

## 3. Corte de modelamiento de E3

La unidad es una preparación con una reseña elegible. Para el último feed publicado a las 02:00 UTC antes de la preparación, se calcula el perfil con datos disponibles a la 01:15 de ese mismo día. La ventana del reloj abarca las 24 horas anteriores a ese corte. El historial del usuario se actualiza en cada lote con calificaciones ya disponibles, incluidas las anteriores al inicio de la muestra.

Se usa la primera reseña válida del mismo usuario y receta enviada después de la preparación, con su última versión disponible dentro de 48 h. Se atribuye a la preparación previa más cercana. Para cubrir el seguimiento al final de la muestra se consultan reseñas y comidas hasta el 12 de enero de 2008 a las 00:00 UTC, exclusivo. Estos registros adicionales vienen de los mismos archivos de Canvas. Sirven para asignar etiquetas y distinguir preparaciones posteriores.

El primer corte de evaluación es el 5 de enero de 2008 a la 01:15 UTC. Las 48 h de seguimiento de cada preparación de entrenamiento deben haber terminado antes de ese instante. Se descartan los casos con seguimiento incompleto. Los modelos permanecen fijos durante los cinco lotes posteriores. La tabla se puede comprobar con `dataset_logico_sha256` en el manifiesto del modelo y en [las métricas de referencia](../entregas/E3/anexos/metricas.json).
