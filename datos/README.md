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

## 2. Muestra usada en E2

El notebook usa la cohorte de 300 usuarios con reloj. Selecciona los eventos del 27 de diciembre de 2007 al 9 de enero de 2008, ambos inclusive en UTC. Lee el día anterior para completar las primeras ventanas de 24 horas y las carpetas de recepción de telemetría hasta el 16 de enero inclusive para recuperar mediciones tardías. Usa el catálogo completo y filtra las reseñas por usuario y fecha de envío.

La primera opción del notebook es buscar `foodcom/` y `wearable/` dentro de `datos/` en la raíz del proyecto. También busca una carpeta `datos_proyecto_INF3862/` en la raíz o en un directorio padre. Si usas otra ubicación, define `INF3862_DATOS` con la ruta a la carpeta que contiene ambas fuentes. Por ejemplo:

```powershell
$env:INF3862_DATOS = (Resolve-Path 'C:\ruta\datos_proyecto_INF3862').Path
```

Cada ejecución registra las rutas y tamaños de los archivos de entrada en el manifiesto del lote bajo `entregas/E2/resultados/`.
