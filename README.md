# Proyecto INF3862 — Tom Baladrón

## Plataforma de Datos para Recetas y Wearables

### INF3862 — Plataformas Big Data para Data Science · Magíster en Inteligencia Artificial

Repositorio oficial para el proyecto de diseño, ingesta y analítica de datos sobre Food.com y dispositivos inteligentes de actividad física.

---

## 1. Caso de Uso

**Recomendador y Scoring de Recetas basado en Telemetría y Hábitos de Consumo**

Arquitectura híbrida (PostgreSQL OLTP + Lakehouse analítico Delta/Parquet) orientada a predecir la satisfacción y adopción de recetas culinarias según la telemetría continua de actividad física (pasos, calorías quemadas, ritmo cardíaco) y el historial de consumo de usuarios activos.

---

## 2. Entregables

* **Entrega 1 (E1) · Diseño de Datos:**
  * [Informe Oficial en PDF](entregas/E1/informe.pdf).
  * [Informe en Markdown](entregas/E1/informe.md) (Versión navegable con código y esquemas integrados).
  * [Directorio de Anexos y Mindmaps](entregas/E1/anexos/) (Contiene los diagramas `.mmd` y documento de anexos).
* **Entrega 2 (E2) · Ingesta, transformación y procesamiento:**
  * [Informe en PDF](entregas/E2/informe.pdf).
  * [Notebook ejecutado](entregas/E2/src/E2.ipynb).
  * [DAG y métricas de referencia](entregas/E2/anexos/README.md).
* **Registro de Decisiones Arquitectónicas:**
  * [decisiones.md](decisiones.md)
* **Datos del Proyecto:**
  * [datos/README.md](datos/README.md)

---

## 3. Preparación del entorno y ejecución de E2

Desde la raíz del proyecto, prepara el entorno con Python 3.12 y `uv`. El [README de datos](datos/README.md) indica cómo descargar los extractos de Canvas, dónde ubicarlos y qué fechas usa el notebook.

```powershell
uv sync --locked
uv run --locked python -m nbconvert --to notebook --execute --output E2_ejecutado --output-dir entregas/E2/resultados entregas/E2/src/E2.ipynb --ExecutePreprocessor.timeout=300 --ExecutePreprocessor.kernel_name=python3
```

La ejecución guarda el notebook generado y los resultados locales en `entregas/E2/resultados/`. El notebook entregado conserva las salidas de referencia del informe. También puedes abrirlo en un editor, elegir el kernel de `.venv` y ejecutar todas las celdas.
