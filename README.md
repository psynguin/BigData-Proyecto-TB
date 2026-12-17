# INF3862 · Entrega 3

**Tom Baladrón**

El objetivo es ordenar recetas según las preferencias y la actividad del usuario. El experimento estima la calificación de las recetas preparadas y reseñadas. La prueba de orden compara cómo cambia una misma lista de recetas entre dos perfiles de actividad.

- [Informe final](entregas/E3/informe.pdf)
- [Notebook de E2 ampliado en E3](entregas/E3/src/E2_E3.ipynb)
- [Arquitectura, DAG y métricas](entregas/E3/anexos/README.md)
- [Fuentes, muestra y cortes](datos/README.md)
- [Registro de decisiones y evolución de E1 a E3](decisiones.md)

## Reproducir el trabajo

El notebook retoma la ingesta y las consultas de E2 para evaluar el recomendador planteado en E1. Con las mediciones de Silver y las preparaciones de Gold, calcula las variables disponibles al cierre del lote nocturno. Después compara la media, la mediana y tres variantes de Ridge. Los módulos necesarios están en `entregas/E3/src/`.

1. Obtén los extractos de Canvas y ubícalos siguiendo la [guía de datos](datos/README.md).
2. Con Python 3.12 y `uv`, ejecuta estos comandos desde la carpeta que contiene este README y `uv.lock`.

```powershell
uv sync --locked
uv run --locked python -m nbconvert --to notebook --execute --output E3_ejecutado --output-dir entregas/E3/resultados entregas/E3/src/E2_E3.ipynb --ExecutePreprocessor.timeout=300 --ExecutePreprocessor.kernel_name=python3
```

Para una ejecución interactiva, usa el kernel del entorno creado por `uv`, reinícialo y ejecuta todas las celdas en orden. El notebook admite iniciar el kernel en la raíz del proyecto, en `entregas/E3/` o en `entregas/E3/src/`.

## Revisar la ejecución

El comando guarda una copia ejecutada en `entregas/E3/resultados/E3_ejecutado.ipynb`. El campo `snapshot` de `entregas/E3/resultados/actual.json` indica la carpeta del último lote validado. Dentro del lote se generan los siguientes archivos.

| Archivo o carpeta | Contenido |
|---|---|
| `gold/modelamiento_calificaciones.parquet` | Una fila por preparación con etiqueta válida, corte, fechas de auditoría y 12 variables. |
| `modelo/predicciones_evaluacion.parquet` | Predicciones sobre las mismas filas futuras, con los identificadores de las cinco alternativas. |
| `modelo/manifest.json` y `modelo/entradas_con_sha256.json` | Parámetros, variables por modelo, versiones, archivos de entrada y huellas. |
| `modelo/ridge_*.joblib` | Tres modelos con su imputación y escalado ajustados. Se aplica el límite de 1 a 5 al predecir. |
| `metricas.json` | Selección de preparaciones, demora de las reseñas, controles temporales, resultados por grupo y prueba de orden. |

Compara la huella lógica de las filas y las métricas con el [anexo de referencia](entregas/E3/anexos/metricas.json). El tiempo de ejecución depende del equipo. Los datos originales y los lotes locales se excluyen mediante `.gitignore`. El despliegue y el experimento de exposición descritos en el informe son propuestas para el piloto.
