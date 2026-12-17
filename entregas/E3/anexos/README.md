# Anexos de la entrega 3

- El [DAG del notebook](dag.mmd) muestra cómo se construye y publica un lote local. Las dependencias están representadas en Mermaid.
- El [diagrama de arquitectura](arquitectura.mmd) describe el piloto propuesto, incluidos el flujo transaccional, los archivos de reloj, el registro de modelos y el retorno de las exposiciones.
- Las [métricas de referencia](metricas.json) proceden del [notebook ejecutado](../src/E2_E3.ipynb). Incluyen el balance de la ingesta de E2, la selección de preparaciones, el tiempo hasta la reseña, la comparación de cinco alternativas y los identificadores de datos y modelos.

## Lectura de resultados

`e3_dataset` explica cómo se seleccionan las preparaciones de Gold y comprueba que las variables estuvieran disponibles al calcular la lista diaria. `demora_resenas` mide el tiempo entre cada preparación y su reseña. En las 514 filas elegibles la mediana fue de 29,03 horas y en 325 casos pasó más de un día. `e3_evaluacion` reúne el MAE, el RMSE, los desgloses por cobertura y dispositivo y la prueba de orden entre dos perfiles.

La prueba de orden mide si los puntajes cambian las posiciones relativas de las recetas. La tasa de preparación a 48 h requiere registrar impresiones reales del feed. La tabla de modelamiento, las predicciones individuales y los artefactos ajustados permanecen en los lotes locales.

## Supuestos del presupuesto

El cálculo del informe usa los planes de Linux con IPv4, PostgreSQL administrado y dos capacidades de almacenamiento de objetos de las tarifas de Amazon Lightsail. Se propone configurar la base en modo privado. Los tiempos medidos corresponden a la máquina local.
