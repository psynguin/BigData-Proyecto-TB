# Entrega 1 — Tom Baladrón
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
  * [Informe Oficial en PDF](entregas/E1/informe.pdf) (Documento técnico de 3 páginas de cuerpo principal más anexo en página 4).
  * [Informe en Markdown](entregas/E1/informe.md) (Versión navegable con código y esquemas).
  * [Directorio de Anexos y Mindmaps](entregas/E1/anexos/) (Contiene diagramas `.mmd` y documento de anexos).
* **Registro de Decisiones Arquitectónicas:**
  * [decisiones.md](decisiones.md)
* **Datos del Proyecto:**
  * [datos/README.md](datos/README.md)

---

## 3. Preparación del Entorno

El proyecto administra sus dependencias de forma determinista mediante **`uv`**:

```bash
uv sync
```
