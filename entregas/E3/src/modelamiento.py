"""Dataset supervisado Gold, evaluación temporal y versiones para la E3."""
import hashlib
import json
import platform
from datetime import datetime, time, timedelta
from pathlib import Path

import joblib
import numpy as np
import sklearn
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from ingesta import A, B, FIN

# El lote de las 01:15 produce el feed de las 02:00 del mismo día (UTC).
CORTE = "2008-01-05 01:15:00"
HORA_FEED = 2
MINUTOS_LOTE = 45
HORAS_ETIQUETA = 48
ALFA = 10.0
CONTEXTO = ("tiempo_total_min", "kcal_porcion", "proteina_porcion_g",
            "calificacion_media_previa", "resenas_previas")
RELOJ = ("pasos_24h", "kcal_gastadas_24h", "pulso_medio_24h", "observaciones_24h")
INTERACCIONES = {
    "gasto_x_kcal": "kcal_gastadas_24h * kcal_porcion",
    "pasos_x_proteina": "pasos_24h * proteina_porcion_g",
    "pasos_x_tiempo": "pasos_24h * tiempo_total_min",
}
PRODUCTOS = ", ".join(f"{formula} AS {nombre}" for nombre, formula in INTERACCIONES.items())
MODELOS = {
    "ridge_contexto": CONTEXTO,
    "ridge_aditivo": CONTEXTO + RELOJ,
    "ridge_interacciones": CONTEXTO + RELOJ + tuple(INTERACCIONES),
}
NOMBRES = {
    "media": "Media de entrenamiento",
    "mediana": "Mediana de entrenamiento",
    "ridge_contexto": "Ridge sin reloj",
    "ridge_aditivo": "Ridge con reloj, aditivo",
    "ridge_interacciones": "Ridge con interacciones",
}


def huella_json(data):
    canonical = json.dumps(data, default=str, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def sha256_archivo(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def preparar_etiquetas(p):
    """Vincula cada reseña a la preparación previa más cercana, antes de filtrar la muestra."""
    p.db.execute(f"""
        CREATE TEMP TABLE historial AS
        SELECT ReviewId AS resena_id, AuthorId AS usuario_id, RecipeId AS receta_id,
               Rating::INTEGER AS calificacion, DateSubmitted::TIMESTAMP AS enviada_utc,
               greatest(DateSubmitted, DateModified)::TIMESTAMP AS disponible_utc
        FROM bruto_resenas r JOIN dim_usuario u ON u.usuario_id = r.AuthorId
        WHERE ReviewId > 0 AND DateSubmitted IS NOT NULL AND Rating BETWEEN 1 AND 5
          AND DateSubmitted < {B} + INTERVAL {HORAS_ETIQUETA} HOUR
        QUALIFY row_number() OVER (
            PARTITION BY ReviewId ORDER BY disponible_utc DESC, enviada_utc DESC,
                                           AuthorId, RecipeId, Rating
        ) = 1;

        CREATE TEMP TABLE etiquetas AS
        WITH comidas_unicas AS (
            -- Se incluyen los dos días siguientes para evitar atribuir a la última
            -- comida de la muestra una reseña de una preparación más reciente.
            SELECT * FROM comidas_por_id ANTI JOIN comidas_repetidas USING (comida_id)
            WHERE comida_utc >= {A} AND comida_utc < {B} + INTERVAL {HORAS_ETIQUETA} HOUR
        ), pares AS (
            SELECT 'C:' || c.comida_id AS evento_id, h.resena_id, h.calificacion,
                   h.enviada_utc, h.disponible_utc
            FROM comidas_unicas c JOIN historial h USING (usuario_id, receta_id)
            WHERE h.enviada_utc > c.comida_utc
              AND h.enviada_utc <= c.comida_utc + INTERVAL {HORAS_ETIQUETA} HOUR
            QUALIFY row_number() OVER (
                PARTITION BY h.resena_id ORDER BY c.comida_utc DESC, c.comida_id
            ) = 1
        )
        SELECT * FROM pares
        QUALIFY row_number() OVER (PARTITION BY evento_id ORDER BY enviada_utc, resena_id) = 1;
    """)


def seleccionar_lotes(p):
    """Asigna el último feed publicado y exige el mismo seguimiento en ambos períodos."""
    p.db.execute(f"""
        CREATE TEMP TABLE candidatos AS
        WITH fechas AS (
            SELECT evento_id, usuario_id, receta_id, ts_evento AS preparacion_utc,
                   date_trunc('day', ts_evento - INTERVAL {HORA_FEED} HOUR)
                        + INTERVAL {HORA_FEED} HOUR AS feed_utc,
                   feed_utc - INTERVAL {MINUTOS_LOTE} MINUTE AS corte_utc,
                   preparacion_utc + INTERVAL {HORAS_ETIQUETA} HOUR AS fin_seguimiento_utc,
                   CASE WHEN corte_utc < TIMESTAMP '{CORTE}' THEN 'entrenamiento'
                        ELSE 'evaluacion' END AS conjunto
            FROM hechos_evaluacion_consumo WHERE tipo_evento = 'preparacion'
        )
        SELECT f.*, r.publicada_utc, r.tiempo_total_min, r.kcal_porcion, r.proteina_porcion_g,
               e.resena_id, e.enviada_utc AS resena_utc, e.disponible_utc AS etiqueta_disponible_utc,
               e.calificacion, d.modelo AS modelo_reloj,
               CASE
                   WHEN f.corte_utc < {A} THEN 'Sin día de calentamiento completo'
                   WHEN d.dispositivo_id IS NULL THEN 'Sin vínculo al corte'
                   WHEN r.publicada_utc IS NULL OR r.publicada_utc > f.corte_utc
                       THEN 'Receta aún no disponible'
                   WHEN f.conjunto = 'entrenamiento' AND f.fin_seguimiento_utc >= TIMESTAMP '{CORTE}'
                       THEN 'Seguimiento incompleto al entrenar'
                   WHEN e.resena_id IS NULL THEN 'Sin reseña válida en 48 h'
                   WHEN e.disponible_utc > f.fin_seguimiento_utc THEN 'Versión posterior a 48 h'
                   ELSE 'Elegible'
               END AS motivo
        FROM fechas f JOIN dim_receta r USING (receta_id)
        LEFT JOIN etiquetas e USING (evento_id)
        LEFT JOIN LATERAL (
            SELECT dispositivo_id, modelo FROM dim_dispositivo d
            WHERE d.usuario_id = f.usuario_id AND d.vinculado_utc <= f.corte_utc
              AND (d.desvinculado_utc IS NULL OR f.corte_utc < d.desvinculado_utc)
            ORDER BY vinculado_utc DESC, dispositivo_id LIMIT 1
        ) d ON TRUE;
    """)
    return p.tabla("""
        SELECT motivo, count(*) AS preparaciones, count(resena_id) AS con_resena
        FROM candidatos GROUP BY motivo ORDER BY motivo
    """)


def construir_modelamiento(p):
    """Recalcula el perfil al corte del lote, sin reutilizar las ventanas del evento de E2."""
    preparar_etiquetas(p)
    balance = seleccionar_lotes(p)
    p.guardar("modelamiento_calificaciones", f"""
        WITH elegibles AS (
            SELECT * EXCLUDE (motivo) FROM candidatos WHERE motivo = 'Elegible'
        ), cortes AS (
            SELECT DISTINCT usuario_id, corte_utc FROM elegibles
        ), actividad AS (
            SELECT c.usuario_id, c.corte_utc, count(m.medicion_utc) AS observaciones_24h,
                   sum(m.pasos)::BIGINT AS pasos_24h, round(sum(m.kcal), 6) AS kcal_gastadas_24h,
                   round(avg(m.pulso), 6) AS pulso_medio_24h,
                   min(m.medicion_utc) AS primera_medicion_utc,
                   max(m.medicion_utc) AS ultima_medicion_utc,
                   max(m.recepcion_utc) AS ultima_recepcion_utc
            FROM cortes c LEFT JOIN mediciones m ON m.usuario_id = c.usuario_id
              AND m.medicion_utc >= c.corte_utc - INTERVAL 24 HOUR
              AND m.medicion_utc < c.corte_utc AND m.recepcion_utc <= c.corte_utc
            GROUP BY c.usuario_id, c.corte_utc
        ), perfil AS (
            SELECT c.usuario_id, c.corte_utc, count(h.resena_id) AS resenas_previas,
                   round(avg(h.calificacion), 6) AS calificacion_media_previa,
                   max(h.disponible_utc) AS ultima_resena_disponible_utc
            FROM cortes c LEFT JOIN historial h ON h.usuario_id = c.usuario_id
              AND h.disponible_utc < c.corte_utc
            GROUP BY c.usuario_id, c.corte_utc
        )
        SELECT e.*, a.* EXCLUDE (usuario_id, corte_utc), h.* EXCLUDE (usuario_id, corte_utc),
               {PRODUCTOS}
        FROM elegibles e JOIN actividad a USING (usuario_id, corte_utc)
        JOIN perfil h USING (usuario_id, corte_utc)
        ORDER BY e.corte_utc, e.evento_id
    """, capa="gold")
    resumen = p.tabla("""
        SELECT conjunto, count(*) AS filas, count(DISTINCT usuario_id) AS usuarios,
               count_if(observaciones_24h = 0) AS sin_telemetria,
               count_if(resenas_previas = 0) AS sin_historial,
               min(corte_utc)::VARCHAR AS primera_utc, max(corte_utc)::VARCHAR AS ultima_utc,
               max(etiqueta_disponible_utc)::VARCHAR AS ultima_etiqueta_utc
        FROM modelamiento_calificaciones GROUP BY conjunto ORDER BY min(corte_utc)
    """)
    auditoria = p.tabla(f"""
        SELECT count(*) - count(DISTINCT evento_id) AS comidas_repetidas,
               count(*) - count(DISTINCT resena_id) AS resenas_reutilizadas,
               count_if(primera_medicion_utc < corte_utc - INTERVAL 24 HOUR
                        OR ultima_medicion_utc >= corte_utc OR ultima_recepcion_utc > corte_utc
                        OR ultima_resena_disponible_utc >= corte_utc OR publicada_utc > corte_utc
                        OR feed_utc > preparacion_utc OR preparacion_utc >= feed_utc + INTERVAL 1 DAY
                        OR corte_utc >= feed_utc) AS fuera_de_corte,
               count_if(resena_utc <= preparacion_utc OR calificacion NOT BETWEEN 1 AND 5
                        OR etiqueta_disponible_utc > fin_seguimiento_utc
                        OR (conjunto = 'entrenamiento' AND fin_seguimiento_utc >= TIMESTAMP '{CORTE}')
                        OR (conjunto = 'evaluacion' AND corte_utc < TIMESTAMP '{CORTE}')) AS etiqueta_invalida
        FROM modelamiento_calificaciones
    """)[0]
    assert [r["conjunto"] for r in resumen] == ["entrenamiento", "evaluacion"]
    assert sum(r["preparaciones"] for r in balance) == p.metricas["hechos"]["preparaciones"]
    assert sum(r["filas"] for r in resumen) == p.valor("SELECT count(*) FROM candidatos WHERE motivo='Elegible'")
    assert not any(auditoria.values()), auditoria
    p.metricas["e3_dataset"] = {
        "corte_utc": CORTE, "hora_feed_utc": HORA_FEED, "minutos_lote": MINUTOS_LOTE,
        "horas_etiqueta": HORAS_ETIQUETA,
        "fin_etiquetas_exclusivo_utc": str(datetime.combine(FIN, time.min) + timedelta(hours=HORAS_ETIQUETA)),
        "variables": list(MODELOS["ridge_interacciones"]), "filas_por_conjunto": resumen,
        "seleccion": balance, "controles": auditoria,
    }
    return resumen


def ajustar_ridge(entrenamiento, y, evaluacion):
    estimador = make_pipeline(
        SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True),
        StandardScaler(),
        Ridge(alpha=ALFA, solver="svd"),
    )
    estimador.fit(entrenamiento, y)
    return estimador, np.clip(estimador.predict(evaluacion), 1, 5)


def evaluar(etiquetas, predichas):
    return {"mae": round(float(mean_absolute_error(etiquetas, predichas)), 6),
            "rmse": round(float(np.sqrt(mean_squared_error(etiquetas, predichas))), 6)}


def registrar_versiones(p, filas, estimadores, constantes):
    """Conserva el inventario, las transformaciones ajustadas y las cinco referencias."""
    entrada = json.loads((p.ruta / "manifiesto_entradas.json").read_text(encoding="utf-8"))
    fuentes = [{**row, "sha256": sha256_archivo(p.datos / row["ruta"])} for row in entrada]
    src = Path(__file__).resolve().parent
    book = json.loads((src / "E2_E3.ipynb").read_text(encoding="utf-8"))
    codigo = {
        **{archivo.name: sha256_archivo(archivo) for archivo in sorted(src.glob("*.py"))},
        "notebook_codigo": huella_json([
            "".join(cell["source"]) for cell in book["cells"] if cell["cell_type"] == "code"
        ]),
        "uv.lock": sha256_archivo(src.parents[2] / "uv.lock"),
    }
    config = {
        "corte_utc": CORTE,
        "muestra": p.metricas["muestra"],
        "definicion": p.metricas["e3_dataset"],
        "dataset_logico_sha256": huella_json(filas),
        "entradas_sha256": huella_json(fuentes),
        "codigo_sha256": huella_json(codigo),
        "parquet_sha256": sha256_archivo(p.ruta / "gold/modelamiento_calificaciones.parquet"),
        "entorno": {"python": platform.python_version(), "duckdb": p.metricas["motor"],
                    "numpy": np.__version__, "scikit_learn": sklearn.__version__, "joblib": joblib.__version__},
        "ridge": {"alpha": ALFA, "solver": "svd", "prediccion_min": 1, "prediccion_max": 5},
    }
    carpeta = p.ruta / "modelo"
    carpeta.mkdir()
    config["dataset_id"] = "rating-" + config["dataset_logico_sha256"][:16]
    base = huella_json(config)
    versiones = {}
    for nombre, valor in constantes.items():
        versiones[nombre] = {"valor": valor, "modelo_id": nombre + "-" + huella_json([base, valor])[:16]}
    for nombre, estimador in estimadores.items():
        archivo = carpeta / (nombre + ".joblib")
        joblib.dump(estimador, archivo)
        datos = {"variables": list(MODELOS[nombre]), "archivo": archivo.name,
                 "artefacto_sha256": sha256_archivo(archivo)}
        datos["modelo_id"] = nombre + "-" + huella_json([base, datos])[:16]
        versiones[nombre] = datos
    config["modelos"] = versiones
    for nombre, contenido in (("manifest", config), ("entradas_con_sha256", fuentes)):
        (carpeta / f"{nombre}.json").write_text(
            json.dumps(contenido, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    return config


def matriz(filas, variables):
    return np.asarray([[fila[k] for k in variables] for fila in filas], dtype=float)


def comprobar_orden(p, estimadores):
    """Compara la misma lista de recetas para dos perfiles del entrenamiento."""
    # Una sola observación por perfil diario y una sola ficha por receta.
    escenarios = p.tabla(f"""
        WITH perfiles AS (
            SELECT DISTINCT usuario_id, corte_utc, pasos_24h, kcal_gastadas_24h,
                   pulso_medio_24h, observaciones_24h, resenas_previas, calificacion_media_previa
            FROM modelamiento_calificaciones
            WHERE conjunto = 'entrenamiento' AND pasos_24h IS NOT NULL
        ), posiciones AS (
            SELECT *, row_number() OVER (ORDER BY pasos_24h, usuario_id, corte_utc) AS pos,
                   count(*) OVER () AS n FROM perfiles
        ), recetas AS (
            SELECT DISTINCT receta_id, kcal_porcion, proteina_porcion_g, tiempo_total_min
            FROM modelamiento_calificaciones WHERE conjunto = 'entrenamiento'
        )
        SELECT *, {PRODUCTOS}
        FROM posiciones CROSS JOIN recetas
        WHERE pos IN (ceil(0.25 * n), ceil(0.75 * n))
        ORDER BY pos, receta_id
    """)
    if len({fila["pos"] for fila in escenarios}) != 2:
        return []
    cantidad = len(escenarios) // 2
    i, j = np.triu_indices(cantidad, 1)
    comparacion = []
    for nombre, modelo in estimadores.items():
        valores = modelo.predict(matriz(escenarios, MODELOS[nombre])).reshape(2, cantidad)
        valores = np.clip(valores, 1, 5)
        diferencias = np.round(valores[:, i] - valores[:, j], 10)
        inversiones = np.count_nonzero(diferencias[0] * diferencias[1] < 0)
        comparacion.append({
            "modelo": NOMBRES[nombre], "pasos_p25": escenarios[0]["pasos_24h"],
            "pasos_p75": escenarios[-1]["pasos_24h"], "recetas": cantidad,
            "pares": len(i), "inversiones_estrictas": int(inversiones),
        })
    return comparacion


def guardar_predicciones(p, prueba, predicciones, versiones):
    """Une cada puntaje a la receta preparada, su etiqueta y la versión que lo produjo."""
    campos = ", ".join(f"{nombre} DOUBLE, id_{nombre} VARCHAR" for nombre in predicciones)
    p.db.execute(f"""
        CREATE TEMP TABLE predicciones (
            evento_id VARCHAR, corte_utc TIMESTAMP, calificacion INTEGER, dataset_id VARCHAR, {campos}
        )
    """)
    registros = []
    for i, fila in enumerate(prueba):
        valores = [fila["evento_id"], fila["corte_utc"], fila["calificacion"], versiones["dataset_id"]]
        for nombre, vector in predicciones.items():
            valores.extend([float(vector[i]), versiones["modelos"][nombre]["modelo_id"]])
        registros.append(valores)
    columnas = ", ".join(["?"] * len(registros[0]))
    p.db.executemany(f"INSERT INTO predicciones VALUES ({columnas})", registros)
    p.guardar("predicciones_evaluacion", "SELECT * FROM predicciones ORDER BY corte_utc, evento_id",
              capa="modelo")
    assert p.valor("SELECT count(DISTINCT evento_id) FROM predicciones_evaluacion") == len(prueba)


def entrenar_y_evaluar(p):
    """Ajusta con el bloque antiguo y evalúa las cinco alternativas en las mismas filas."""
    filas = p.tabla("SELECT * FROM modelamiento_calificaciones ORDER BY corte_utc, evento_id")
    entrenamiento = [fila for fila in filas if fila["conjunto"] == "entrenamiento"]
    prueba = [fila for fila in filas if fila["conjunto"] == "evaluacion"]
    y = np.asarray([fila["calificacion"] for fila in entrenamiento], dtype=float)
    y_eval = np.asarray([fila["calificacion"] for fila in prueba], dtype=float)
    constantes = {"media": float(y.mean()), "mediana": float(np.median(y))}
    predicciones = {k: np.full(y_eval.shape, valor) for k, valor in constantes.items()}
    estimadores = {}
    for nombre, variables in MODELOS.items():
        estimadores[nombre], predicciones[nombre] = ajustar_ridge(
            matriz(entrenamiento, variables), y, matriz(prueba, variables)
        )

    versiones = registrar_versiones(p, filas, estimadores, constantes)
    guardar_predicciones(p, prueba, predicciones, versiones)
    resultados = [{"modelo": NOMBRES[k], **evaluar(y_eval, v)} for k, v in predicciones.items()]
    cobertura = np.asarray([fila["observaciones_24h"] > 0 for fila in prueba])
    grupos = [("Con telemetría", cobertura), ("Sin telemetría", ~cobertura)]
    for modelo in sorted({fila["modelo_reloj"] for fila in prueba}):
        grupos.append((modelo, np.asarray([fila["modelo_reloj"] == modelo for fila in prueba])))
    cortes = []
    for grupo, mascara in grupos:
        if mascara.any():
            errores = {k: round(float(mean_absolute_error(y_eval[mascara], v[mascara])), 6)
                       for k, v in predicciones.items()}
            cortes.append({"grupo": grupo, "filas": int(mascara.sum()), **errores})
    p.metricas["e3_evaluacion"] = {
        "media_entrenamiento": round(constantes["media"], 6),
        "mediana_entrenamiento": constantes["mediana"],
        "resultados": resultados, "mae_por_grupo": cortes, "orden": comprobar_orden(p, estimadores),
        "estrellas_evaluacion": {str(i): int((y_eval == i).sum()) for i in range(1, 6)},
        "usuarios_evaluacion_nuevos": len({r["usuario_id"] for r in prueba} - {r["usuario_id"] for r in entrenamiento}),
        "versiones": versiones,
    }
    return resultados, cortes
