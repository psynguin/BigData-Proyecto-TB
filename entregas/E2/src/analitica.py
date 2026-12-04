"""Construye Gold y prepara las consultas, la comparación de formatos y los controles de E2."""
import csv
import hashlib
import json

from ingesta import A, B, INICIO, FIN, PARTICION, literal


def construir_gold(p):
    p.guardar("dim_usuario", f"""
        SELECT usuario_id, zona_horaria, vinculado_utc AS primer_vinculo_utc
        FROM dispositivos
        QUALIFY row_number() OVER (PARTITION BY usuario_id ORDER BY vinculado_utc, dispositivo_id) = 1
    """, "gold")
    p.guardar("dim_receta", "SELECT * FROM recetas", "gold")
    p.guardar("dim_dispositivo", """
        SELECT *, CASE modelo WHEN 'Pulso S' THEN 60 WHEN 'FitBand 2' THEN 300 END AS intervalo_muestreo_seg
        FROM dispositivos
    """, "gold")
    p.guardar("dim_fecha", f"""
        SELECT strftime(dia, '%Y%m%d')::INTEGER AS fecha_id, dia::DATE AS fecha,
            isodow(dia) AS dia_semana, isodow(dia) >= 6 AS es_fin_de_semana,
            year(dia) AS anio, month(dia) AS mes, {PARTICION.format('dia')}
        FROM range({A}, {B}, INTERVAL 1 DAY) AS d(dia)
    """, "gold")
    p.db.execute(f"""
        CREATE TEMP TABLE eventos_activos AS
        WITH eventos AS (
            SELECT 'C:' || comida_id AS evento_id, 'preparacion' AS tipo_evento,
                   usuario_id, receta_id, comida_utc AS ts_evento, porciones, NULL::INTEGER AS calificacion
            FROM comidas
            UNION ALL
            SELECT 'R:' || resena_id, 'resena', usuario_id, receta_id, resena_utc, NULL,
                   CASE WHEN rating BETWEEN 1 AND 5 THEN rating END
            FROM resenas
        )
        SELECT e.*, d.dispositivo_id
        FROM eventos e
        JOIN LATERAL (
            SELECT dispositivo_id FROM dispositivos d WHERE d.usuario_id = e.usuario_id
              AND ts_evento >= vinculado_utc AND (desvinculado_utc IS NULL OR ts_evento < desvinculado_utc)
            ORDER BY vinculado_utc DESC, dispositivo_id
            LIMIT 1
        ) d ON TRUE;

        CREATE TEMP TABLE anclas AS
        SELECT evento_id, usuario_id, ts_evento FROM eventos_activos
        UNION ALL
        SELECT 'U:' || usuario_id, usuario_id, {A} FROM dim_usuario;

        CREATE TEMP TABLE actividad_previa AS
        SELECT e.evento_id, count(*) AS observaciones_24h, count(m.pulso) AS observaciones_pulso_24h,
               sum(m.pasos)::BIGINT AS pasos_24h, round(sum(m.kcal), 6) AS kcal_gastadas_24h,
               round(avg(m.pulso), 6) AS pulso_medio_24h
        FROM anclas e JOIN mediciones m ON e.usuario_id = m.usuario_id
            AND m.medicion_utc >= e.ts_evento - INTERVAL 24 HOUR
            AND m.medicion_utc < e.ts_evento AND m.recepcion_utc <= e.ts_evento
        GROUP BY e.evento_id;

        CREATE TEMP TABLE ejercicio_previo AS
        WITH segmentos AS (
            SELECT e.evento_id, s.sesion_id,
                greatest(s.inicio_utc, e.ts_evento - INTERVAL 24 HOUR) AS desde,
                s.fin_utc AS hasta
            FROM anclas e JOIN sesiones s ON e.usuario_id = s.usuario_id
                AND s.fin_utc > e.ts_evento - INTERVAL 24 HOUR AND s.fin_utc <= e.ts_evento
        ), previos AS (
            SELECT *, max(hasta) OVER (PARTITION BY evento_id ORDER BY desde, hasta, sesion_id
                               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS hasta_previo
            FROM segmentos
        )
        SELECT evento_id,
               round(sum(greatest(0, epoch(hasta - greatest(desde, hasta_previo)))) / 60, 6) AS minutos_24h
        FROM previos GROUP BY evento_id;
    """)
    p.guardar("segmentos_usuario", """
        SELECT u.usuario_id, CASE
            WHEN a.observaciones_24h IS NULL THEN 'Sin cobertura'
            WHEN coalesce(s.minutos_24h, 0) >= 60 THEN 'Alta'
            WHEN coalesce(s.minutos_24h, 0) >= 30 THEN 'Moderada'
            ELSE 'Baja' END AS segmento_actividad,
            coalesce(a.observaciones_24h, 0) AS observaciones_base,
            CASE WHEN a.observaciones_24h IS NOT NULL THEN coalesce(s.minutos_24h, 0) END AS minutos_sesiones_base
        FROM dim_usuario u
        LEFT JOIN actividad_previa a ON a.evento_id = 'U:' || u.usuario_id
        LEFT JOIN ejercicio_previo s ON s.evento_id = 'U:' || u.usuario_id
    """, "gold")
    p.guardar("hechos_evaluacion_consumo", f"""
        SELECT e.*, strftime(ts_evento, '%Y%m%d')::INTEGER AS fecha_id,
               coalesce(a.observaciones_24h, 0) AS observaciones_24h,
               coalesce(a.observaciones_pulso_24h, 0) AS observaciones_pulso_24h,
               a.pasos_24h, a.kcal_gastadas_24h, a.pulso_medio_24h,
               CASE WHEN s.minutos_24h IS NOT NULL THEN s.minutos_24h
                    WHEN a.observaciones_24h IS NOT NULL THEN 0 END AS minutos_ejercicio_24h,
               round(e.porciones * r.kcal_porcion, 6) AS kcal_consumidas_estimadas,
               round(e.porciones * r.proteina_porcion_g, 6) AS gramos_proteina_consumidos,
               {PARTICION.format('ts_evento')}
        FROM eventos_activos e JOIN dim_receta r USING (receta_id)
        LEFT JOIN actividad_previa a USING (evento_id) LEFT JOIN ejercicio_previo s USING (evento_id)
        ORDER BY ts_evento, evento_id
    """, "gold", particion=True)
    p.metricas["hechos"] = p.tabla("""
        SELECT count_if(tipo_evento = 'preparacion') AS preparaciones,
               count_if(tipo_evento = 'resena') AS resenas,
               count(calificacion) AS calificaciones,
               count_if(observaciones_24h = 0) AS sin_telemetria_previa,
               count(DISTINCT usuario_id) AS usuarios
        FROM hechos_evaluacion_consumo
    """)[0]
    p.metricas["hechos"]["sin_vinculo_activo"] = (
        p.metricas["tablas"]["comidas"]["filas"] + p.metricas["tablas"]["resenas"]["filas"]
        - p.metricas["tablas"]["hechos_evaluacion_consumo"]["filas"]
    )
    return p.metricas["hechos"]


def parametros_q6(p):
    # Elige un usuario con preparaciones ese día. Q6 omite su identificador en la salida.
    dia, hora = "2008-01-04", "20:00:00"
    usuario = p.filas("""
        SELECT c.usuario_id FROM comidas c JOIN dim_usuario u USING (usuario_id)
        WHERE timezone(u.zona_horaria, c.comida_utc AT TIME ZONE 'UTC')::DATE = ?::DATE
          AND timezone(u.zona_horaria, c.comida_utc AT TIME ZONE 'UTC')::TIME < ?::TIME
        GROUP BY c.usuario_id ORDER BY count(*) DESC, c.usuario_id LIMIT 1
    """, [dia, hora])[0][0]
    return {"dia": dia, "hora": hora, "usuario": usuario}


def guardar_consultas(p, resultados):
    for nombre, filas in resultados.items():
        with (p.ruta / f"{nombre}.csv").open("w", newline="", encoding="utf-8-sig") as archivo:
            escritor = csv.DictWriter(archivo, fieldnames=list(filas[0]))
            escritor.writeheader()
            escritor.writerows(filas)
    p.metricas["consultas"] = resultados
    return resultados


def preparar_comparacion(p):
    carpeta = p.ruta / "comparacion"
    carpeta.mkdir()
    csv_path, parquet_path = carpeta / "hechos.csv", carpeta / "hechos.parquet"
    base = "SELECT * FROM hechos_evaluacion_consumo ORDER BY ts_evento, evento_id"
    p.db.execute(f"COPY ({base}) TO {literal(csv_path)} (FORMAT CSV, HEADER true)")
    p.db.execute(f"COPY ({base}) TO {literal(parquet_path)} (FORMAT PARQUET, COMPRESSION ZSTD)")
    tipos = p.filas("DESCRIBE hechos_evaluacion_consumo")
    columnas = "{" + ", ".join(f"{literal(nombre)}: {literal(tipo)}" for nombre, tipo, *_ in tipos) + "}"
    relaciones = {
        "CSV": f"read_csv({literal(csv_path)}, header=true, auto_detect=false, columns={columnas})",
        "Parquet": f"read_parquet({literal(parquet_path)})",
    }
    return {"CSV": (csv_path, relaciones["CSV"]), "Parquet": (parquet_path, relaciones["Parquet"])}


def calcular_escala(p):
    muestra = p.metricas["muestra"]
    dias = muestra["dias_recepcion"]
    usuarios = muestra["usuarios_wearable"]
    total = muestra["usuarios_foodcom"]
    bruto = sum(p.metricas["calidad"]["mediciones"].values())
    bytes_por_medicion = muestra["bytes_mediciones_gz"] / bruto
    filas_usuario_dia = bruto / (dias * usuarios)
    scenarios = []
    for nombre, poblacion in (("Piloto", usuarios), ("Todos Food.com", total), ("100 × Food.com", total * 100)):
        filas_dia = filas_usuario_dia * poblacion
        scenarios.append({"escenario": nombre, "usuarios": poblacion, "filas_dia": round(filas_dia),
                          "filas_1a": round(filas_dia * 365), "filas_3a": round(filas_dia * 1095),
                          "GB_gz_dia": round(filas_dia * bytes_por_medicion / 1e9, 5),
                          "GB_gz_1a": round(filas_dia * bytes_por_medicion * 365 / 1e9, 3),
                          "GB_gz_3a": round(filas_dia * bytes_por_medicion * 1095 / 1e9, 3)})
    piloto_s = sum(p.metricas["tiempos_s"][etapa] for etapa in ("bronze", "silver", "gold"))
    p.metricas["escala"] = {
        "filas_usuario_dia": round(filas_usuario_dia, 3), "bytes_gz_por_fila": round(bytes_por_medicion, 3),
        "tiempo_por_ventana_s": round(piloto_s, 3),
        "proyeccion_ventana_full_s": round(piloto_s * total / usuarios, 2),
        "usuarios_ventana_45min": round(2700 / piloto_s * usuarios),
        "escenarios": scenarios,
    }
    return p.metricas["escala"]


def verificar(p):
    tablas = p.metricas["tablas"]
    hechos = "hechos_evaluacion_consumo"
    assert p.valor(f"SELECT count(DISTINCT evento_id) FROM {hechos}") == tablas[hechos]["filas"]
    assert p.valor(f"SELECT count(*) FROM {hechos} WHERE observaciones_24h = 0 AND pasos_24h IS NOT NULL") == 0
    assert p.valor(f"""SELECT count(*) FROM {hechos} h
        LEFT JOIN dim_usuario u USING (usuario_id) LEFT JOIN dim_receta r USING (receta_id)
        LEFT JOIN dim_fecha f USING (fecha_id) LEFT JOIN dim_dispositivo d USING (dispositivo_id)
        WHERE u.usuario_id IS NULL OR r.receta_id IS NULL OR f.fecha_id IS NULL OR d.dispositivo_id IS NULL""") == 0
    assert p.valor("""SELECT count(*) FROM (SELECT dispositivo_id, medicion_utc
              FROM mediciones GROUP BY 1, 2 HAVING count(*) > 1)""") == 0
    assert p.valor(f"SELECT count(DISTINCT anio_mes) FROM {hechos}") == 2
    assert p.valor("""SELECT count(*) FROM mediciones WHERE recepcion_utc < medicion_utc
          OR pasos < 0 OR kcal < 0 OR (pulso IS NOT NULL AND NOT (pulso BETWEEN 30 AND 230))""") == 0
    assert all(p.metricas["consultas"].values())
    extracto = p.filas(f"SELECT * FROM {hechos} ORDER BY evento_id")
    firma = hashlib.sha256(json.dumps(extracto, default=str).encode()).hexdigest()
    p.metricas["controles"] = {"hechos_sha256": firma, "integridad": "OK"}
    return p.metricas["controles"]

