"""Lee los extractos de INF3862 y prepara las tablas Silver sin escribir en el origen."""
import json
import os
import time
from datetime import date, timedelta
from pathlib import Path
from tempfile import mkdtemp

import duckdb

BASE = Path(__file__).resolve().parent.parent
INICIO = date(2007, 12, 27)
FIN = date(2008, 1, 10)
PREVIO = INICIO - timedelta(days=1)
LIMITE_RECEPCION = FIN + timedelta(days=7)
VENTANA_COMIDA_DUPLICADA = timedelta(seconds=20)
A = f"TIMESTAMP '{INICIO}'"
B = f"TIMESTAMP '{FIN}'"
P = f"TIMESTAMP '{PREVIO}'"
Q = f"TIMESTAMP '{LIMITE_RECEPCION}'"
PARTICION = "strftime({}, '%Y-%m') AS anio_mes"


def literal(value):
    """Convierte una ruta o un texto local en un literal SQL."""
    return "'" + str(value).replace("\\", "/").replace("'", "''") + "'"


def lista_sql(paths):
    return "[" + ", ".join(map(literal, paths)) + "]"


def localizar_datos():
    """Busca los extractos en la ruta indicada o en las carpetas de datos locales."""
    ruta = os.environ.get("INF3862_DATOS")
    if ruta:
        return Path(ruta).expanduser().resolve()

    proyecto = BASE.parents[1]
    datos_proyecto = proyecto / "datos"
    candidatos = [datos_proyecto]
    candidatos.extend(nivel / "datos_proyecto_INF3862" for nivel in (proyecto, *proyecto.parents))
    return next(
        (ruta for ruta in candidatos if (ruta / "foodcom").is_dir() and (ruta / "wearable").is_dir()),
        datos_proyecto,
    )


def comidas_repetidas_por_contenido(filas):
    # Las filas llegan ordenadas por contenido, hora e identificador.
    repetidas = []
    contenido_anterior = None
    hora_conservada = None
    for comida_id, usuario, receta, porciones, hora in filas:
        contenido = (usuario, receta, porciones)
        if contenido == contenido_anterior and hora - hora_conservada <= VENTANA_COMIDA_DUPLICADA:
            repetidas.append(comida_id)
            continue
        contenido_anterior = contenido
        hora_conservada = hora
    return repetidas


class Ejecucion:
    """Prepara un snapshot del lote y lo publica después de validarlo."""

    def __init__(self):
        self.datos = localizar_datos()
        self.raiz = BASE / "resultados"
        self.raiz.mkdir(exist_ok=True)
        self.ruta = Path(mkdtemp(prefix="run-", dir=self.raiz))
        self.db = duckdb.connect()
        self.hilos = min(8, os.cpu_count() or 1)
        self.db.execute(f"SET threads = {self.hilos}; SET memory_limit = '6GB'; SET TimeZone = 'UTC'")
        self.db.execute(f"SET temp_directory = {literal(self.ruta / 'spill')}")
        self.metricas = {"muestra": {"inicio_utc": str(INICIO), "fin_exclusivo_utc": str(FIN),
                          "calentamiento_utc": str(PREVIO), "fin_recepcion_exclusivo_utc": str(LIMITE_RECEPCION)},
                         "motor": duckdb.__version__, "hilos": self.hilos, "calidad": {},
                         "tiempos_s": {}, "tablas": {}}

    def etapa(self, nombre, accion):
        inicio = time.perf_counter()
        resultado = accion()
        self.metricas["tiempos_s"][nombre] = round(time.perf_counter() - inicio, 4)
        return resultado

    def filas(self, sql, params=None):
        return self.db.execute(sql, params).fetchall()

    def valor(self, sql):
        return self.filas(sql)[0][0]

    def tabla(self, sql, params=None):
        cursor = self.db.execute(sql, params)
        columnas = [campo[0] for campo in cursor.description]
        return [dict(zip(columnas, fila)) for fila in cursor.fetchall()]

    def guardar(self, nombre, select, capa="silver", particion=False):
        carpeta = self.ruta / capa
        carpeta.mkdir(exist_ok=True)
        if particion:
            destino = carpeta / nombre
            self.db.execute(f"COPY ({select}) TO {literal(destino)} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (anio_mes))")
            patron = destino / "*" / "*.parquet"
            archivos = sorted(destino.glob("*/*.parquet"))
            if not archivos:
                raise RuntimeError(f"La tabla {nombre} quedó vacía. Revise la ventana de la muestra.")
        else:
            patron = carpeta / f"{nombre}.parquet"
            self.db.execute(f"COPY ({select}) TO {literal(patron)} (FORMAT PARQUET, COMPRESSION ZSTD)")
            archivos = [patron]
        self.db.execute(f"CREATE VIEW {nombre} AS SELECT * FROM read_parquet({literal(patron)}, hive_partitioning={str(particion).lower()})")
        self.metricas["tablas"][nombre] = {
            "filas": self.valor(f"SELECT count(*) FROM {nombre}"),
            "bytes": sum(f.stat().st_size for f in archivos),
            "archivos": len(archivos),
        }

    def cargar_bronze(self):
        food = self.datos / "foodcom"
        wear = self.datos / "wearable"
        todo = sorted((wear / "mediciones").glob("*/*.jsonl.gz"))
        if not todo:
            raise FileNotFoundError(f"Faltan archivos de mediciones en {wear}. Consulte README.md.")
        archivos = [p for p in todo if str(PREVIO) <= p.parent.name < str(LIMITE_RECEPCION)]
        fijos = {"recetas": (food / "recipes.parquet", "read_parquet"),
                 "resenas": (food / "reviews.parquet", "read_parquet"),
                 "dispositivos": (wear / "dispositivos.csv", "read_csv"),
                 "comidas": (wear / "comidas.csv", "read_csv"),
                 "sesiones": (wear / "sesiones.jsonl", "read_json_objects")}
        for nombre, (path, lector) in fijos.items():
            if not path.is_file():
                raise FileNotFoundError(f"Falta {path}. Consulte README.md.")
            opciones = {"read_parquet": "", "read_csv": ", all_varchar=true, header=true",
                        "read_json_objects": ", format='newline_delimited'"}
            self.db.execute(f"CREATE VIEW bruto_{nombre} AS SELECT * FROM {lector}({literal(path)}{opciones[lector]})")
        self.db.execute(f"""CREATE VIEW bruto_mediciones AS SELECT * FROM
            read_json_objects({lista_sql(archivos)}, format='newline_delimited', filename=true)""")
        self.db.execute("CREATE TEMP TABLE zonas AS SELECT DISTINCT name FROM pg_timezone_names()")
        self.metricas["muestra"].update({
            "archivos_mediciones": len(archivos),
            "bytes_mediciones_gz": sum(f.stat().st_size for f in archivos),
            "dias_recepcion": len({f.parent.name for f in archivos}),
            "usuarios_foodcom": self.valor("SELECT count(DISTINCT AuthorId) FROM bruto_resenas"),
        })
        entradas = [path for path, _ in fijos.values()] + archivos
        (self.ruta / "manifiesto_entradas.json").write_text(json.dumps(
            [{"ruta": p.relative_to(self.datos).as_posix(), "bytes": p.stat().st_size} for p in entradas],
            ensure_ascii=False, indent=2), encoding="utf-8")
        return self.metricas["muestra"]

    def limpiar_referencias(self):
        self.guardar("recetas", """
            SELECT RecipeId::BIGINT AS receta_id, DatePublished::TIMESTAMP AS publicada_utc,
                   coalesce(nullif(trim(RecipeCategory), ''), 'Sin categoría') AS categoria,
                   CASE WHEN regexp_full_match(TotalTime, 'P([0-9]+D)?(T([0-9]+H)?([0-9]+M)?([0-9]+S)?)?')
                             AND regexp_matches(TotalTime, '[0-9]')
                        THEN coalesce(TRY_CAST(nullif(regexp_extract(TotalTime, '([0-9]+)D', 1), '') AS DOUBLE), 0) * 1440
                           + coalesce(TRY_CAST(nullif(regexp_extract(TotalTime, '([0-9]+)H', 1), '') AS DOUBLE), 0) * 60
                           + coalesce(TRY_CAST(nullif(regexp_extract(TotalTime, '([0-9]+)M', 1), '') AS DOUBLE), 0)
                           + coalesce(TRY_CAST(nullif(regexp_extract(TotalTime, '([0-9]+)S', 1), '') AS DOUBLE), 0) / 60
                   END AS tiempo_total_min,
                   CASE WHEN isfinite(Calories) AND Calories >= 0 THEN Calories END AS kcal_porcion,
                   CASE WHEN isfinite(ProteinContent) AND ProteinContent >= 0 THEN ProteinContent END AS proteina_porcion_g
            FROM bruto_recetas
            WHERE RecipeId > 0 AND RecipeId = trunc(RecipeId) AND try_cast(RecipeId AS BIGINT) IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY RecipeId ORDER BY DatePublished, Name, RecipeCategory,
                                         TotalTime, Calories, ProteinContent) = 1
        """)
        self.db.execute("""
            CREATE TEMP TABLE dispositivos_evaluados AS
            WITH tipado AS (
                SELECT nullif(trim(device_id), '') AS dispositivo_id, try_cast(AuthorId AS BIGINT) AS usuario_id,
                       modelo, try_cast(fecha_vinculacion AS TIMESTAMPTZ)::TIMESTAMP AS vinculado_utc,
                       try_cast(fecha_desvinculacion AS TIMESTAMPTZ)::TIMESTAMP AS desvinculado_utc,
                       nullif(trim(fecha_desvinculacion), '') AS desvinculado_original, zona_horaria
                FROM bruto_dispositivos
            )
            SELECT t.* EXCLUDE(desvinculado_original), CASE
                WHEN dispositivo_id IS NULL OR usuario_id IS NULL OR usuario_id <= 0 OR vinculado_utc IS NULL
                    THEN 'clave o vinculación inválida'
                WHEN (desvinculado_original IS NOT NULL AND desvinculado_utc IS NULL)
                  OR desvinculado_utc <= vinculado_utc THEN 'intervalo inválido'
                WHEN z.name IS NULL OR modelo NOT IN ('Pulso S', 'FitBand 2') OR modelo IS NULL
                    THEN 'zona o modelo inválido'
                ELSE 'conservar' END AS estado
            FROM tipado t LEFT JOIN zonas z ON t.zona_horaria = z.name
        """)
        self.metricas["calidad"]["dispositivos"] = self.distribucion("dispositivos_evaluados")
        self.guardar("dispositivos", """
            SELECT * EXCLUDE(estado) FROM dispositivos_evaluados WHERE estado = 'conservar'
            QUALIFY row_number() OVER (PARTITION BY dispositivo_id
                           ORDER BY vinculado_utc, usuario_id, desvinculado_utc, modelo, zona_horaria) = 1
        """)
        self.db.execute("CREATE TEMP TABLE cohorte AS SELECT DISTINCT usuario_id FROM dispositivos")
        self.metricas["muestra"]["usuarios_wearable"] = self.valor("SELECT count(*) FROM cohorte")

    def distribucion(self, tabla):
        return dict(self.filas(f"SELECT estado, count(*) FROM {tabla} GROUP BY estado ORDER BY estado"))

    def limpiar_mediciones(self):
        self.db.execute(f"""
            CREATE TEMP TABLE mediciones_evaluadas AS
            WITH extraido AS (
                SELECT from_json(json, '{{"device_id":"VARCHAR","dev":"VARCHAR","ts_medicion":"VARCHAR",
                    "timestamp":"BIGINT","ts_recepcion":"VARCHAR","received_at":"VARCHAR",
                    "frecuencia_cardiaca":"DOUBLE","fc":"DOUBLE","pasos":"DOUBLE","steps":"DOUBLE",
                    "calorias":"DOUBLE","kcal":"DOUBLE"}}') AS j, filename
                FROM bruto_mediciones
            ), tipado AS (
                SELECT nullif(trim(coalesce(j.device_id, j.dev)), '') AS dispositivo_id,
                    CASE WHEN j.device_id IS NOT NULL THEN 'Pulso S' WHEN j.dev IS NOT NULL THEN 'FitBand 2' END AS modelo,
                    coalesce(try_cast(j.ts_medicion AS TIMESTAMPTZ)::TIMESTAMP,
                             try(make_timestamp_ms(j.timestamp))) AS medicion_utc,
                    try_cast(coalesce(j.ts_recepcion, j.received_at) AS TIMESTAMPTZ)::TIMESTAMP AS recepcion_utc,
                    coalesce(j.frecuencia_cardiaca, j.fc) AS pulso,
                    coalesce(j.pasos, j.steps) AS pasos,
                    coalesce(j.calorias, j.kcal) AS kcal,
                    regexp_extract(replace(filename, chr(92), '/'), '([^/]+/[^/]+)$', 1) AS archivo
                FROM extraido
            )
            SELECT m.*, d.usuario_id, CASE
                WHEN m.dispositivo_id IS NULL OR medicion_utc IS NULL OR recepcion_utc IS NULL
                  OR NOT isfinite(medicion_utc) OR NOT isfinite(recepcion_utc) OR recepcion_utc < medicion_utc
                    THEN 'clave o marca temporal inválida'
                WHEN medicion_utc < {P} OR medicion_utc >= {B} THEN 'fuera de ventana de medición'
                WHEN d.dispositivo_id IS NULL THEN 'reloj sin maestro'
                WHEN m.modelo <> d.modelo OR medicion_utc < vinculado_utc OR medicion_utc >= desvinculado_utc
                    THEN 'modelo o vínculo inconsistente'
                WHEN pasos IS NULL OR NOT isfinite(pasos) OR pasos < 0 OR pasos <> trunc(pasos)
                  OR try_cast(pasos AS BIGINT) IS NULL OR kcal IS NULL OR NOT isfinite(kcal) OR kcal < 0
                    THEN 'pasos o calorías inválidos'
                ELSE 'candidato' END AS estado
            FROM tipado m LEFT JOIN dispositivos d USING (dispositivo_id)
        """)
        self.db.execute("""
            CREATE TEMP TABLE mediciones_unicas AS
            SELECT * EXCLUDE(estado) FROM mediciones_evaluadas WHERE estado = 'candidato'
            QUALIFY row_number() OVER (PARTITION BY dispositivo_id, medicion_utc
                       ORDER BY recepcion_utc, archivo, pasos, kcal, pulso NULLS LAST) = 1
        """)
        self.guardar("mediciones", f"""
            SELECT dispositivo_id, usuario_id, modelo, medicion_utc, recepcion_utc, pasos::BIGINT AS pasos,
                   kcal, CASE WHEN pulso BETWEEN 30 AND 230 THEN pulso END AS pulso, archivo,
                   {PARTICION.format('medicion_utc')}
            FROM mediciones_unicas
            ORDER BY usuario_id, medicion_utc
        """, particion=True)
        conteo = self.distribucion("mediciones_evaluadas")
        limpias = self.metricas["tablas"]["mediciones"]["filas"]
        duplicados = conteo.pop("candidato", 0) - limpias
        self.metricas["calidad"]["mediciones"] = {**conteo, "duplicado descartado": duplicados, "conservar": limpias}
        self.metricas["mediciones"] = self.tabla("""
            SELECT count_if(pulso IS NULL) AS pulso_nulo_origen,
                count_if(pulso IS NOT NULL AND NOT (pulso BETWEEN 30 AND 230)) AS pulso_anulado_por_rango,
                count_if(recepcion_utc > medicion_utc + INTERVAL 1 HOUR) AS tardias_mas_de_1h,
                round(max(epoch(recepcion_utc-medicion_utc))/3600, 2) AS demora_max_horas,
                count_if(recepcion_utc >= medicion_utc + INTERVAL 48 HOUR) AS tardias_48h_o_mas
            FROM mediciones_unicas
        """)[0]
        self.db.execute("DROP TABLE mediciones_evaluadas; DROP TABLE mediciones_unicas")
        return self.metricas["calidad"]["mediciones"]

    def guardar_evento(self, nombre, campos, identificador, tiempo, desempate):
        evaluados = f"{nombre}_evaluados"
        candidatos = self.distribucion(evaluados)
        self.guardar(nombre, f"""
            SELECT {campos}, {PARTICION.format(tiempo)} FROM {evaluados} WHERE estado = 'candidato'
            QUALIFY row_number() OVER (PARTITION BY {identificador}
                          ORDER BY {tiempo}, {desempate}) = 1
        """, particion=True)
        limpias = self.metricas["tablas"][nombre]["filas"]
        duplicados = candidatos.pop("candidato", 0) - limpias
        self.metricas["calidad"][nombre] = {**candidatos, "duplicado descartado": duplicados, "conservar": limpias}

    def limpiar_comidas(self):
        self.db.execute("""
            CREATE TEMP TABLE comidas_evaluados AS
            WITH tipado AS (
                SELECT nullif(trim(comida_id), '') AS comida_id, try_cast(AuthorId AS BIGINT) AS usuario_id,
                       try_cast(RecipeId AS BIGINT) AS receta_id,
                       try_cast(fecha_hora AS TIMESTAMPTZ)::TIMESTAMP AS comida_utc,
                       try_cast(porciones AS DECIMAL(15, 4)) AS porciones
                FROM bruto_comidas
            )
            SELECT t.*, CASE
                WHEN comida_id IS NULL OR comida_utc IS NULL OR NOT isfinite(comida_utc)
                    THEN 'clave o marca temporal inválida'
                WHEN r.receta_id IS NULL THEN 'receta sin catálogo'
                WHEN c.usuario_id IS NULL THEN 'usuario sin reloj en maestro'
                WHEN porciones IS NULL OR porciones <= 0 THEN 'porciones inválidas'
                ELSE 'candidato' END AS estado
            FROM tipado t LEFT JOIN recetas r USING (receta_id) LEFT JOIN cohorte c USING (usuario_id);

            CREATE TEMP TABLE comidas_por_id AS
            SELECT comida_id, usuario_id, receta_id, comida_utc, porciones
            FROM comidas_evaluados
            WHERE estado = 'candidato'
            QUALIFY row_number() OVER (
                PARTITION BY comida_id ORDER BY comida_utc, usuario_id, receta_id, porciones
            ) = 1;
        """)
        filas = self.filas("""
            SELECT comida_id, usuario_id, receta_id, porciones, comida_utc
            FROM comidas_por_id
            ORDER BY usuario_id, receta_id, porciones, comida_utc, comida_id
        """)
        repetidas = comidas_repetidas_por_contenido(filas)
        self.db.execute(
            "CREATE TEMP TABLE comidas_repetidas AS SELECT unnest(?::VARCHAR[]) AS comida_id",
            [repetidas],
        )

        ventana = f"(comida_utc >= {A} AND comida_utc < {B})"
        causas = dict(self.filas(f"""
            SELECT estado, count(*) FROM comidas_evaluados
            WHERE comida_utc IS NULL OR NOT isfinite(comida_utc) OR {ventana}
            GROUP BY estado ORDER BY estado
        """))
        candidatas = causas.pop("candidato", 0)
        unicas_por_id = self.valor(f"SELECT count(*) FROM comidas_por_id WHERE {ventana}")
        self.guardar("comidas", f"""
            SELECT comida_id, usuario_id, receta_id, comida_utc, porciones, {PARTICION.format("comida_utc")}
            FROM comidas_por_id ANTI JOIN comidas_repetidas USING (comida_id)
            WHERE {ventana}
        """, particion=True)
        limpias = self.metricas["tablas"]["comidas"]["filas"]
        duplicados_contenido = unicas_por_id - limpias
        self.metricas["calidad"]["comidas"] = {
            **causas,
            "duplicado descartado": candidatas - unicas_por_id,
            "duplicado por contenido descartado": duplicados_contenido,
            "conservar": limpias,
        }
        self.metricas["deduplicacion_comidas"] = {
            "ventana_segundos": int(VENTANA_COMIDA_DUPLICADA.total_seconds()),
            "duplicados_en_archivo": len(repetidas),
            "duplicados_en_muestra": duplicados_contenido,
        }

    def limpiar_eventos(self):
        self.limpiar_comidas()
        self.db.execute(f"""
            CREATE TEMP TABLE resenas_evaluados AS
            SELECT ReviewId AS resena_id, CAST(AuthorId AS BIGINT) AS usuario_id,
                   CAST(RecipeId AS BIGINT) AS receta_id, DateSubmitted::TIMESTAMP AS resena_utc,
                   Rating AS rating, CASE
                       WHEN ReviewId IS NULL OR ReviewId <= 0 THEN 'clave inválida'
                       WHEN rec.receta_id IS NULL THEN 'receta sin catálogo'
                       WHEN Rating IS NULL OR Rating < 0 OR Rating > 5 THEN 'rating inválido'
                       ELSE 'candidato' END AS estado
            FROM bruto_resenas b JOIN cohorte c ON b.AuthorId = c.usuario_id
            LEFT JOIN recetas rec ON rec.receta_id = b.RecipeId
            WHERE DateSubmitted >= {A} AND DateSubmitted < {B}
        """)
        self.guardar_evento("resenas", "resena_id, usuario_id, receta_id, resena_utc, rating",
                           "resena_id", "resena_utc", "usuario_id, receta_id, rating")
        self.metricas["rating_cero_conservado_sin_etiqueta"] = self.valor(
            "SELECT count_if(rating = 0) FROM resenas"
        )
        self.db.execute(f"""
            CREATE TEMP TABLE sesiones_evaluados AS
            WITH extraido AS (
                SELECT from_json(json, '{{"session_id":"VARCHAR","device_id":"VARCHAR",
                      "tipo":"VARCHAR","inicio":"VARCHAR","fin":"VARCHAR",
                      "distancia_km":"DOUBLE","calorias":"DOUBLE"}}') AS j FROM bruto_sesiones
            ), tipado AS (
                SELECT nullif(trim(j.session_id), '') AS sesion_id, j.device_id AS dispositivo_id, j.tipo,
                       try_cast(j.inicio AS TIMESTAMPTZ)::TIMESTAMP AS inicio_utc,
                       try_cast(j.fin AS TIMESTAMPTZ)::TIMESTAMP AS fin_utc,
                       j.distancia_km, j.calorias AS kcal
                FROM extraido
            )
            SELECT s.*, d.usuario_id, CASE
                WHEN sesion_id IS NULL OR inicio_utc IS NULL OR fin_utc IS NULL OR NOT isfinite(inicio_utc)
                  OR NOT isfinite(fin_utc) OR fin_utc <= inicio_utc THEN 'clave o intervalo inválido'
                WHEN d.dispositivo_id IS NULL THEN 'reloj sin maestro'
                WHEN inicio_utc < vinculado_utc OR fin_utc > desvinculado_utc THEN 'vínculo inconsistente'
                ELSE 'candidato' END AS estado
            FROM tipado s LEFT JOIN dispositivos d USING (dispositivo_id)
            WHERE inicio_utc IS NULL OR NOT isfinite(inicio_utc) OR
                  (inicio_utc < {B} AND (inicio_utc >= {P} OR fin_utc > {P}))
        """)
        self.guardar_evento("sesiones", "sesion_id, dispositivo_id, usuario_id, tipo, inicio_utc, fin_utc, distancia_km, kcal",
                           "sesion_id", "inicio_utc", "dispositivo_id, fin_utc, tipo, distancia_km, kcal")
        return self.metricas["calidad"]

    def publicar(self):
        """Reemplaza de forma atómica el puntero activo y conserva los snapshots anteriores."""
        (self.ruta / "metricas.json").write_text(json.dumps(
            self.metricas, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        self.db.close()
        temporal = self.raiz / f".{self.ruta.name}.json"
        temporal.write_text(json.dumps({"snapshot": self.ruta.name}, indent=2), encoding="utf-8")
        os.replace(temporal, self.raiz / "actual.json")
        return self.ruta.name

