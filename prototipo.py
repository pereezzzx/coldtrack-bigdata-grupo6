"""
ColdTrack · prototipo del lago de datos (AE03, grupo 6).

Construye el lago desde cero con los datos de ./datos (generar_datos.py):
  bronze  -> copia sin tocar de cada fichero, en una carpeta con su fecha de carga
  silver  -> esquema declarado, reglas de calidad medidas, rechazos apartados con su motivo;
             lecturas y eventos en Delta Lake, operativa y maestros en Parquet
  gold    -> una tabla por pregunta de negocio
y responde a las cinco preguntas.
Uso:  python prototipo.py   (desde la carpeta del proyecto, después de python generar_datos.py)

Autora: Emma Suárez Galiñanes
"""
import duckdb, deltalake, glob, os, shutil, sys, time
from deltalake import write_deltalake

DATOS, LAGO = "datos", "lago"
FECHA_CARGA = "2026-11-26"            # día en que llega la exportación (bronze se organiza por esta fecha)
DIA_SENSORES = "2026-11-25"
FIN_OPERATIVA = "2026-11-25"
CLIENTE_P1 = "CLI-0042"

con = duckdb.connect()
con.sql("INSTALL delta; LOAD delta;")
T0 = time.time()
TIEMPOS = []


def titulo(t):
    print("\n" + "=" * 100 + f"\n{t}\n" + "=" * 100)


def tabla(sql, max_filas=20):
    """Ejecuta una consulta e imprime el resultado como tabla de texto, con el número total de filas."""
    cols = [c[0] for c in con.sql("DESCRIBE " + sql).fetchall()]
    filas = con.sql(sql).fetchall()
    vis = [["" if v is None else str(v) for v in f] for f in filas[:max_filas]]
    anchos = [max([len(cols[i])] + [len(r[i]) for r in vis]) for i in range(len(cols))]
    linea = "+-" + "-+-".join("-" * a for a in anchos) + "-+"
    print(linea)
    print("| " + " | ".join(cols[i] + " " * (anchos[i] - len(cols[i])) for i in range(len(cols))) + " |")
    print(linea)
    for r in vis:
        print("| " + " | ".join(r[i] + " " * (anchos[i] - len(r[i])) for i in range(len(cols))) + " |")
    print(linea)
    print(f"({len(filas)} fila{'s' if len(filas) != 1 else ''}{', se muestran ' + str(max_filas) if len(filas) > max_filas else ''})")


def uno(sql):
    """Primer valor de la primera fila."""
    return con.sql(sql).fetchall()[0][0]


def paso(nombre, inicio):
    TIEMPOS.append((nombre, time.time() - inicio))
    print(f"[{nombre}: {time.time() - inicio:.2f} s]")


def tam(ruta):
    if os.path.isfile(ruta):
        return os.path.getsize(ruta)
    return sum(os.path.getsize(f) for f in glob.glob(ruta + "/**/*", recursive=True) if os.path.isfile(f))


# =====================================================================================================
titulo("0 · Entorno y lago vacío")
print("python", sys.version.split()[0], "| duckdb", duckdb.__version__, "| deltalake", deltalake.__version__)
shutil.rmtree(LAGO, ignore_errors=True)
print("lago/ borrado: se construye desde cero")

# =====================================================================================================
titulo("1 · BRONZE: cada fichero tal como llega, con su fecha de carga (no se toca)")
t = time.time()
fuentes = {"operativa": "operativa/*.csv", "sensores": "sensores/*.jsonl", "logs_app": "logs/*.jsonl", "aemet": "aemet/*.json"}
BR = {k: f"{LAGO}/bronze/{k}/fecha_carga={FECHA_CARGA}" for k in fuentes}
for fuente, patron in fuentes.items():
    os.makedirs(BR[fuente], exist_ok=True)
    for f in sorted(glob.glob(f"{DATOS}/{patron}")):
        shutil.copy(f, BR[fuente])
con.sql("CREATE TABLE inventario_bronze(fuente VARCHAR, fichero VARCHAR, filas BIGINT, mb DOUBLE)")
for fuente in fuentes:
    for f in sorted(glob.glob(f"{BR[fuente]}/*.*")):
        lector = f"'{f}'" if f.endswith(".csv") else f"read_json_auto('{f}')"
        n = uno(f"SELECT count(*) FROM {lector}")
        con.sql(f"INSERT INTO inventario_bronze VALUES ('{fuente}', '{os.path.basename(f)}', {n}, {os.path.getsize(f) / 1e6})")
tabla("SELECT fuente, fichero, filas, round(mb, 2) AS mb FROM inventario_bronze ORDER BY fuente, fichero", 30)
tabla("SELECT sum(filas) AS filas_en_bronze, round(sum(mb), 1) AS mb FROM inventario_bronze")
paso("bronze", t)

# =====================================================================================================
titulo("2 · SILVER: esquema declarado, reglas de calidad y rechazos con su motivo")
for carpeta in ("silver/rechazos", "silver/operativa", "gold"):
    os.makedirs(f"{LAGO}/{carpeta}", exist_ok=True)
CALIDAD = []          # (tabla, regla, filas_afectadas, acción)

# --- maestros y operativa (CSV): el esquema se declara con types, como en la sesión 13
t = time.time()
TIPOS = {
    "provincias": {"cod_provincia": "VARCHAR", "nombre": "VARCHAR", "comunidad": "VARCHAR", "lat": "DOUBLE", "lon": "DOUBLE"},
    "modelos_camion": {"id_modelo": "VARCHAR", "marca": "VARCHAR", "modelo": "VARCHAR", "capacidad_kg": "INTEGER"},
    "camiones": {"id_camion": "VARCHAR", "matricula": "VARCHAR", "id_modelo": "VARCHAR", "cod_provincia_base": "VARCHAR", "fecha_alta": "DATE"},
    "almacenes": {"id_almacen": "VARCHAR", "nombre": "VARCHAR", "cod_provincia": "VARCHAR"},
    "camaras": {"id_camara": "VARCHAR", "id_almacen": "VARCHAR", "capacidad_palets": "INTEGER", "tipo_frio": "VARCHAR"},
    "sensores": {"id_sensor": "VARCHAR", "tipo_dispositivo": "VARCHAR", "id_camion": "VARCHAR", "id_camara": "VARCHAR", "firmware": "VARCHAR"},
    "tarifas": {"id_tarifa": "VARCHAR", "tipo_carga": "VARCHAR", "base_eur": "DECIMAL(8,2)", "eur_km": "DECIMAL(6,3)", "eur_kg": "DECIMAL(6,4)",
                "recargo_urgente": "DECIMAL(4,2)"},
    "clientes": {"id_cliente": "VARCHAR", "cif": "VARCHAR", "razon_social": "VARCHAR", "email": "VARCHAR", "cod_provincia": "VARCHAR",
                 "sector": "VARCHAR", "fecha_alta": "DATE"},
    "envios": {"id_envio": "VARCHAR", "id_reserva": "VARCHAR", "id_cliente": "VARCHAR", "cod_origen": "VARCHAR", "cod_destino": "VARCHAR",
               "tipo_carga": "VARCHAR", "peso_kg": "INTEGER", "urgente": "BOOLEAN", "km": "DOUBLE", "fecha_recogida": "TIMESTAMP",
               "fecha_entrega": "TIMESTAMP", "id_camion": "VARCHAR", "id_tarifa": "VARCHAR", "importe_eur": "DECIMAL(10,2)"},
    "reservas": {"id_reserva": "VARCHAR", "id_cliente": "VARCHAR", "fecha_reserva": "TIMESTAMP", "recurso": "VARCHAR", "id_camion": "VARCHAR",
                 "id_camara": "VARCHAR", "inicio": "TIMESTAMP", "fin": "TIMESTAMP", "tipo_carga": "VARCHAR", "estado": "VARCHAR"},
    "facturas": {"id_factura": "VARCHAR", "id_reserva": "VARCHAR", "id_cliente": "VARCHAR", "fecha_emision": "DATE", "importe_eur": "DECIMAL(10,2)",
                 "estado": "VARCHAR"},
}
for nombre, columnas in TIPOS.items():
    tipos = ", ".join(f"'{c}': '{ty}'" for c, ty in columnas.items())
    con.sql(f"CREATE TABLE s_{nombre} AS SELECT * FROM read_csv('{BR['operativa']}/{nombre}.csv', types = {{{tipos}}})")

# reglas de la operativa: la exportación viene de una base ACID, pero se comprueba que los códigos casan
reglas_operativa = [
    ("envios", "envío cuya reserva no existe",
     "SELECT count(*) FROM s_envios e LEFT JOIN s_reservas r ON r.id_reserva = e.id_reserva WHERE r.id_reserva IS NULL"),
    ("envios", "fecha de entrega anterior a la de recogida", "SELECT count(*) FROM s_envios WHERE fecha_entrega < fecha_recogida"),
    ("envios", "provincia de origen o destino desconocida",
     "SELECT count(*) FROM s_envios WHERE cod_origen NOT IN (SELECT cod_provincia FROM s_provincias) "
     "OR cod_destino NOT IN (SELECT cod_provincia FROM s_provincias)"),
    ("facturas", "factura de una reserva cancelada",
     "SELECT count(*) FROM s_facturas f INNER JOIN s_reservas r ON r.id_reserva = f.id_reserva WHERE r.estado = 'cancelada'"),
    ("reservas", "id_reserva repetido", "SELECT count(*) - count(DISTINCT id_reserva) FROM s_reservas"),
]
for nombre, regla, consulta in reglas_operativa:
    CALIDAD.append((nombre, regla, uno(consulta), "comprobación"))
for nombre in TIPOS:
    con.sql(f"COPY s_{nombre} TO '{LAGO}/silver/operativa/{nombre}.parquet' (FORMAT parquet)")
paso("silver · maestros y operativa", t)

# --- lecturas de sensores (JSON por líneas): R0 duplicados, R1 formato de fecha, R2 sensor sin alta, R3 temperatura imposible
t = time.time()
con.sql(f"""CREATE TABLE lect_bronze AS SELECT * FROM read_json_auto('{BR['sensores']}/*.jsonl',
    columns = {{sensor_id: 'VARCHAR', tipo_dispositivo: 'VARCHAR', id_camion: 'VARCHAR', id_camara: 'VARCHAR', ts: 'VARCHAR',
               temp_int_c: 'DOUBLE', temp: 'DOUBLE', humedad_pct: 'DOUBLE', puerta: 'VARCHAR', motor: 'VARCHAR', compresor: 'VARCHAR',
               velocidad_kmh: 'DOUBLE', lat: 'DOUBLE', lon: 'DOUBLE', combustible_l: 'DOUBLE', fw: 'VARCHAR'}})""")
n_bronze = uno("SELECT count(*) FROM lect_bronze")
con.sql("""CREATE TABLE lect_tipada AS
    SELECT *, CASE WHEN ts LIKE '____-__-__T__:__:__' THEN CAST(ts AS TIMESTAMP) END AS ts_ok,
           coalesce(temp_int_c, temp) AS t_int,
           row_number() OVER (PARTITION BY sensor_id, ts ORDER BY sensor_id) AS copia
    FROM lect_bronze""")
con.sql("""CREATE TABLE lect_rechazos AS
    SELECT *, CASE WHEN ts_ok IS NULL THEN 'R1 marca de tiempo con otro formato'
                   WHEN sensor_id NOT IN (SELECT id_sensor FROM s_sensores) THEN 'R2 sensor no registrado en el maestro'
                   WHEN t_int IS NULL OR t_int < -40 OR t_int > 40 THEN 'R3 temperatura nula o fuera del rango físico (-40..40 °C)'
              END AS motivo
    FROM lect_tipada
    WHERE copia = 1 AND (ts_ok IS NULL OR sensor_id NOT IN (SELECT id_sensor FROM s_sensores) OR t_int IS NULL OR t_int < -40 OR t_int > 40)""")
duplicados = uno("SELECT count(*) FROM lect_tipada WHERE copia > 1")
con.sql(f"""CREATE TABLE s_lecturas AS
    SELECT sensor_id, tipo_dispositivo, coalesce(id_camion, id_camara) AS id_dispositivo, ts_ok AS ts, CAST(ts_ok AS DATE) AS fecha,
           round(t_int, 2) AS temp_int_c, humedad_pct, puerta = 'abierta' AS puerta_abierta, motor, compresor,
           velocidad_kmh, lat, lon, combustible_l, fw, CAST('{FECHA_CARGA}' AS DATE) AS fecha_carga
    FROM lect_tipada
    WHERE copia = 1 AND ts_ok IS NOT NULL AND sensor_id IN (SELECT id_sensor FROM s_sensores) AND t_int BETWEEN -40 AND 40
    ORDER BY sensor_id, ts""")
CALIDAD.append(("lecturas", "R0 lectura duplicada (mismo sensor y misma marca de tiempo)", duplicados, "se conserva una"))
for motivo, n in con.sql("SELECT motivo, count(*) FROM lect_rechazos GROUP BY motivo ORDER BY motivo").fetchall():
    CALIDAD.append(("lecturas", motivo, n, "a rechazos"))
con.sql(f"COPY (SELECT * EXCLUDE (ts_ok, copia) FROM lect_rechazos) TO '{LAGO}/silver/rechazos/lecturas.parquet' (FORMAT parquet)")
write_deltalake(f"{LAGO}/silver/lecturas", con.sql("SELECT * FROM s_lecturas").to_arrow_table(), mode="overwrite",
                partition_by=["fecha", "tipo_dispositivo"])
con.sql(f"CREATE OR REPLACE VIEW silver_lecturas AS SELECT * FROM delta_scan('{LAGO}/silver/lecturas')")
n_silver = uno("SELECT count(*) FROM silver_lecturas")
print(f"lecturas: {n_bronze:,} en bronze -> {n_silver:,} en silver ({n_bronze - n_silver:,} fuera: duplicados y rechazos)")
json_mb = os.path.getsize(glob.glob(f"{BR['sensores']}/*.jsonl")[0]) / 1e6
delta_mb = tam(f"{LAGO}/silver/lecturas") / 1e6
print(f"tamaño de un día de lecturas: JSON {json_mb:.1f} MB -> Delta/Parquet {delta_mb:.1f} MB (x{json_mb / delta_mb:.1f} menos)")
print(f"a escala del supuesto (3,45 GB/día de JSON): ~{3.45 / (json_mb / delta_mb):.2f} GB/día en Parquet, "
      f"~{3.45 / (json_mb / delta_mb) * 365 / 1000:.2f} TB/año")
paso("silver · lecturas de sensores", t)

# --- eventos de la aplicación (JSON por líneas): R5 nombre de provincia a código, R4 sin resolver
t = time.time()
con.sql(f"""CREATE TABLE ev_bronze AS SELECT * FROM read_json_auto('{BR['logs_app']}/*.jsonl',
    columns = {{ts: 'VARCHAR', evento: 'VARCHAR', id_usuario: 'VARCHAR', id_cliente: 'VARCHAR', id_sesion: 'VARCHAR', app: 'VARCHAR',
               version: 'VARCHAR', origen: 'VARCHAR', destino: 'VARCHAR', origen_nombre: 'VARCHAR', destino_nombre: 'VARCHAR',
               tipo_carga: 'VARCHAR', peso_kg: 'INTEGER', precio_ofrecido: 'DOUBLE', importe: 'DOUBLE', elemento: 'VARCHAR'}})""")
con.sql("""CREATE TABLE ev_resuelto AS
    SELECT e.*, CAST(e.ts AS TIMESTAMP) AS ts_ok,
           coalesce(e.origen, po.cod_provincia) AS cod_origen, coalesce(e.destino, pd.cod_provincia) AS cod_destino,
           e.evento IN ('busqueda_ruta', 'cotizacion', 'reserva_iniciada', 'pago_completado') AS es_de_ruta
    FROM ev_bronze e
    LEFT JOIN s_provincias po ON lower(po.nombre) = lower(e.origen_nombre)
    LEFT JOIN s_provincias pd ON lower(pd.nombre) = lower(e.destino_nombre)""")
normalizados = uno("""SELECT count(*) FROM ev_resuelto
                      WHERE origen_nombre IS NOT NULL AND cod_origen IS NOT NULL AND cod_destino IS NOT NULL""")
con.sql("""CREATE TABLE ev_rechazos AS SELECT *, 'R4 evento de ruta con una provincia que no se puede resolver' AS motivo
           FROM ev_resuelto WHERE es_de_ruta AND (cod_origen IS NULL OR cod_destino IS NULL)""")
CALIDAD.append(("eventos_app", "R5 provincia escrita por la app 3.2.5 (nombre) traducida a su código",
                normalizados, "se corrige"))
CALIDAD.append(("eventos_app", "R4 evento de ruta con una provincia que no se puede resolver",
                uno("SELECT count(*) FROM ev_rechazos"), "a rechazos"))
con.sql(f"COPY ev_rechazos TO '{LAGO}/silver/rechazos/eventos_app.parquet' (FORMAT parquet)")
eventos = con.sql("""SELECT ts_ok AS ts, CAST(ts_ok AS DATE) AS fecha, evento, id_usuario, id_cliente, id_sesion, app, version,
                            cod_origen, cod_destino, tipo_carga, peso_kg, precio_ofrecido, importe, elemento
                     FROM ev_resuelto WHERE NOT (es_de_ruta AND (cod_origen IS NULL OR cod_destino IS NULL)) ORDER BY ts""")
write_deltalake(f"{LAGO}/silver/eventos_app", eventos.to_arrow_table(), mode="overwrite", partition_by=["fecha"])
con.sql(f"CREATE OR REPLACE VIEW silver_eventos AS SELECT * FROM delta_scan('{LAGO}/silver/eventos_app')")
print(f"eventos: {uno('SELECT count(*) FROM ev_bronze'):,} en bronze -> "
      f"{uno('SELECT count(*) FROM silver_eventos'):,} en silver")
paso("silver · eventos de la aplicación", t)

# --- temperatura exterior (JSON): el código de zona es el de la provincia (Z28 -> 28)
t = time.time()
con.sql(f"""CREATE TABLE s_aemet AS
    SELECT replace(idema, 'Z', '') AS cod_zona, ubi AS zona, lat, lon, CAST(fint AS TIMESTAMP) AS hora, ta AS temp_ext_c, hr AS humedad_ext
    FROM read_json_auto('{BR['aemet']}/*.json',
                   columns = {{idema: 'VARCHAR', ubi: 'VARCHAR', lat: 'DOUBLE', lon: 'DOUBLE', fint: 'VARCHAR', ta: 'DOUBLE', hr: 'DOUBLE'}})""")
CALIDAD.append(("aemet", "observación sin temperatura", uno("SELECT count(*) FROM s_aemet WHERE temp_ext_c IS NULL"), "comprobación"))
con.sql(f"COPY s_aemet TO '{LAGO}/silver/aemet.parquet' (FORMAT parquet)")
paso("silver · temperatura exterior (AEMET)", t)

titulo("2b · Informe de calidad de silver")
con.sql("CREATE TABLE calidad(tabla VARCHAR, regla VARCHAR, filas BIGINT, accion VARCHAR)")
for nombre, regla, n, accion in CALIDAD:
    con.sql(f"INSERT INTO calidad VALUES ('{nombre}', '{regla}', {n}, '{accion}')")
tabla("SELECT tabla, regla, filas, accion FROM calidad ORDER BY tabla, regla", 30)
con.sql(f"COPY calidad TO '{LAGO}/silver/rechazos/informe_calidad.csv' (FORMAT csv, HEADER)")

# =====================================================================================================
titulo("3 · GOLD: una tabla por pregunta")
for nombre in TIPOS:
    con.sql(f"CREATE OR REPLACE VIEW silver_{nombre} AS SELECT * FROM '{LAGO}/silver/operativa/{nombre}.parquet'")

t = time.time()
con.sql(f"""COPY (
    SELECT tipo_carga, count(*) AS envios, round(avg(importe_eur), 2) AS tarifa_media_eur,
           round(median(importe_eur), 2) AS tarifa_mediana_eur, round(avg(importe_eur / km), 3) AS eur_por_km_medio,
           DATE '{FIN_OPERATIVA}' - INTERVAL 89 DAY AS desde, DATE '{FIN_OPERATIVA}' AS hasta
    FROM silver_envios
    WHERE fecha_recogida >= DATE '{FIN_OPERATIVA}' - INTERVAL 89 DAY AND fecha_recogida < DATE '{FIN_OPERATIVA}' + INTERVAL 1 DAY
    GROUP BY tipo_carga ORDER BY tipo_carga) TO '{LAGO}/gold/p2_tarifa_media_tipo_carga.parquet' (FORMAT parquet)""")
paso("gold · P2 tarifa media por tipo de carga", t)

# P3: cada lectura de camión en marcha se asigna a la estación AEMET más cercana a su posición (con la posición redondeada
# a una décima de grado, unos 11 km) y a la observación de su hora
t = time.time()
con.sql(f"""COPY (
    WITH lect AS (
        SELECT id_dispositivo AS id_camion, ts, round(lat, 1) AS lat_r, round(lon, 1) AS lon_r, combustible_l
        FROM silver_lecturas WHERE tipo_dispositivo = 'camion' AND motor = 'en_marcha'),
    estaciones AS (SELECT DISTINCT cod_zona, lat, lon FROM s_aemet),
    posiciones AS (SELECT DISTINCT lat_r, lon_r FROM lect),
    cercana AS (
        SELECT lat_r, lon_r, cod_zona
        FROM (SELECT p.lat_r, p.lon_r, e.cod_zona,
                     row_number() OVER (PARTITION BY p.lat_r, p.lon_r
                                        ORDER BY (e.lat - p.lat_r) * (e.lat - p.lat_r) + (e.lon - p.lon_r) * (e.lon - p.lon_r)) AS puesto
              FROM posiciones p CROSS JOIN estaciones e) AS ordenadas
        WHERE puesto = 1),
    con_temp AS (
        SELECT l.id_camion, l.combustible_l, a.temp_ext_c,
               CASE WHEN a.temp_ext_c < 10 THEN '1 · < 10 °C' WHEN a.temp_ext_c <= 25 THEN '2 · 10-25 °C' ELSE '3 · > 25 °C' END AS tramo
        FROM lect l
        INNER JOIN cercana c ON c.lat_r = l.lat_r AND c.lon_r = l.lon_r
        INNER JOIN s_aemet a ON a.cod_zona = c.cod_zona AND a.hora = date_trunc('hour', l.ts))
    SELECT m.marca || ' ' || m.modelo AS modelo, c.tramo, count(*) AS lecturas, round(count(*) * 15 / 3600.0, 1) AS horas,
           round(sum(c.combustible_l), 1) AS litros, round(sum(c.combustible_l) / (count(*) * 15 / 3600.0), 2) AS litros_hora,
           round(avg(c.temp_ext_c), 1) AS temp_ext_media
    FROM con_temp c
    INNER JOIN silver_camiones k ON k.id_camion = c.id_camion
    INNER JOIN silver_modelos_camion m ON m.id_modelo = k.id_modelo
    GROUP BY ALL ORDER BY modelo, tramo) TO '{LAGO}/gold/p3_consumo_modelo_tramo.parquet' (FORMAT parquet)""")
paso("gold · P3 consumo por modelo y temperatura exterior", t)

t = time.time()
con.sql(f"""COPY (
    WITH cot AS (
        SELECT cod_origen, cod_destino, count(*) AS cotizaciones FROM silver_eventos
        WHERE evento = 'cotizacion' AND ts >= DATE '{FIN_OPERATIVA}' - INTERVAL 29 DAY GROUP BY ALL),
    env AS (
        SELECT cod_origen, cod_destino, count(*) AS envios FROM silver_envios
        WHERE fecha_recogida >= DATE '{FIN_OPERATIVA}' - INTERVAL 29 DAY AND fecha_recogida < DATE '{FIN_OPERATIVA}' + INTERVAL 1 DAY
        GROUP BY ALL)
    SELECT po.nombre || ' - ' || pd.nombre AS ruta, c.cod_origen, c.cod_destino, c.cotizaciones, coalesce(e.envios, 0) AS envios,
           round(100.0 * coalesce(e.envios, 0) / c.cotizaciones, 2) AS conversion_pct
    FROM cot c
    LEFT JOIN env e ON e.cod_origen = c.cod_origen AND e.cod_destino = c.cod_destino
    INNER JOIN silver_provincias po ON po.cod_provincia = c.cod_origen
    INNER JOIN silver_provincias pd ON pd.cod_provincia = c.cod_destino
    ORDER BY c.cotizaciones DESC) TO '{LAGO}/gold/p4_conversion_ruta.parquet' (FORMAT parquet)""")
paso("gold · P4 conversión por ruta", t)

# P5: alerta si la temperatura sube 2 °C o más sobre la lectura anterior y supera el límite de la carga (8 °C refrigerada, -18 °C congelada),
# o si la puerta está abierta con el camión en marcha o en una cámara entre las 22:00 y las 06:00
t = time.time()
con.sql(f"""COPY (
    WITH l AS (
        SELECT sensor_id, tipo_dispositivo, id_dispositivo, ts, temp_int_c, puerta_abierta, velocidad_kmh,
               temp_int_c - lag(temp_int_c) OVER (PARTITION BY sensor_id ORDER BY ts) AS salto_c
        FROM silver_lecturas),
    carga AS (                       -- envío en curso (camión) o reserva en vigor (cámara) en el instante de la lectura
        SELECT l.*, coalesce(e.id_envio, r.id_reserva) AS referencia, coalesce(e.tipo_carga, r.tipo_carga) AS tipo_carga
        FROM l
        LEFT JOIN silver_envios e ON l.tipo_dispositivo = 'camion' AND e.id_camion = l.id_dispositivo
                                  AND l.ts BETWEEN e.fecha_recogida AND e.fecha_entrega
        LEFT JOIN silver_reservas r ON l.tipo_dispositivo = 'camara' AND r.id_camara = l.id_dispositivo AND r.estado <> 'cancelada'
                                  AND l.ts BETWEEN r.inicio AND r.fin)
    SELECT ts, tipo_dispositivo, id_dispositivo, referencia, tipo_carga, temp_int_c, round(salto_c, 2) AS salto_c, velocidad_kmh,
           CASE WHEN salto_c >= 2 AND ((tipo_carga = 'refrigerada' AND temp_int_c > 8) OR (tipo_carga = 'congelada' AND temp_int_c > -18))
                     THEN 'subida brusca de temperatura'
                WHEN puerta_abierta AND tipo_dispositivo = 'camion' AND velocidad_kmh > 0 THEN 'puerta abierta en marcha'
                WHEN puerta_abierta AND tipo_dispositivo = 'camara' AND (EXTRACT(HOUR FROM ts) >= 22 OR EXTRACT(HOUR FROM ts) < 6)
                     THEN 'puerta abierta fuera de turno'
           END AS alerta,
           referencia IS NOT NULL AS carga_activa
    FROM carga
    WHERE (salto_c >= 2 AND ((tipo_carga = 'refrigerada' AND temp_int_c > 8) OR (tipo_carga = 'congelada' AND temp_int_c > -18)))
       OR (puerta_abierta AND tipo_dispositivo = 'camion' AND velocidad_kmh > 0)
       OR (puerta_abierta AND tipo_dispositivo = 'camara' AND (EXTRACT(HOUR FROM ts) >= 22 OR EXTRACT(HOUR FROM ts) < 6))
    ORDER BY ts) TO '{LAGO}/gold/p5_alertas_carga.parquet' (FORMAT parquet)""")
paso("gold · P5 alertas de carga", t)

for f in sorted(glob.glob(f"{LAGO}/gold/*.parquet")):
    ruta = f.replace(os.sep, "/")
    n = uno(f"SELECT count(*) FROM read_parquet('{ruta}')")
    print(f"{ruta:55} {n:>6} filas  {os.path.getsize(f) / 1e3:7.1f} KB")

# catálogo: vistas con nombre en lugar de rutas, como en la sesión 13
con.sql(f"ATTACH '{LAGO}/catalogo.duckdb' AS coldtrack")
for nombre in TIPOS:
    con.sql(f"CREATE OR REPLACE VIEW coldtrack.silver_{nombre} AS SELECT * FROM '{LAGO}/silver/operativa/{nombre}.parquet'")
con.sql(f"CREATE OR REPLACE VIEW coldtrack.silver_aemet AS SELECT * FROM '{LAGO}/silver/aemet.parquet'")
con.sql(f"CREATE OR REPLACE VIEW coldtrack.silver_lecturas AS SELECT * FROM delta_scan('{LAGO}/silver/lecturas')")
con.sql(f"CREATE OR REPLACE VIEW coldtrack.silver_eventos_app AS SELECT * FROM delta_scan('{LAGO}/silver/eventos_app')")
for f in sorted(glob.glob(f"{LAGO}/gold/*.parquet")):
    con.sql(f"CREATE OR REPLACE VIEW coldtrack.gold_{os.path.basename(f)[:-8]} AS SELECT * FROM '{f.replace(os.sep, '/')}'")
vistas = con.sql("SELECT view_name FROM duckdb_views() WHERE database_name = 'coldtrack' ORDER BY view_name").fetchall()
print(f"\ncatálogo {LAGO}/catalogo.duckdb:", ", ".join(v[0] for v in vistas))

# =====================================================================================================
titulo(f"P1 · Detalle: envíos, reservas canceladas y facturas de {CLIENTE_P1} en los últimos tres meses")
t = time.time()
desde = f"DATE '{FIN_OPERATIVA}' - INTERVAL '3 months'"
tabla(f"""SELECT 'envíos realizados' AS concepto, count(*) AS numero, sum(importe_eur) AS importe_eur FROM silver_envios
          WHERE id_cliente = '{CLIENTE_P1}' AND fecha_recogida >= {desde}
          UNION ALL SELECT 'reservas canceladas', count(*), NULL FROM silver_reservas
          WHERE id_cliente = '{CLIENTE_P1}' AND estado = 'cancelada' AND inicio >= {desde}
          UNION ALL SELECT 'facturas (' || estado || ')', count(*), sum(importe_eur) FROM silver_facturas
          WHERE id_cliente = '{CLIENTE_P1}' AND fecha_emision >= {desde} GROUP BY estado
          ORDER BY concepto""")
tabla(f"""SELECT e.id_envio, e.fecha_recogida, po.nombre AS origen, pd.nombre AS destino, e.tipo_carga, e.importe_eur, f.id_factura, f.estado
          FROM silver_envios e
          INNER JOIN silver_provincias po ON po.cod_provincia = e.cod_origen
          INNER JOIN silver_provincias pd ON pd.cod_provincia = e.cod_destino
          LEFT JOIN silver_facturas f ON f.id_reserva = e.id_reserva
          WHERE e.id_cliente = '{CLIENTE_P1}' AND e.fecha_recogida >= {desde}
          ORDER BY e.fecha_recogida DESC""", 8)
paso("P1", t)

titulo("P2 · Resumen: tarifa media por envío según el tipo de carga (último trimestre)")
t = time.time()
tabla(f"SELECT * FROM '{LAGO}/gold/p2_tarifa_media_tipo_carga.parquet' ORDER BY tipo_carga")
paso("P2", t)

titulo("P3 · Resumen: litros por hora de cada modelo de camión según la temperatura exterior")
t = time.time()
tabla(f"SELECT * FROM '{LAGO}/gold/p3_consumo_modelo_tramo.parquet' ORDER BY modelo, tramo")
paso("P3", t)

titulo("P4 · Cruce: las 10 rutas más cotizadas con menor conversión (último mes)")
t = time.time()
tabla(f"""WITH top AS (SELECT * FROM '{LAGO}/gold/p4_conversion_ruta.parquet' ORDER BY cotizaciones DESC LIMIT 50)
          SELECT ruta, cotizaciones, envios, conversion_pct FROM top ORDER BY conversion_pct, cotizaciones DESC LIMIT 10""")
tabla(f"""SELECT count(*) AS rutas, sum(cotizaciones) AS cotizaciones, sum(envios) AS envios,
                 round(100.0 * sum(envios) / sum(cotizaciones), 2) AS conversion_global_pct
          FROM '{LAGO}/gold/p4_conversion_ruta.parquet'""")
paso("P4", t)

titulo("P5 · Segundos: camiones y cámaras con carga activa y una alerta en los últimos 5 minutos")
fin_muestra = uno("SELECT max(ts) FROM silver_lecturas")
print("instante de la consulta (última lectura de la muestra):", fin_muestra)
t = time.time()
tabla(f"""SELECT id_dispositivo, tipo_dispositivo AS tipo, referencia AS carga, tipo_carga, alerta, strftime(min(ts), '%H:%M:%S') AS desde,
                 strftime(max(ts), '%H:%M:%S') AS hasta, count(*) AS lecturas, max(temp_int_c) AS temp_max_c, max(salto_c) AS salto_max_c
          FROM '{LAGO}/gold/p5_alertas_carga.parquet'
          WHERE carga_activa AND ts > CAST('{fin_muestra}' AS TIMESTAMP) - INTERVAL '5 minutes'
          GROUP BY ALL ORDER BY desde, id_dispositivo""")
print(f"consulta sobre gold: {(time.time() - t) * 1000:.0f} ms")
tabla(f"""SELECT alerta, count(*) FILTER (WHERE carga_activa) AS con_carga, count(*) FILTER (WHERE NOT carga_activa) AS sin_carga_descartadas
          FROM '{LAGO}/gold/p5_alertas_carga.parquet' GROUP BY alerta ORDER BY alerta""")
t = time.time()
n = uno(f"SELECT count(*) FROM silver_lecturas WHERE ts > CAST('{fin_muestra}' AS TIMESTAMP) - INTERVAL '5 minutes'")
print(f"lecturas de los últimos 5 minutos en silver: {n} (100 sensores, una lectura cada 15 s, menos los rechazos), leídas en {(time.time() - t) * 1000:.0f} ms")

# =====================================================================================================
titulo("Resumen de la ejecución")
for nombre, s in TIEMPOS:
    print(f"  {nombre:50} {s:6.2f} s")
print(f"  {'TOTAL':50} {time.time() - T0:6.2f} s")
print(f"\n  {'carpeta del lago':42} {'ficheros':>8} {'MB':>9}")
for capa in ("bronze", "silver", "gold"):
    for sub in sorted(os.listdir(f"{LAGO}/{capa}")):
        ruta = f"{LAGO}/{capa}/{sub}"
        n = sum(1 for f in glob.glob(ruta + "/**/*", recursive=True) if os.path.isfile(f) and "_delta_log" not in f) if not os.path.isfile(ruta) else 1
        print(f"  {capa + '/' + sub:42} {n:8} {tam(ruta) / 1e6:9.1f}")
