# Dibuja los dos diagramas del informe en SVG (control total del tamaño de texto) y los exporta a PNG.
import base64, os, sys
sys.path.insert(0, "/home/claude/entrega/diagramas")
ICON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "iconos")   # íconos oficiales de AWS (Architecture Icons) y logos de Spark, Python y GitHub


def icono_uri(clave):
    """Íconos incrustados como data URI para que el SVG sea autocontenido."""
    for ext, mime in (("svg", "image/svg+xml"), ("png", "image/png")):
        f = os.path.join(ICON_DIR, f"{clave}.{ext}")
        if os.path.exists(f):
            return f"data:{mime};base64," + base64.b64encode(open(f, "rb").read()).decode()
    raise FileNotFoundError(clave)

C = dict(fuente=("#eaf2fd", "#2a78d6"), dato=("#fff4e5", "#eb6834"), proc=("#f1ecfa", "#7a5bbf"),
         uso=("#eaf7ee", "#2f9e5b"), nube=("#f4f4f2", "#52514e"))
DEFS = ('<defs><marker id="ah" markerWidth="9" markerHeight="9" refX="8" refY="4.5" orient="auto"><path d="M0,0 L9,4.5 L0,9 z" fill="#3b3b38"/></marker>'
        '<marker id="ah2" markerWidth="9" markerHeight="9" refX="1" refY="4.5" orient="auto-start-reverse"><path d="M0,0 L9,4.5 L0,9 z" fill="#3b3b38"/></marker></defs>')


class Lienzo:
    def __init__(self, W, H):
        self.W, self.H, self.o, self.n = W, H, [], {}

    def caja(self, x, y, w, h, titulo, dashed=False, fill="#fafaf8", stroke="#c9c9c4", fs=19):
        d = ' stroke-dasharray="7 5"' if dashed else ""
        self.o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="{fill}" stroke="{stroke}" stroke-width="1.6"{d}/>')
        if titulo:
            self.o.append(f'<text x="{x + w/2}" y="{y + 27}" text-anchor="middle" font-size="{fs}" font-weight="700" fill="#1f3a5f">{titulo}</text>')

    def nodo(self, k, x, y, w, h, lineas, tipo, dashed=False, fs=19, ico=None):
        f, st = C[tipo]
        d = ' stroke-dasharray="6 4"' if dashed else ""
        self.o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{f}" stroke="{st}" stroke-width="1.8"{d}/>')
        n = len(lineas); lh = fs + 5
        if ico:                                   # ícono(s) arriba, centrados; el texto ocupa el resto de la caja
            sz = 36; sep = 8; tot = len(ico)*sz + (len(ico) - 1)*sep; x0 = x + (w - tot)/2
            for i, c in enumerate(ico):
                self.o.append(f'<image x="{x0 + i*(sz + sep)}" y="{y + 8}" width="{sz}" height="{sz}" xlink:href="{icono_uri(c)}"/>')
            ztop, zbot = y + 8 + sz + 4, y + h - 6
        else:
            ztop, zbot = y, y + h
        y0 = (ztop + zbot)/2 - (n - 1) * lh/2 + fs*0.34
        for i, t in enumerate(lineas):
            self.o.append(f'<text x="{x + w/2}" y="{y0 + i*lh}" text-anchor="middle" font-size="{fs}" font-weight="{700 if i == 0 else 400}" fill="#0b0b0b">{t}</text>')
        self.n[k] = (x, y, w, h)

    def flecha(self, a, b, lado=("r", "l"), dashed=False, both=False, label=None, curva=True):
        def pt(n, s):
            x, y, w, h = self.n[n]
            return {"r": (x + w, y + h/2), "l": (x, y + h/2), "b": (x + w/2, y + h), "t": (x + w/2, y)}[s]
        (x1, y1), (x2, y2) = pt(a, lado[0]), pt(b, lado[1])
        if lado[0] in "rl" and curva and abs(y1 - y2) > 1:
            mx = (x1 + x2)/2; p = f"M{x1},{y1} C{mx},{y1} {mx},{y2} {x2},{y2}"
        else:
            p = f"M{x1},{y1} L{x2},{y2}"
        d = ' stroke-dasharray="6 4"' if dashed else ""
        st = ' marker-start="url(#ah2)"' if both else ""
        self.o.append(f'<path d="{p}" fill="none" stroke="#3b3b38" stroke-width="1.8"{d} marker-end="url(#ah)"{st}/>')
        if label:
            self.o.append(f'<text x="{(x1 + x2)/2 + 6}" y="{(y1 + y2)/2 - 6}" font-size="16" fill="#52514e">{label}</text>')

    def texto(self, x, y, t, fs=17, anchor="start", color="#333", bold=False):
        self.o.append(f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{fs}" fill="{color}" font-weight="{700 if bold else 400}">{t}</text>')

    def guardar(self, nombre):
        svg = (f'<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="{self.W}" height="{self.H}" viewBox="0 0 {self.W} {self.H}" '
               f'font-family="Calibri, Carlito, Arial, sans-serif">{DEFS}<rect width="{self.W}" height="{self.H}" fill="white"/>' + "".join(self.o) + "</svg>")
        open(f"/home/claude/entrega/diagramas/{nombre}.svg", "w", encoding="utf-8").write(svg)
        open(f"/home/claude/entrega/diagramas/{nombre}.html", "w", encoding="utf-8").write(f'<html><body style="margin:0">{svg}</body></html>')
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b = p.chromium.launch(); pg = b.new_page(viewport={"width": self.W, "height": self.H}, device_scale_factor=2)
            pg.goto(f"file:///home/claude/entrega/diagramas/{nombre}.html"); pg.screenshot(path=f"/home/claude/entrega/diagramas/{nombre}.png", full_page=True); b.close()


def arquitectura():
    CW, GAP, X0, NW, NH, ST, Y0 = 188, 26, 16, 164, 84, 112, 62
    cx = [X0 + i*(CW + GAP) for i in range(6)]
    W = cx[-1] + CW + X0
    L = Lienzo(W, 640)
    titulos = ["1 · Fuentes", "2 · BRONZE", "3 · Spark 3.5.1", "4 · SILVER", "5 · GOLD", "6 · Consumo"]
    filas = [4, 2, 3, 3, 3, 3]
    for i, (t, n) in enumerate(zip(titulos, filas)):
        L.caja(cx[i], 14, CW, 56 + n*ST + 6, t)
    nx = lambda i: cx[i] + (CW - NW)/2
    ny = lambda r: Y0 + 14 + r*ST
    L.nodo("f1", nx(0), ny(0), NW, NH, ["F1 Sustraídos", "XLSX"], "fuente")
    L.nodo("f2", nx(0), ny(1), NW, NH, ["F2 Reclamos", "XLSX"], "fuente")
    L.nodo("f3", nx(0), ny(2), NW, NH, ["F3 Cobertura", "CSV"], "fuente")
    L.nodo("f4", nx(0), ny(3), NW, NH, ["F4 Históricos", "(escalabilidad)"], "fuente")
    L.nodo("raw", nx(1), ny(0), NW, NH, ["RAW", "originales", "+ SHA-256"], "dato")
    L.nodo("stg", nx(1), ny(1), NW, NH, ["STAGING", "CSV UTF-8"], "dato")
    L.nodo("tr", nx(2), ny(0), NW, NH, ["transform.py", "reglas de calidad"], "proc")
    L.nodo("inc", nx(2), ny(2), NW, NH, ["incremental.py", "solo meses nuevos"], "proc")
    L.nodo("si", nx(3), ny(0), NW, NH, ["silver/", "datos limpios"], "dato")
    L.nodo("q", nx(3), ny(1), NW, NH, ["quarantine/", "rechazos"], "dato")
    L.nodo("ct", nx(3), ny(2), NW, NH, ["_control/cargas", "bitácora"], "proc")
    L.nodo("gj", nx(4), ny(0), NW, NH, ["gold.py", "JOIN"], "proc")
    L.nodo("go", nx(4), ny(1), NW, NH, ["gold/ (lakehouse)", "hechos + dimensiones", "Parquet + Snappy"], "dato")
    L.nodo("an", nx(4), ny(2), NW, NH, ["an_* tablas", "Spark SQL"], "dato")
    L.nodo("mo", nx(5), ny(0), NW, NH, ["modelo.py", "scikit-learn"], "uso")
    L.nodo("db", nx(5), ny(1), NW, NH, ["Tablero", "HTML estático"], "uso")
    L.nodo("ml", nx(5), ny(2), NW, NH, ["modelo_spark.py", "MLlib", "(alternativa)"], "uso", dashed=True)
    for f in ("f1", "f2", "f3", "f4"): L.flecha(f, "raw")
    L.flecha("raw", "stg", ("b", "t")); L.flecha("stg", "tr")
    L.flecha("tr", "si"); L.flecha("tr", "q"); L.flecha("tr", "inc", ("b", "t"))
    L.flecha("inc", "ct", both=True); L.flecha("si", "gj")
    L.flecha("gj", "go", ("b", "t")); L.flecha("go", "an", ("b", "t"))
    L.flecha("go", "mo"); L.flecha("mo", "db", ("b", "t")); L.flecha("an", "db"); L.flecha("go", "ml", dashed=True)
    ly = 14 + 56 + 4*ST + 6 + 34
    x = 16
    for k, t in [("fuente", "Fuente externa"), ("dato", "Datos (Parquet + Snappy)"), ("proc", "Proceso / control"), ("uso", "Consumo")]:
        f, s = C[k]
        L.o.append(f'<rect x="{x}" y="{ly}" width="26" height="18" rx="3" fill="{f}" stroke="{s}" stroke-width="1.8"/>')
        L.texto(x + 34, ly + 15, t, 17); x += 36 + len(t)*9 + 26
    L.texto(x, ly + 15, "Trazo discontinuo: alternativa evaluada", 17)
    L.H = ly + 40
    L.guardar("arquitectura")


def despliegue():
    """Diagrama de despliegue por CAPAS: la misma estructura del diseño, con el producto de cada capa."""
    CW, GAP, X0, NW, NH = 200, 18, 16, 182, 100
    cx = [X0 + i*(CW + GAP) for i in range(6)]
    W = cx[-1] + CW + X0
    L = Lienzo(W, 700)
    nx = lambda i: cx[i] + (CW - NW)/2
    capas = ["FUENTES", "INGESTA", "BRONZE", "SILVER", "GOLD", "CONSUMO"]
    # --- banda on-premise (lo implementado)
    L.caja(X0, 12, W - 2*X0, 300, "ON-PREMISE (IMPLEMENTADO) · VM VirtualBox · Debian 12 · 4 vCPU · 6.7 GB RAM", fill="#f7f7f5", stroke="#9a9a94", fs=19)
    for i, c in enumerate(capas):
        L.texto(cx[i] + CW/2, 66, c, 18, anchor="middle", color="#7a7a74", bold=True)
    y1, y2 = 78, 196
    L.nodo("f", nx(0), y1, NW, NH, ["datosabiertos.gob.pe", "OSIPTEL", "XLSX · CSV"], "fuente")
    L.nodo("in", nx(1), y1, NW, NH, ["Ingesta por lotes", "Python 3.11 · pandas", "ingesta.py + SHA-256"], "proc")
    L.nodo("br", nx(2), y1, NW, NH, ["RAW + STAGING", "archivos en disco", "(ext4 de la VM)"], "dato")
    L.nodo("si", nx(3), y1, NW, NH, ["Apache Spark 3.5.1", "PySpark local", "Parquet + Snappy"], "proc")
    L.nodo("go", nx(4), y1, NW, NH, ["Spark SQL · gold.py", "hechos + dimensiones", "tablas an_*"], "dato")
    L.nodo("co", nx(5), y1, NW, NH, ["Tablero HTML / JS", "GitHub Pages", "(repo + Actions)"], "uso")
    L.nodo("f2", nx(0), y2, NW, NH, ["Archivo nuevo", "de cada publicación", "(descarga manual)"], "fuente")
    L.nodo("in2", nx(1), y2, NW, NH, ["Carga incremental", "incremental.py", "solo meses nuevos"], "proc")
    L.nodo("br2", nx(2), y2, NW, NH, ["Bitácora", "_control/cargas", "(historial de cargas)"], "dato")
    L.nodo("si2", nx(3), y2, NW, NH, ["QUARANTINE", "registros rechazados", "con su motivo"], "dato")
    L.nodo("go2", nx(4), y2, NW, NH, ["Modelo exportado", "scikit-learn · joblib", "(MLlib: alternativa)"], "proc")
    L.nodo("co2", nx(5), y2, NW, NH, ["Usuario: DFI", "OSIPTEL", "navegador web"], "fuente")
    for a, b in [("f", "in"), ("in", "br"), ("br", "si"), ("si", "go"), ("go", "co")]:
        L.flecha(a, b)
    L.flecha("f2", "f", ("t", "b")); L.flecha("in", "in2", ("b", "t"), both=True)
    L.flecha("br", "br2", ("b", "t"), both=True); L.flecha("si", "si2", ("b", "t"))
    L.flecha("go", "go2", ("b", "t"), both=True); L.flecha("co", "co2", ("b", "t"), both=True)
    # --- banda nube (equivalente, no desplegado)
    L.caja(X0, 326, W - 2*X0, 190, None, dashed=True, fill="#fbfbfa", stroke="#52514e")
    L.texto(W/2, 352, "EQUIVALENTE EN LA NUBE (estimado, no desplegado) · AWS us-east-1: USD 0.22 al mes · Google Cloud: mismo diseño", 18, anchor="middle", color="#1f3a5f", bold=True)
    y3 = 370
    nube = [("n1", 1, ["AWS: Glue (Python)", "GCP: Cloud Run job", "+ programador"]),
            ("n2", 2, ["AWS: Amazon S3", "GCP: Cloud Storage", "(raw / staging)"]),
            ("n3", 3, ["AWS: Glue (Spark)", "GCP: Dataproc", "Serverless"]),
            ("n4", 4, ["AWS: S3 + Athena", "GCP: Cloud Storage", "+ BigQuery"]),
            ("n5", 5, ["AWS: S3 estático", "GCP: Looker Studio", "o Cloud Storage"])]
    for k, c, t in nube:
        L.nodo(k, nx(c), y3, NW, 124, t, "nube", dashed=True)
    for i, t in enumerate(["Equivalencia:", "el mismo código;", "solo cambia", "OSIPTEL_LAKE_URI", "(disco → s3a:// o gs://)"]):
        L.texto(cx[0] + CW/2, 392 + i*24, t, 17, anchor="middle", color="#1f3a5f", bold=(i == 0))
    # --- evolución (no implementada)
    L.caja(X0, 530, W - 2*X0, 108, None, dashed=True, fill="#fffdf5", stroke="#b08900")
    L.texto(W/2, 560, "EVOLUCIÓN SI LA FUENTE FUERA CONTINUA (no implementada)", 18, anchor="middle", color="#7a5c00", bold=True)
    L.texto(W/2, 590, "Fuente → Apache Kafka (AWS MSK · Google Pub/Sub) → Spark Structured Streaming → BRONZE   (arquitectura Kappa)", 18, anchor="middle")
    L.texto(W/2, 618, "Hoy no se necesita: OSIPTEL publica archivos cada trimestre, así que se usan lotes incrementales (decisión D-21).", 17, anchor="middle", color="#52514e")
    L.texto(W/2, 672, "Costos y supuestos de la nube: §2.4 (AWS Pricing Calculator, Figura 3). Elaboración propia.", 16, anchor="middle")
    L.H = 690
    L.guardar("despliegue")


def despliegue_aws():
    """Despliegue implementado en AWS (us-east-2): mismas capas de la arquitectura, con el intermediario de cada conexión."""
    NW, NH, GAP, X0 = 190, 126, 32, 18
    cx = [X0 + i*(NW + GAP) for i in range(9)]
    W = cx[-1] + NW + X0
    L = Lienzo(W, 840)
    L.caja(X0-8, 12, W-2*X0+16, 750, "Despliegue en AWS (us-east-2) · cada conexión (1 a 8) pasa por un intermediario", fill="#f7f7f5", stroke="#9a9a94", fs=20)
    tit = ["FUENTES", "INTERMEDIARIO", "BRONZE", "INTERMEDIARIO", "SILVER", "INTERMEDIARIO", "GOLD", "INTERMEDIARIO", "CONSUMO"]
    for i, t in enumerate(tit):
        L.texto(cx[i] + NW/2, 68, t, 15, anchor="middle", color="#7a7a74", bold=True)
    y1, y2 = 82, 250
    def n(k, i, y, l, t, ico=None):
        L.nodo(k, cx[i], y, NW, NH, l, t, fs=17, ico=ico)
    n("f", 0, y1, ["Portal OSIPTEL", "(externo)", "descarga y carga a S3"], "fuente")
    n("i1", 1, y1, ["Spark Structured", "Streaming (EC2)", "streaming_bronze.py"], "proc", ["spark"])
    n("br", 2, y1, ["Amazon S3 · bronze", "raw/ originales", "archivos_llegados"], "dato", ["s3"])
    n("i2", 3, y1, ["PySpark 3.5.1", "transform.py (EC2)", "lee/escribe s3a://"], "proc", ["spark"])
    n("si", 4, y1, ["Amazon S3 · silver", "Parquet + Snappy"], "dato", ["s3"])
    n("i3", 5, y1, ["PySpark (EC2)", "gold.py", "hechos y dimensiones"], "proc", ["spark"])
    n("go", 6, y1, ["Amazon S3 · gold", "Parquet + Snappy"], "dato", ["s3"])
    n("i4", 7, y1, ["Amazon Athena", "+ Glue Data Catalog", "athena_ddl.py"], "proc", ["athena", "glue"])
    n("co", 8, y1, ["Consulta SQL", "(Athena)", "usuario: DFI"], "uso")
    n("cr", 1, y2, ["Checkpoint", "S3 _checkpoints/", "(qué archivos ya vio)"], "dato", ["s3"])
    n("bi", 3, y2, ["Bitácora", "_control/cargas", "escrita por incremental.py"], "dato", ["s3"])
    n("q", 4, y2, ["QUARANTINE", "quarantine/", "(bucket silver)"], "dato", ["s3"])
    n("mo", 6, y2, ["Modelo exportado", "modelo.py · joblib", "S3 gold/evidencia/"], "proc", ["python"])
    n("ta", 8, y2, ["Tablero HTML", "S3 gold/consumo/", "URL prefirmada"], "uso", ["s3"])
    for a_, b_ in [("f", "i1"), ("i1", "br"), ("br", "i2"), ("i2", "si"), ("si", "i3"), ("i3", "go"), ("go", "i4"), ("i4", "co")]:
        L.flecha(a_, b_)
    L.flecha("i1", "cr", ("b", "t"), both=True); L.flecha("i2", "bi", ("b", "t")); L.flecha("si", "q", ("b", "t"))
    L.flecha("go", "mo", ("b", "t"), both=True); L.flecha("co", "ta", ("b", "t"))
    for k in range(8):  # número de cada conexión, sobre la flecha
        L.texto(cx[k] + NW + GAP/2, y1 + NH/2 - 12, str(k + 1), 15, anchor="middle", color="#1f3a5f", bold=True)
    # --- orquestación por eventos y monitoreo
    L.caja(X0, 394, W - 2*X0, 160, None, fill="#fbfbfa", stroke="#9a9a94")
    L.texto(W/2, 420, "ORQUESTACIÓN POR EVENTOS: un archivo nuevo en bronze/raw/ enciende la EC2, corre el pipeline y la apaga", 17, anchor="middle", color="#1f3a5f", bold=True)
    yo, ho = 430, 116
    def o(k, i, l, t, ico):
        L.nodo(k, cx[i], yo, NW, ho, l, t, fs=16, ico=ico)
    o("o1", 0, ["S3 bronze/raw/", "archivo nuevo"], "dato", ["s3"])
    o("o2", 1, ["Amazon EventBridge", "regla Object Created"], "proc", ["eventbridge"])
    o("o3", 2, ["AWS Lambda", "enciende la EC2"], "proc", ["lambda"])
    o("o4", 3, ["EC2 + systemd", "corrida_automatica.sh", "se apaga sola"], "proc", ["ec2"])
    o("o5", 4, ["CloudWatch Logs", "/osiptel-g11/corridas"], "proc", ["cw"])
    o("o6", 5, ["Alarma CloudWatch", "+ SNS (correo)"], "proc", ["cw", "sns"])
    for a_, b_ in [("o1", "o2"), ("o2", "o3"), ("o3", "o4"), ("o4", "o5"), ("o5", "o6")]:
        L.flecha(a_, b_)
    for i, t in enumerate(["Sin servidor 24/7: la EC2 solo", "corre mientras procesa y se", "apaga sola al terminar."]):
        L.texto(cx[6] + 8, yo + 40 + i*22, t, 16, color="#52514e")
    L.nodo("gh", cx[8], yo, NW, ho, ["GitHub", "código · Actions · Pages"], "fuente", fs=16, ico=["github"])
    # --- gobernanza, seguridad y monitoreo (transversal)
    L.caja(X0, 568, W - 2*X0, 162, None, fill="#f5f8fc", stroke="#2a78d6")
    L.texto(W/2, 594, "GOBERNANZA, SEGURIDAD Y MONITOREO (transversal a todas las capas)", 17, anchor="middle", color="#1f3a5f", bold=True)
    gw = 252; gg = (W - 2*X0 - 16 - 7*gw)/6
    gob = [("Identidades", "Rol IAM · sin llaves ni secretos", "Session Manager (sin puertos)", ["iam", "ssm"]),
           ("Catálogo", "Glue Data Catalog", "9 tablas · db osiptel_gold", ["glue"]),
           ("Linaje", "SHA-256 + archivos_llegados", "manifiesto y bitácora de cargas", ["s3"]),
           ("Calidad", "reglas de normalización", "QUARANTINE con su motivo", ["spark"]),
           ("Observabilidad", "CloudWatch Logs + alarma", "aviso por correo (SNS)", ["cw"]),
           ("Auditoría", "CloudTrail (historial 90 días)", "versionado en bronze", ["ct"]),
           ("Costos", "AWS Budgets (USD 5 al mes)", "alerta al 80 %", ["bud"])]
    for i, (t, l1, l2, ic) in enumerate(gob):
        L.nodo(f"g{i}", X0 + 8 + i*(gw + gg), 604, gw, 116, [t, l1, l2], "nube", fs=15, ico=ic)
    comun = "Común: EC2 m7i-flex.large (Amazon Linux 2023 · 2 vCPU · 8 GB) · buckets S3 cifrados (SSE-S3), sin acceso público · todo en us-east-2."
    L.texto(W/2, 752, comun, 16, anchor="middle")
    L.caja(X0-8, 776, W-2*X0+16, 44, None, dashed=True, fill="#fffdf5", stroke="#b08900")
    L.texto(W/2, 804, "Evolución (no implementada): Kafka o Kinesis si la fuente emitiera eventos · Glue o EMR Serverless · Step Functions o Airflow para flujos con dependencias · KMS con claves propias.", 16, anchor="middle", color="#7a5c00")
    L.texto(W - X0, 832, "Íconos: AWS Architecture Icons, Apache Spark, Python y GitHub (logos de sus respectivos titulares).", 12, anchor="end", color="#7a7a74")
    L.H = 840
    L.guardar("despliegue_aws")



arquitectura(); despliegue(); despliegue_aws()
