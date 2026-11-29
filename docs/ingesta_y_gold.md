# Ingesta y capa GOLD

Documento de apoyo sobre las dos primeras etapas del pipeline del proyecto: cómo entran los datos (ingesta) y cómo se integran en la capa de consumo (GOLD). Resume lo que hacen `src/ingesta.py` y `src/gold.py`.

## 1. Ingesta (RAW → STAGING)

Código: `src/ingesta.py`. Se ejecuta con `python src/ingesta.py` y también como primer paso de `python src/pipeline.py`.

**Qué hace**

1. Toma **el archivo más reciente de cada fuente** en `data/raw/<fuente>/` (si hay varias versiones usa la de fecha de modificación más nueva y lo avisa por consola; si no hay ninguna, se detiene con un mensaje que remite al README §2).
2. Calcula de cada original su **SHA-256**, su tamaño en bytes y su número de filas. Esa huella permite saber si un archivo cambió entre una carga y la siguiente.
3. Convierte los dos XLSX (robos y reclamos) a **CSV UTF-8** en `data/staging/`, porque Spark no lee XLSX de forma nativa. La conversión se hace con pandas en el driver, ya que los archivos son pequeños (≈ 70 KB y 7 MB). Se lee la hoja `Dataset`, se salta el título (el encabezado está en la fila 4 de robos y en la fila 5 de reclamos), se descarta la columna A vacía y las filas totalmente vacías.
4. **Valida el contrato de columnas**: si el número de columnas no coincide con el esperado (`COLS_ROBOS`, `COLS_RECLAMOS`) falla con un error explícito, en lugar de dejar pasar un archivo con otra estructura.
5. El CSV de cobertura **no se convierte**: Spark lo lee directamente desde RAW (codificación ISO-8859-1, separador `;`). Solo se cuentan sus filas.
6. Escribe el **manifiesto de procedencia** `docs/evidencia/manifiesto.json` (archivo, formato, bytes, sha256 y filas de cada fuente, filas totales y tiempo de ingesta).

**Regla de oro:** la ingesta nunca modifica `data/raw`; los originales quedan intactos.

**Por qué así:** el manifiesto con SHA-256 es lo que permite la carga incremental (si la huella no cambió, la fuente no se procesa) y la trazabilidad (se puede demostrar con qué archivo exacto se calcularon las cifras del informe).

## 2. Capa GOLD (SILVER → GOLD)

Código: `src/gold.py`. GOLD integra las fuentes ya limpias y las deja listas para consumo (tablero, modelo y tablas analíticas).

**Dos uniones (JOIN), siempre a la misma granularidad en ambos lados para no inflar totales**

| Tabla | Unión | Clave | Qué contiene |
|---|---|---|---|
| `gold_operadora_mes` (J1) | robos ⟗ reclamos móviles, **FULL OUTER JOIN** | operadora + mes | sustraídos, recuperados, perdidos, reclamos móviles, `tasa_recuperacion_pct`, año y `origen_join` |
| `gold_depto_operadora_202303` (J2) | reclamos móviles ⟕ cobertura, **LEFT JOIN con broadcast** | departamento + operadora, mar-2023 | centros poblados, centros con 4G, estaciones 4G, % de cobertura 4G, reclamos móviles y de calidad |

- **¿Por qué FULL OUTER en J1?** Para no perder meses u operadoras que existen en una sola fuente. La columna `origen_join` indica de dónde viene cada fila: `ambas`, `solo_robos` o `solo_reclamos`.
- **¿Por qué LEFT con broadcast en J2?** La cobertura agregada tiene unas 100 filas, así que Spark puede difundirla a todos los nodos y evitar el *shuffle* del lado de reclamos. Un FULL OUTER no admite broadcast. Las combinaciones con cobertura pero sin reclamos se cuentan aparte (`cobertura_sin_reclamos`, resultado: 0).
- **Cobertura solo de marzo de 2023:** es el único periodo publicado de esa fuente, por eso J2 es una fotografía de ese mes y no una serie.

**Dimensiones** (`dimensiones()`): `dim_tiempo` (año, mes, trimestre y marca de periodo COVID, de mar-2020 a mar-2021), `dim_operadora` (razones sociales históricas de cada marca y tipo) y `dim_departamento` (ubigeos del departamento).

**Escritura** (`escribir()`): Parquet con compresión Snappy, en modo `overwrite`, con partición opcional (la carga incremental particiona por `fecha_mes`).
