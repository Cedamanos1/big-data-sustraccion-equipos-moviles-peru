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
