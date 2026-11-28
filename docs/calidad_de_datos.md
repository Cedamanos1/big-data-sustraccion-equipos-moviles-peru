# Calidad de datos: reglas y cuarentena

Resumen de las reglas que aplica `src/transform.py` al pasar de STAGING a SILVER, y de las reglas de normalización de `src/reglas.py`. Los registros que incumplen una regla **no se descartan en silencio**: se guardan en la zona QUARANTINE con el motivo de rechazo.

## Cómo funciona

Cada fuente se valida con una lista **ordenada** de reglas; la primera que falla define el motivo del rechazo (`motivo_rechazo`). Los registros válidos pasan a SILVER (Parquet) y los demás van a QUARANTINE. El resumen indica, por fuente procesada, cuántos registros se leyeron, aceptaron y rechazaron (`docs/evidencia/calidad.json`). Una ejecución incremental sin cambios conserva la evidencia de la última carga que procesó datos.

## Reglas por fuente

| Fuente | Motivo de rechazo | Cuándo se aplica |
|---|---|---|
| F1 Robos | `fecha_invalida` | el mes no se puede interpretar como fecha |
| | `anio_incoherente` | el año de la fecha no coincide con la columna año |
| | `estado_fuera_dominio` | el estado no es sustraído, recuperado ni perdido |
| | `cantidad_invalida` | cantidad vacía, negativa o con decimales |
| | `duplicado` | misma empresa, mes y estado repetidos |
| F2 Reclamos | `empresa_nula` | no trae empresa |
| | `fecha_invalida` | el mes no se puede interpretar como fecha |
| | `reclamos_invalido` | cantidad vacía o negativa |
| F3 Cobertura | `ubigeo_invalido` | el ubigeo del centro poblado no tiene 10 dígitos |
| | `bandera_fuera_dominio` | alguna bandera 2G/3G/4G/5G no es 0 ni 1 |
| | `coordenada_fuera_peru` | latitud o longitud fuera del rango del Perú |
| | `duplicado` | misma empresa y ubigeo repetidos |

La evidencia guardada en `docs/evidencia/calidad.json` registra 1 698 filas aceptadas de robos, 222 944 de reclamos y 51 366 de cobertura, sin rechazos. Estos valores describen esa ejecución; no garantizan que las siguientes cargas estén libres de errores.

En robos, el estado de entrada debe normalizarse a `SUSTRAIDOS`, `RECUPERADOS` o `PERDIDOS`; la salida usa el singular. En reclamos, `empresa_nula` comprueba un valor nulo, no una cadena vacía. Un departamento ausente se conserva como nulo y se cuenta en el resumen, sin enviar por sí solo el registro a cuarentena. Las coordenadas de cobertura deben estar entre -18.5 y 0.1 de latitud y entre -81.5 y -68.5 de longitud.

## Normalización (`src/reglas.py`)

- Texto: mayúsculas, sin tildes, espacios simples; vacío o `nan` se convierte en nulo.
- Operadora: se identifica por el prefijo de la razón social. Telefónica e Integratel se consolidan en MOVISTAR para no partir la serie; América Móvil corresponde a CLARO, Entel a ENTEL y Viettel a BITEL. Las empresas sin un prefijo reconocido quedan en `OMV_OTROS`.
- Departamento: Lima y Callao se unifican en `LIMA Y CALLAO`, porque los reclamos se publican juntos.
- `transform.py` comparte las tablas de equivalencia de `reglas.py` y aplica la normalización con funciones nativas de Spark. `tests/test_reglas.py` y `tests/test_reglas_bordes.py` verifican la implementación en Python sin iniciar Spark; no comparan automáticamente ambas implementaciones.
