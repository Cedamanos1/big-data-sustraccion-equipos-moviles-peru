# Equivalencias de operadoras y departamentos

Las tablas de `src/reglas.py` permiten agrupar las fuentes con las mismas marcas y departamentos. `src/transform.py` importa esas tablas para usarlas en Spark. Antes de buscar un prefijo, el texto pasa a mayúsculas, pierde las tildes y se simplifican sus espacios.

## Operadoras (prefijo de la razón social → marca)

| Razón social empieza con | Marca |
|---|---|
| AMERICA MOVIL | CLARO |
| TELEFONICA | MOVISTAR |
| INTEGRATEL | MOVISTAR |
| ENTEL | ENTEL |
| VIETTEL | BITEL |
| cualquier otra | OMV_OTROS (operadores móviles virtuales y otras empresas) |

Telefónica del Perú S.A.A. cambió su razón social a Integratel Perú S.A.A. en junio de 2025. Si se tratara como dos empresas, la serie de Movistar se partiría en dos; por eso ambas se consolidan en la misma marca.

## Departamentos

La cobertura publica **Lima** y **Callao** por separado, pero los reclamos los publican juntos. Para que el JOIN entre ambas fuentes se haga a la misma granularidad, Lima, Callao y «Lima y Callao» se unifican en **LIMA Y CALLAO**.

Un departamento vacío o igual a `-` se convierte en nulo. En reclamos, estos casos se cuentan en `sin_departamento_marcados`; la ausencia del departamento no es por sí sola un motivo de rechazo.

## Dónde se comprueba

`tests/test_reglas.py` y `tests/test_reglas_bordes.py` comprueban las reglas en Python, incluidos los prefijos de operadoras, la unificación de Lima y Callao y los valores sin departamento. Se ejecutan sin Spark con `python -m unittest discover -s tests -p "test_reglas*.py" -v`.
