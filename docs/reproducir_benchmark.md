# Cómo reproducir las mediciones de rendimiento

Resumen de `src/benchmark.py` y `src/benchmark_pandas.py` (informe §3.6 y §3.7).

**Requisito previo:** haber corrido `python src/pipeline.py` al menos una vez, porque las mediciones usan STAGING y SILVER.

```bash
export SPARK_DRIVER_MEMORY=3g                      # ≈ 70 % de la RAM de la VM
python src/benchmark.py --optimizacion             # antes/después de cada técnica, 6 repeticiones
python src/benchmark.py --escalabilidad            # 1×, 10×, 100×, 150×, 200×, 300× hasta que falle
python src/benchmark_pandas.py                     # contraste: el mismo pipeline en pandas
python src/graficar_benchmark.py                   # figuras para el informe
```

**Cómo se mide**

- **Optimización:** una corrida de calentamiento que no cuenta y luego N repeticiones; se reporta promedio, desviación estándar y mediana. La ejecución adaptativa de Spark (AQE) se desactiva en todas las corridas, para que la única diferencia entre «antes» y «después» sea la técnica evaluada. Los planes físicos (`explain`) se guardan como evidencia.
- **Escalabilidad:** cada factor corre en un **proceso separado**. Si el sistema operativo mata el proceso por falta de memoria (código 137) o la JVM lanza `OutOfMemoryError`, la prueba registra la falla en lugar de perderse. Se muestrea la RAM y el swap cada 2 segundos.

**Regla:** las réplicas son copias de los datos **reales** con una columna `copia`, escritas en `<lake>/_benchmark`. Sirven solo para medir rendimiento y nunca alimentan el análisis exploratorio, el modelo ni el tablero.

**Opciones útiles:** `--repeticiones N`, `--factores 1 10 100`, `--continuar-tras-falla`, `--timeout-min` y `--limpiar` (borra `_benchmark` al terminar).

**Resultado principal (informe §3.7):** en esta VM, Spark completó hasta 300× el volumen real (≈ 82.8 millones de filas), mientras que pandas falló entre 100× y 150×. Los resultados quedan en `docs/evidencia/benchmark/`.
