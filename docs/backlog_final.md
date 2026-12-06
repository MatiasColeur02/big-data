# Backlog final

Trabajo restante para la entrega final del 07/12/2026, priorizado como obligatorio, deseable y fuera de alcance. Es lo que pide la consigna como "Backlog final". La columna **Estado** se agregó en la entrega final.

---

## 1. Obligatorio

| #  | Ítem                                                                                                        | Estado                                                            |
|----|-------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------|
| 1  | Silver de `billing_monthly` con la regla de FX en USD (D7)                                                 | Hecho · D24                                                       |
| 2  | Silver de `support_tickets` con la regla de CSAT en [1,5] (D7)                                              | Hecho · D26                                                       |
| 3  | Mart `revenue_by_org_month`: revenue en USD, créditos, impuestos y FX aplicado                              | Hecho · D24                                                       |
| 4  | Mart `tickets_by_org_date`: conteos, tasa de SLA breach y CSAT promedio                                     | Hecho · D23, D27                                                  |
| 5  | Mart `genai_tokens_by_org_date`: tokens y costo de GenAI por día, desde `usage_daily_features`              | Hecho · D25                                                       |
| 6  | Tablas y carga en Cassandra para P3, P4 y P5 (D8)                                                           | Hecho · D27                                                       |
| 7  | P3, P4 y P5 en `03_queries.cql`, con salida en Cassandra y en Astra                                         | Hecho · [Cassandra](../evidence/final/serving/queries_cassandra.md) · [Astra](../evidence/final/serving/queries_astradb.md) |
| 8  | Tests de las reglas y los marts nuevos                                                                      | Hecho · 86 tests                                                  |
| 9  | Sumar las tablas nuevas a la prueba de idempotencia y volver a correrla                                     | Hecho en [Cassandra](../evidence/final/idempotencia/cassandra.md) y [AstraDB](../evidence/final/idempotencia/astradb.md) |
| 10 | Corrida en Colab real y capturas de las consultas en la consola de Astra                                    | Hecho · [Corrida de Colab y capturas de P3–P5](estado_final.md#6-evidencia-cloud-final) |
| 11 | Evidencia de near real-time (O7) con `stream_events --demo`                                                 | Hecho · [demo con dos micro-lotes](../evidence/final/streaming/README.md) |
| 12 | Diccionario de datos                                                                                        | Hecho · [`diccionario_datos.md`](diccionario_datos.md)            |
| 13 | Arquitectura final con los cinco marts                                                                      | Hecho · `arquitectura_v3.svg`                                     |
| 14 | Gobierno completo: seguridad y observabilidad                                                               | Hecho · [`gobierno.md`](gobierno.md) §5 y §6                      |
| 15 | Quickstart validado desde un clon limpio de `main`                                                          | Hecho · [validación en `ddc3859`](../evidence/final/quickstart/README.md) |
| 16 | Presentación ejecutiva                                                                                      | Pendiente                                                         |
| 17 | Video explicativo                                                                                           | Pendiente                                                         |
| 18 | Ensayo de la defensa, con plan alternativo si falla Astra                                                   | Pendiente                                                         |
| 19 | Revisión de credenciales y tag `v3.0-final`                                                                 | [Revisión hecha](gobierno.md#5-seguridad-y-acceso) · tag pendiente |

---

## 2. Deseable

| # | Ítem | Estado |
|---|---|---|
| 1 | Gráficos en notebook: costo diario, Top-N y anomalías | Opcional, solo si sobra tiempo |
| 2 | Publicar `cost_anomaly_mart` en Cassandra | No: ninguna consulta lo pide |
| 3 | Sensibilidad del umbral de anomalías (3,0 / 3,5 / 4,0) | No |
| 4 | CI con GitHub Actions que corra `pytest` | Descartado por el feedback de la 2.ª entrega |
| 5 | Enmascarar `users.email` en Silver | No: `email` no pasa de Bronze |
| 6 | Alertas a partir de `runs.jsonl` | Descartado por el feedback de la 2.ª entrega |
| 7 | Reproceso incremental por fecha en Silver (D16) | Descartado por el feedback de la 2.ª entrega |

---

## 3. Fuera de alcance

| Ítem                       | Por qué                                                                   |
|----------------------------|---------------------------------------------------------------------------|
| Airflow u otro orquestador | `src/pipeline.py` ya corre las etapas en orden y se detiene ante un error |
| Kafka                      | La fuente es un directorio de archivos re-leíble                          |
| Kappa                      | Obliga a convertir 7 CSV estáticos en streams (D1)                        |
| SCD tipo 2 en `dim_org`    | `customers_orgs.csv` no tiene historia de cambios                         |
| Metastore o catálogo       | No persiste en Colab; lo reemplazan las rutas y el diccionario (D11)      |
| Delta Lake o Iceberg       | La consigna pide Parquet y el file sink ya es exactly-once (D13)          |
| Spark 4.x                  | El connector de Cassandra es estable para 3.5 (D2)                        |
| Lake en Drive              | Sin renames atómicos rompe el checkpoint (D22)                            |
| ML de churn                | El componente analítico es anomalías con MAD (D9)                         |
