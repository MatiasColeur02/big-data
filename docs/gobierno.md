# Gobierno

Responsabilidades, controles de calidad, metadatos, linaje, seguridad, observabilidad y evidencias. Es lo que pide la consigna en §7.2 (punto 7) para la entrega final; completa el "Gobierno preliminar" de la segunda entrega.

---

## 1. Responsabilidades

Cada zona tiene un rol dueño, que decide su esquema y sus reglas y responde si un control falla. Los roles son los de [`plan_inicial.md`](plan_inicial.md) §3.

| Zona                           | Rol dueño       | Escribe                            | Control a cargo                                        |
|--------------------------------|-----------------|------------------------------------|--------------------------------------------------------|
| Landing                        | Datos y calidad | Nadie                              | Que no se modifique                                    |
| Bronze                         | Data Lake       | `src/ingest/`                      | Landing = Bronze (O2, O3)                              |
| Quarantine                     | Datos y calidad | `src/quality/`, `batch_masters.py` | Que cada rechazo tenga regla, fecha y origen           |
| Silver                         | Procesamiento   | `src/silver/`                      | `bronze = silver + quarantine` por fecha (O4)          |
| Gold                           | Procesamiento   | `src/gold/`                        | Grano de los marts y `as_of_date`                      |
| Serving                        | Arquitectura    | `src/serving/load_cassandra.py`    | Gold = Cassandra en las 5 tablas                       |
| `_checkpoints/` y `_metadata/` | Data Lake       | Spark y `track()`                  | Que el checkpoint se borre solo junto con Bronze (D13) |

Un cambio de esquema, de regla o de clave en Cassandra se registra primero en [`decisions.md`](decisions.md).

---

## 2. Controles de calidad

`BLOQUEA` manda la fila a Quarantine. `MARCA` la deja pasar a Silver con el id de la regla en `dq_flags`.

| Se espera                                  | Si no se cumple               | Dónde                         | Filas que no cumplen (lake) | Filas que no cumplen (sandbox, D20) |
|--------------------------------------------|-------------------------------|-------------------------------|-----------------------------|-------------------------------------|
| `event_id` no nulo                         | BLOQUEA                       | `src/quality/rules.py`        | 0                           | 1                                   |
| `event_id` único                           | BLOQUEA                       | `src/quality/rules.py`        | 0                           | cubierta por pytest                 |
| `value` casteable a double                 | BLOQUEA                       | `src/quality/rules.py`        | 0                           | 2                                   |
| `cost_usd_increment >= -0.01`              | MARCA y prende `cost_anomaly` | `src/quality/rules.py`        | 211                         | 9                                   |
| `unit` no nula si hay `value`              | MARCA e imputa                | `src/quality/rules.py`        | 2.038                       | 78                                  |
| `value` no nulo                            | MARCA, sin imputar (D19)      | `src/quality/rules.py`        | 877                         | 45                                  |
| `nps_score ∈ [-100,100]`                   | MARCA y anula                 | `src/silver/dims.py`          | 1                           | —                                   |
| `currency = 'USD'` ⇒ `fx = 1`              | CORRIGE (`fx_usd_forced`)     | `src/quality/rules.py`        | 160                         | cubierta por pytest                 |
| `credits` no nulo                          | CORRIGE a 0 (`credits_raw`)   | `src/quality/rules.py`        | 137                         | cubierta por pytest                 |
| `csat ∈ [1,5]`                             | MARCA y anula (D26)           | `src/quality/rules.py`        | 40                          | cubierta por pytest                 |
| PK única en maestros                       | BLOQUEA                       | `src/ingest/batch_masters.py` | 0                           | —                                   |
| CSV con el esquema y la cabecera esperados | Falla el job (`FAILFAST`)     | `src/ingest/batch_masters.py` | —                           | —                                   |

En el lake principal Quarantine queda vacía porque el dataset no tiene violaciones de las reglas `BLOQUEA`, igual que en el perfilado. Las reglas se prueban con fixtures en un sandbox aparte (D20).

Controles por zona:

| Control                                         | Resultado        |
|-------------------------------------------------|------------------|
| Eventos Landing = Bronze                        | 43.200 de 43.200 |
| Filas de maestros Landing = Bronze              | 4.112 de 4.112   |
| `bronze = silver + quarantine` por `event_date` | 60 de 60 fechas  |
| Costo total Silver = Landing                    | 147.433,98 USD   |
| Eventos huérfanos en el join                    | 0                |
| Facturas y tickets Bronze = Silver              | 240 y 1.000      |
| Tickets en Gold (Σ `tickets`) = Silver          | 1.000            |
| Filas por tabla Gold = Cassandra                | 5 de 5 tablas    |

`load_cassandra.py` cuenta las filas de cada tabla después de cargarla: si Gold y Cassandra no coinciden, la etapa falla con `LoadMismatch` en vez de terminar `ok`.

---

## 3. Metadatos

Tres niveles, según D11.

| Nivel                                           | Dónde vive                                  |
|-------------------------------------------------|---------------------------------------------|
| Registro: de dónde vino cada fila y qué le pasó | Columnas técnicas en el Parquet             |
| Esquema: columnas, tipos y nulabilidad          | `src/common/schemas.py` y footer de Parquet |
| Corrida: qué leyó, escribió y rechazó cada job  | `datalake/_metadata/runs/runs.jsonl`        |

| Zona       | Columnas técnicas                                                 |
|------------|-------------------------------------------------------------------|
| Bronze     | `ingest_ts`, `source_file`, `schema_version` en eventos           |
| Silver     | Las de Bronze, `dq_flags` y los `*_raw` de los valores corregidos |
| Quarantine | Las de Bronze, `dq_rule`, `rejected_ts` y `event_date`            |
| Gold       | `processed_ts`; el Top-N suma `as_of_date` y `window_start`       |

Columna por columna: [`diccionario_datos.md`](diccionario_datos.md).

Cada línea del registro de corridas tiene `run_id`, `job`, `profile`, zona de origen y destino, inicio, duración, estado, error, filas leídas, escritas y rechazadas, y particiones escritas. Si el job falla, la línea se escribe igual con `status="failed"`.

---

## 4. Linaje

**Por fila**, de Landing a Silver y Quarantine: `source_file` se propaga sin cambios.

**Por tabla**, de Silver a Gold y Cassandra: una fila de Gold agrega eventos de varios archivos, así que el linaje lo da el registro de corridas.

```
landing/usage_events_stream/*.jsonl ─ bronze_stream ──► bronze/usage_events_stream
landing/*.csv ────────────────────── bronze_masters ─► bronze/<maestro>
bronze/usage_events_stream ───────── quality ────────► quarantine/usage_events_stream
bronze/* ─────────────────────────── silver ─────────► silver/usage_events · dim_org · dim_resource · usage_daily_features
bronze/billing_monthly ───────────── silver ─────────► silver/billing_monthly
bronze/support_tickets ───────────── silver ─────────► silver/support_tickets
silver/usage_daily_features ──────── gold ───────────► gold/org_daily_usage_by_service · org_service_cost_14d · cost_anomaly_mart · genai_tokens_by_org_date
silver/support_tickets ───────────── gold ───────────► gold/tickets_by_org_date ─► gold/tickets_by_severity_date
silver/billing_monthly ───────────── gold ───────────► gold/revenue_by_org_month
gold/org_daily_usage_by_service ──── serving ────────► cloud_analytics.org_daily_usage_by_service   (P1)
gold/org_service_cost_14d ────────── serving ────────► cloud_analytics.org_service_cost_14d         (P2)
gold/tickets_by_severity_date ────── serving ────────► cloud_analytics.tickets_by_severity_date     (P3)
gold/revenue_by_org_month ────────── serving ────────► cloud_analytics.revenue_by_org_month         (P4)
gold/genai_tokens_by_org_date ────── serving ────────► cloud_analytics.genai_tokens_by_org_date     (P5)
```

---

## 5. Seguridad y acceso

| Control                                     | Implementación                                                                                                                              |
|---------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------|
| Ninguna credencial en el repo               | `.gitignore` excluye `.env`, `config/pipeline.local.yaml`, `config/pipeline.cloud.yaml`, `secure-connect-*.zip`, `*.pem` y `**/token*.json` |
| Token de Astra solo por variable de entorno | `ASTRA_DB_TOKEN`, desde `.env` en Docker o desde Secrets en Colab (D17, D22)                                                                |
| El YAML no admite secretos escritos         | `src/common/config.py` falla si `token`, `password` o `secret` tienen un valor literal                                                      |
| Notebook sin salidas versionadas            | `tests/test_notebooks.py`                                                                                                                   |
| Landing de solo lectura                     | Ningún job escribe ahí, y `make clean` se niega a borrar una ruta que se superponga con Landing                                             |
| Una zona, un job que la escribe             | Las rutas salen de la config, no del código (D17)                                                                                           |
| Cassandra local                             | Sin autenticación, publicada solo en `127.0.0.1:9042`                                                                                       |
| Jupyter local                               | Sin token, publicado solo en `127.0.0.1:8888`                                                                                               |
| AstraDB                                     | Token y secure connect bundle; el keyspace se crea desde la consola                                                                         |

**Datos personales:** el único dato personal del dataset es `users.email`, sintético (`<user_id>@example.com`). Llega a Bronze, pero ningún job de Silver ni de Gold lo lee, así que no llega a ningún mart ni a Cassandra. Enmascararlo en Silver quedó como deseable (`backlog_final.md`): hoy no hay una tabla Silver de usuarios que lo exponga.

**Acceso por rol:** el acceso se controla por entorno, no por usuario: en local, Cassandra y Jupyter solo escuchan en `127.0.0.1`; en Astra, el token define los permisos. Para un equipo real, el paso siguiente sería un token de Astra por rol: escritura para el job de serving y solo lectura para quien consulta.

**Revisión del historial:** el 30/11/2026, [Gitleaks](https://github.com/gitleaks/gitleaks) v8.30.1 (`gitleaks git --redact=100 --no-banner --log-opts=--all .`) terminó sin detecciones en dos revisiones: `main` con sus referencias remotas y tags (`d5cfedb`, 47 parches) y el [PR #4](https://github.com/MatiasColeur02/big-data/pull/4) (`6845136`, 51 parches), mergeado en `main` como `ddc3859` sin contenido nuevo. Tampoco aparecieron en ningún commit valores `AstraCS:` ni archivos `.env`, bundles, llaves privadas o JSON de tokens. El 06/12/2026 se repitió sobre `main` en `037a079` (54 commits de todas las ramas y tags) y sobre el árbol de trabajo (`gitleaks dir`), también sin detecciones.

---

## 6. Observabilidad

Qué se puede saber de una corrida sin abrir el código.

| Pregunta                                            | Dónde se responde                                                                                                                                         |
|-----------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| ¿Qué etapas corrieron y cuánto tardó cada una?      | Tabla de estado al final de `make pipeline` · `runs.jsonl` (`duration_s`)                                                                                 |
| ¿Cuántas filas leyó, escribió y rechazó cada etapa? | `runs.jsonl` (`rows_read`, `rows_written`, `rows_rejected`)                                                                                               |
| ¿Qué regla rechazó o marcó cada fila?               | `runs.jsonl` (`extra.quality.blocked_by_rule`, `flagged_by_rule`) · `dq_rule` y `dq_flags`                                                                |
| ¿Se perdió algún registro entre zonas?              | Control `bronze = silver + quarantine` por fecha: si no cierra, Silver falla (`BalanceError`)                                                             |
| ¿Gold y Cassandra tienen las mismas filas?          | Control de `load_cassandra.py`: si no, falla (`LoadMismatch`)                                                                                             |
| ¿Qué falló y por qué?                               | La etapa queda `failed` con el error en `runs.jsonl`, el pipeline se detiene y los errores de config, entorno o conexión dicen qué revisar                |
| ¿Cómo se comportó el streaming?                     | `runs.jsonl` (`extra.stream`): lotes, filas, duplicados y tardías descartadas, a partir de `recentProgress` · Spark UI en `localhost:4040` mientras corre |
| ¿Cuántas filas, archivos y bytes hay por tabla?     | `pipeline.lake_inventory()`, que muestra el notebook `02_pipeline.ipynb` al final                                                                         |

Los logs van a la consola con hora y nivel (`src/common/logs.py`). La línea de inicio y la de fin de cada etapa llevan el `run_id`, así se cruzan con su línea en `runs.jsonl`. No hay alertas automáticas: con un pipeline batch que se corre a mano, el corte ante el primer error cumple esa función. Alertas a partir de `runs.jsonl` quedaron como deseable y se descartaron por el feedback de la segunda entrega ("no agregar infraestructura por agregarla").

---

## 7. Evidencias

| Control                                         | Archivo                                                                                                                                 |
|-------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
| Reglas y Quarantine                             | [`quality/`](../evidence/final/quality/) · sandbox de la segunda entrega en [`quality_sandbox/`](../evidence/entrega2/quality_sandbox/) |
| Las cinco consultas, con CQL y justificación    | [`serving/`](../evidence/final/serving/)                                                                                                |
| Idempotencia y Gold = Cassandra en las 5 tablas | [`idempotencia/`](../evidence/final/idempotencia/) · [`idempotencia.md`](idempotencia.md)                                               |
| Anomalías                                       | [`gold/anomalies.md`](../evidence/final/gold/anomalies.md)                                                                              |
| Registro de corridas, log, rutas y tamaños      | [`ejecucion/`](../evidence/entrega2/ejecucion/) (segunda entrega)                                                                       |
