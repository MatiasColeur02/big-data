# Diccionario de datos

Todas las tablas del lake y del serving, con sus columnas, tipos, descripción, origen y regla aplicada. Es el "Diccionario de datos" para la entrega final (§7.5).

Los tipos son los de Spark (`string`, `double`, `bigint`, …) y, en la sección de Cassandra, los de CQL. Los conteos son los del dataset provisto y salen de una corrida de `make pipeline` desde cero.

Convenciones (D11, D12):

- Una tabla vive en `data/datalake/<zona>/<tabla>/`. La ruta es el nombre: no hay metastore (D11).
- Las fechas están en UTC (D15). `*_date` es `date` y `*_ts` es `timestamp`.
- Columnas técnicas que se repiten:

| Columna        | Tipo              | Zonas           | Qué es                                                                          |
|----------------|-------------------|-----------------|---------------------------------------------------------------------------------|
| `ingest_ts`    | timestamp         | Bronze → Silver | Momento en que la fila entró a Bronze                                           |
| `source_file`  | string            | Bronze → Silver | Archivo de Landing del que salió la fila: es el linaje por fila                 |
| `dq_flags`     | array\<string\>   | Silver          | Ids de las reglas `MARCA` o `CORRIGE` que aplicaron a la fila. Vacío si ninguna |
| `*_raw`        | igual al original | Silver          | Valor original de una columna que se corrigió, anuló o imputó (D12)             |
| `dq_rule`      | string            | Quarantine      | Primera regla `BLOQUEA` que violó la fila (D16)                                 |
| `rejected_ts`  | timestamp         | Quarantine      | Momento del rechazo                                                             |
| `processed_ts` | timestamp         | Gold, Cassandra | Momento en que Gold calculó la fila                                             |

---

## 1. Landing y Bronze

Bronze tiene las mismas columnas que Landing, con tipos explícitos (`src/common/schemas.py`, sin inferencia), más `ingest_ts` y `source_file`. La única excepción son los eventos: `timestamp` pasa a llamarse `event_ts` y se agrega `event_date`.

### `bronze/usage_events_stream` · 43.200 filas · partición `event_date`

Fuente: `landing/usage_events_stream/*.jsonl` (120 archivos), por Structured Streaming (D13).

| Columna              | Tipo      | Descripción                                                                    | Regla                                           |
|----------------------|-----------|--------------------------------------------------------------------------------|-------------------------------------------------|
| `event_id`           | string    | Identificador del evento                                                       | Dedupe en el stream (D6) y único en Silver (D7) |
| `event_ts`           | timestamp | Momento del evento, UTC. En Landing se llama `timestamp`                       | Watermark de 60 días (D6)                       |
| `event_date`         | date      | `to_date(event_ts)` en UTC                                                     | Partición (D3, D15)                             |
| `org_id`             | string    | Organización                                                                   | —                                               |
| `resource_id`        | string    | Recurso que generó el evento                                                   | —                                               |
| `service`            | string    | `compute`, `storage`, `database`, `networking`, `analytics` o `genai`          | —                                               |
| `region`             | string    | Región del recurso                                                             | —                                               |
| `metric`             | string    | `requests`, `cpu_hours` o `storage_gb_hours`                                   | —                                               |
| `value`              | string    | Medición. Se lee como string porque llega como número, como string o nula (D4) | Casteable a double (D7)                         |
| `unit`               | string    | Unidad de la métrica                                                           | Se imputa en Silver si es nula (D7)             |
| `cost_usd_increment` | double    | Costo del evento en USD                                                        | Negativo < -0.01 se marca (D7)                  |
| `schema_version`     | int       | 1 o 2                                                                          | —                                               |
| `carbon_kg`          | double    | Emisiones. Solo en v2, desde el 18/07 (D5)                                     | —                                               |
| `genai_tokens`       | bigint    | Tokens consumidos. Solo en v2 y en genai (D5)                                  | —                                               |

### Maestros · `bronze/<maestro>` · un archivo, sin partición salvo billing

Fuente: `landing/<maestro>.csv`, por batch (`src/ingest/batch_masters.py`), con `FAILFAST` y la cabecera validada contra el esquema. La PK nula o repetida va a Quarantine (0 casos).

| Maestro             | Filas | PK                      | Columnas                                                                                                                                          |
|---------------------|------:|-------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|
| `customers_orgs`    |    80 | `org_id`                | `org_name`, `industry`, `hq_region`, `plan_tier`, `is_enterprise`, `signup_date`, `sales_rep`, `lifecycle_stage`, `marketing_source`, `nps_score` |
| `users`             |   800 | `user_id`               | `org_id`, `email`, `role`, `active`, `created_at`, `last_login`                                                                                   |
| `resources`         |   400 | `resource_id`           | `org_id`, `service`, `region`, `created_at`, `state`, `tags_json`                                                                                 |
| `billing_monthly`   |   240 | `invoice_id`            | `org_id`, `month` (partición), `subtotal`, `credits`, `taxes`, `currency`, `exchange_rate_to_usd`                                                 |
| `support_tickets`   | 1.000 | `ticket_id`             | `org_id`, `category`, `severity`, `created_at`, `resolved_at`, `csat`, `sla_breached`                                                             |
| `marketing_touches` | 1.500 | `touch_id`              | `org_id`, `campaign`, `channel`, `timestamp` (es una fecha), `clicked`, `converted`                                                               |
| `nps_surveys`       |    92 | `org_id`, `survey_date` | `nps_score`, `comment`                                                                                                                            |

`marketing_touches`, `nps_surveys` y `users` llegan a Bronze pero ningún mart las usa. Quedan disponibles para análisis de churn o de marketing, fuera del alcance (`backlog_final.md`).

---

## 2. Quarantine

| Tabla                            | Columnas                                                              | Partición          | Filas en el lake |
|----------------------------------|-----------------------------------------------------------------------|--------------------|-----------------:|
| `quarantine/usage_events_stream` | Las de Bronze + `dq_rule`, `rejected_ts`                              | `event_date` (D16) |                0 |
| `quarantine/<maestro>`           | Las de Bronze + `dq_rule` (`pk_null` o `pk_duplicate`), `rejected_ts` | `dq_rule`          |                0 |

Queda vacía porque el dataset no viola ninguna regla `BLOQUEA`. Las reglas se prueban con los fixtures del sandbox (D20): `evidence/final/quality_sandbox/` (`make quality`).

---

## 3. Silver

### `silver/usage_events` · 43.200 filas · partición `event_date`, un archivo por fecha

Eventos válidos, conformados y enriquecidos (`src/silver/conform_events.py`). Mismas columnas que Bronze, más:

| Columna                                                               | Tipo            | Descripción                                                                                         | Regla / origen            |
|-----------------------------------------------------------------------|-----------------|-----------------------------------------------------------------------------------------------------|---------------------------|
| `value`                                                               | double          | `value` casteado (`try_cast`)                                                                       | D4, D19: nulo se conserva |
| `value_raw`                                                           | string          | El string original                                                                                  | D12                       |
| `unit` / `unit_raw`                                                   | string          | Unidad imputada desde la métrica / original                                                         | `unit_imputed` (D7)       |
| `cost_anomaly`                                                        | boolean         | `cost_usd_increment < -0.01`                                                                        | `cost_negative` (D7)      |
| `requests`, `cpu_hours`, `storage_gb_hours`                           | double          | `value` cuando el evento es de esa métrica; si no, nulo                                             | Base de las features      |
| `resource_state`                                                      | string          | `state` del recurso                                                                                 | Join con `dim_resource`   |
| `org_name`, `industry`, `plan_tier`, `is_enterprise`, `org_hq_region` | varios          | Atributos de la organización                                                                        | Join con `dim_org`        |
| `orphan_org`, `orphan_resource`                                       | boolean         | El evento no encontró su org o su recurso (0 casos)                                                 | Flags `orphan_*`          |
| `dq_flags`                                                            | array\<string\> | `cost_negative`, `unit_imputed`, `value_null`, `orphan_org`, `orphan_resource`, `resource_mismatch` | D7                        |

### `silver/usage_daily_features` · 11.050 filas · partición `usage_date`

Grano `(org_id, usage_date, service)` (D21, `src/silver/features.py`).

| Columna                                     | Tipo   | Descripción                                                                                                    |
|---------------------------------------------|--------|----------------------------------------------------------------------------------------------------------------|
| `daily_cost_usd`                            | double | Σ `cost_usd_increment`, incluidos los negativos (D7)                                                           |
| `requests`, `cpu_hours`, `storage_gb_hours` | double | Σ del valor de cada métrica. 0 si no hubo eventos de la métrica; nulo si los hubo pero todos sin `value` (D19) |
| `genai_tokens`                              | bigint | Σ tokens. Nulo fuera de genai y antes del 18/07 (D5)                                                           |
| `carbon_kg`                                 | double | Σ emisiones. Nulo antes del 18/07 (D5)                                                                         |
| `events`                                    | bigint | Eventos del grupo                                                                                              |
| `value_null_events`                         | bigint | Eventos sin medición                                                                                           |
| `cost_anomaly_events`                       | bigint | Eventos con costo negativo marcado                                                                             |

### `silver/dim_org` · 80 filas · SCD tipo 1

`customers_orgs` con categorías normalizadas (minúsculas, sin espacios) y `org_name` sin espacios en los extremos. `nps_score` fuera de [-100, 100] se anula, con `nps_out_of_range` en `dq_flags` y el original en `nps_score_raw` (1 caso: 101.0).

### `silver/dim_resource` · 400 filas

`resources` con categorías normalizadas. `tags` (array\<string\>) es `tags_json` parseado.

### `silver/billing_monthly` · 240 filas

Una factura por fila (`src/silver/masters.py`, D24). Columnas de Bronze, más:

| Columna                                    | Tipo    | Descripción                                                        | Regla                            |
|--------------------------------------------|---------|--------------------------------------------------------------------|----------------------------------|
| `currency`                                 | string  | Moneda en mayúsculas: `USD`, `EUR`, `ARS`                          | Normalizada                      |
| `exchange_rate_to_usd`                     | double  | Tipo de cambio usado. 1.0 en las facturas en USD                   | `fx_usd_forced` (D7): 160 de 240 |
| `exchange_rate_raw`                        | double  | Tipo de cambio original                                            | D12                              |
| `credits`                                  | double  | Créditos. Nulo → 0                                                 | `credits_null` (D8): 137 de 240  |
| `credits_raw`                              | double  | Créditos originales                                                | D12                              |
| `subtotal_usd`, `credits_usd`, `taxes_usd` | double  | Cada componente × `exchange_rate_to_usd`, redondeado a 4 decimales | D24                              |
| `net_usd`                                  | double  | `(subtotal − credits + taxes) × fx`                                | D24                              |
| `is_credit_note`                           | boolean | `subtotal < 0` (13 casos, se conservan)                            | D7                               |

### `silver/support_tickets` · 1.000 filas

Un ticket por fila (`src/silver/masters.py`, D26). Columnas de Bronze, más:

| Columna                | Tipo    | Descripción                                            | Regla                               |
|------------------------|---------|--------------------------------------------------------|-------------------------------------|
| `severity`, `category` | string  | Normalizadas                                           | —                                   |
| `csat`                 | double  | CSAT en [1, 5]. Fuera de rango → nulo                  | `csat_out_of_range` (D26): 40 casos |
| `csat_raw`             | double  | CSAT original                                          | D12                                 |
| `ticket_date`          | date    | Fecha de creación (`created_at`)                       | D23                                 |
| `is_open`              | boolean | `resolved_at` nulo (240 tickets)                       | D8                                  |
| `resolution_days`      | int     | Días entre creación y resolución. Nulo si está abierto | —                                   |
| `sla_breached`         | boolean | SLA incumplido. Nulo → `false` (0 casos)               | —                                   |

---

## 4. Gold

Los cinco marts de §7.3 más dos auxiliares de serving. Correspondencia de nombres: el `date` de la consigna es `usage_date` o `ticket_date`.

### `gold/org_daily_usage_by_service` · 11.050 filas · partición `usage_date` · P1

Grano `(org_id, usage_date, service)`. Las mismas columnas que `usage_daily_features`, más `processed_ts` (D21).

### `gold/org_service_cost_14d` · 262 filas · P2

Grano `(org_id, service)`, ventana `[as_of_date − 13, as_of_date]` (D15).

| Columna                      | Tipo   | Descripción                                                   |
|------------------------------|--------|---------------------------------------------------------------|
| `total_cost_usd`             | double | Σ `daily_cost_usd` en la ventana                              |
| `total_requests`             | double | Σ `requests` en la ventana                                    |
| `active_days`                | bigint | Días con actividad en la ventana                              |
| `rank`                       | int    | Posición del servicio dentro de la org, por costo descendente |
| `window_start`, `as_of_date` | date   | Extremos de la ventana                                        |

### `gold/cost_anomaly_mart` · 11.050 filas · partición `usage_date`

Grano `(org_id, usage_date, service)`. Método MAD por `(org_id, service)` (D9, `src/gold/anomalies.py`).

| Columna                                           | Tipo    | Descripción                                     |
|---------------------------------------------------|---------|-------------------------------------------------|
| `daily_cost_usd`                                  | double  | Costo del día                                   |
| `median_cost_usd`, `mad_cost_usd`, `p99_cost_usd` | double  | Mediana, MAD y p99 del grupo                    |
| `group_days`                                      | bigint  | Días del grupo                                  |
| `anomaly_score`                                   | double  | `0.6745 · (x − mediana) / MAD`. Nulo si MAD = 0 |
| `method`                                          | string  | `mad`, o `p99` si MAD = 0                       |
| `is_anomaly`                                      | boolean | `                                               |score| > threshold`, o `x > p99` (134 casos) |
| `threshold`                                       | double  | Umbral de la config: 3,5                        |
| `cost_anomaly_events`                             | bigint  | Eventos con costo negativo marcado en Silver    |

### `gold/tickets_by_org_date` · 984 filas · mart de Soporte

Grano `(org_id, ticket_date, severity)` (D23).

| Columna           | Tipo   | Descripción                                          |
|-------------------|--------|------------------------------------------------------|
| `tickets`         | bigint | Tickets creados                                      |
| `sla_breaches`    | bigint | Tickets con SLA incumplido                           |
| `sla_breach_rate` | double | `sla_breaches / tickets`                             |
| `open_tickets`    | bigint | Tickets sin resolver                                 |
| `csat_avg`        | double | Promedio del CSAT válido. Nulo si no hubo respuestas |
| `csat_responses`  | bigint | Tickets con CSAT válido                              |

### `gold/tickets_by_severity_date` · 364 filas · P3

Grano `(severity, ticket_date)`: `tickets_by_org_date` sumado sobre las organizaciones (D27). Mismas métricas, con `sla_breach_rate` recalculada desde los conteos y `csat_avg` ponderado por `csat_responses`, más `orgs` (organizaciones con tickets ese día).

### `gold/revenue_by_org_month` · 240 filas · P4

Grano `(org_id, month)` (D24).

| Columna                    | Tipo   | Descripción                                                |
|----------------------------|--------|------------------------------------------------------------|
| `revenue_usd`              | double | Σ `subtotal_usd`                                           |
| `credits_usd`, `taxes_usd` | double | Σ de cada componente en USD                                |
| `net_revenue_usd`          | double | Σ `net_usd` = revenue − créditos + impuestos               |
| `fx_applied`               | double | Tipo de cambio usado (promedio si hubiera varias facturas) |
| `currency_original`        | string | Moneda original, o varias separadas por coma               |
| `invoices`                 | bigint | Facturas del mes (1 en el dataset)                         |
| `fx_usd_forced`            | bigint | Facturas con el FX corregido a 1                           |

### `gold/genai_tokens_by_org_date` · 848 filas · P5

Grano `(org_id, usage_date)`, solo genai y solo días con tokens medidos, desde el 18/07 (D25).

| Columna                  | Tipo   | Descripción                                                      |
|--------------------------|--------|------------------------------------------------------------------|
| `genai_tokens`           | bigint | Tokens del día                                                   |
| `genai_cost_usd`         | double | `daily_cost_usd` del servicio genai                              |
| `requests`               | double | Requests de genai                                                |
| `cost_per_1k_tokens_usd` | double | `genai_cost_usd × 1000 / genai_tokens`. Nulo si los tokens son 0 |

---

## 5. Serving · keyspace `cloud_analytics`

Una tabla por consulta (D8). DDL completo y justificación en `src/serving/cql/02_tables.cql`. Las columnas son las del mart de origen, con tipos CQL: `double` → `double`, `bigint` → `bigint`, `date` → `date`, `timestamp` → `timestamp`. `active_days` y `rank` pasan a `int`.

| Tabla                        | Consulta | Mart de origen               | Partition key | Clustering                     | Recarga                  |  Filas |
|------------------------------|----------|------------------------------|---------------|--------------------------------|--------------------------|-------:|
| `org_daily_usage_by_service` | P1       | `org_daily_usage_by_service` | `org_id`      | `usage_date DESC, service`     | upsert                   | 11.050 |
| `org_service_cost_14d`       | P2       | `org_service_cost_14d`       | `org_id`      | `total_cost_usd DESC, service` | `TRUNCATE` + carga (D14) |    262 |
| `tickets_by_severity_date`   | P3       | `tickets_by_severity_date`   | `severity`    | `ticket_date DESC`             | upsert                   |    364 |
| `revenue_by_org_month`       | P4       | `revenue_by_org_month`       | `org_id`      | `month DESC`                   | upsert                   |    240 |
| `genai_tokens_by_org_date`   | P5       | `genai_tokens_by_org_date`   | `org_id`      | `usage_date DESC`              | upsert                   |    848 |

`cost_anomaly_mart` y `tickets_by_org_date` se quedan en Gold: ninguna de las cinco consultas los necesita en Cassandra.

---

## 6. Metadatos de ejecución

`data/datalake/_metadata/runs/runs.jsonl`: una línea por job (D11, `src/common/run_log.py`).

| Campo                                                              | Descripción                                                             |
|--------------------------------------------------------------------|-------------------------------------------------------------------------|
| `run_id`, `job`, `profile`                                         | Corrida, etapa y perfil (`local` o `cloud`)                             |
| `source_zone`, `target_zone`                                       | Zonas de origen y destino                                               |
| `started_at`, `duration_s`, `status`, `error`                      | Inicio, duración, `ok` o `failed`, y el error si falló                  |
| `rows_read`, `rows_written`, `rows_rejected`, `partitions_written` | Conteos de la etapa                                                     |
| `extra`                                                            | Reporte de la etapa: conteos por regla, filas por mart, tablas cargadas |
