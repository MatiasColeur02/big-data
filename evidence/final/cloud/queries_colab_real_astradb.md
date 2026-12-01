# Consultas sobre el serving · entrega final

Provider `astradb` · keyspace `cloud_analytics` · perfil `cloud` · 2026-12-01T01:57:47+00:00

Exportado por el pipeline durante la corrida en Google Colab a partir de [`03_queries.cql`](../../../src/serving/cql/03_queries.cql). Los resultados también se verificaron en la consola del portal de Astra. [P3](astra_console_p3.png) · [P4](astra_console_p4.png) · [P5](astra_console_p5.png)

## P1 · Costos y requests diarios por organización y servicio, última semana (25/08 → 31/08)

**Query-first:** Partition key `org_id` y clustering `usage_date DESC, service`: el rango de fechas es un slice contiguo dentro de una sola partición. Sin `ALLOW FILTERING` ni índices secundarios.

```sql
SELECT org_id, usage_date, service, daily_cost_usd, requests, events
FROM org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';
```

**Resultado:** 34 fila(s)

| org_id       | usage_date   | service    |   daily_cost_usd |   requests |   events |
|:-------------|:-------------|:-----------|-----------------:|-----------:|---------:|
| org_53lc58dr | 2025-08-31   | analytics  |          47.3679 |        604 |        6 |
| org_53lc58dr | 2025-08-31   | compute    |           1.0125 |          0 |        6 |
| org_53lc58dr | 2025-08-31   | database   |           1.7011 |          0 |        3 |
| org_53lc58dr | 2025-08-31   | genai      |          15.1432 |        112 |        3 |
| org_53lc58dr | 2025-08-31   | storage    |           2.6436 |        125 |        3 |
| org_53lc58dr | 2025-08-30   | compute    |          11.3755 |        112 |        6 |
| org_53lc58dr | 2025-08-30   | database   |          19.2887 |        365 |        6 |
| org_53lc58dr | 2025-08-30   | genai      |          33.0729 |        243 |        3 |
| org_53lc58dr | 2025-08-30   | networking |           3.405  |        321 |        3 |
| org_53lc58dr | 2025-08-30   | storage    |           2.6326 |        114 |        3 |
| org_53lc58dr | 2025-08-29   | analytics  |          17.2923 |        234 |        3 |
| org_53lc58dr | 2025-08-29   | compute    |           0.4647 |          0 |        3 |
| org_53lc58dr | 2025-08-29   | database   |          10.3658 |        201 |        3 |
| org_53lc58dr | 2025-08-29   | networking |           1.2445 |        109 |        3 |
| org_53lc58dr | 2025-08-28   | analytics  |          14.5366 |        223 |        3 |
| org_53lc58dr | 2025-08-28   | compute    |          28.9662 |        370 |        6 |
| org_53lc58dr | 2025-08-28   | database   |          22.1574 |        374 |        6 |
| org_53lc58dr | 2025-08-28   | genai      |          14.9901 |        120 |        3 |
| org_53lc58dr | 2025-08-28   | networking |           2.4788 |        240 |        3 |
| org_53lc58dr | 2025-08-28   | storage    |           4.9234 |        238 |        3 |
| org_53lc58dr | 2025-08-27   | analytics  |          18.0925 |        226 |        3 |
| org_53lc58dr | 2025-08-27   | compute    |          42.1894 |        516 |        6 |
| org_53lc58dr | 2025-08-27   | database   |          10.6345 |        238 |        3 |
| org_53lc58dr | 2025-08-27   | genai      |          43.6883 |        349 |        3 |
| org_53lc58dr | 2025-08-27   | storage    |           0.2769 |          0 |        3 |
| org_53lc58dr | 2025-08-26   | analytics  |          30.2047 |        335 |        6 |
| org_53lc58dr | 2025-08-26   | compute    |          18.5113 |        225 |        3 |
| org_53lc58dr | 2025-08-26   | database   |          24.9761 |        355 |        6 |
| org_53lc58dr | 2025-08-26   | genai      |           1.8175 |          0 |        3 |
| org_53lc58dr | 2025-08-26   | networking |           1.192  |        122 |        3 |
| org_53lc58dr | 2025-08-26   | storage    |           2.7482 |        121 |        3 |
| org_53lc58dr | 2025-08-25   | analytics  |          22.3512 |        340 |        6 |
| org_53lc58dr | 2025-08-25   | database   |           6.2304 |        107 |        3 |
| org_53lc58dr | 2025-08-25   | networking |           2.5736 |        248 |        3 |

## P2 · Top-5 servicios por costo acumulado en los últimos 14 días (18/08 → 31/08)

**Query-first:** Spark pre-agrega la ventana de 14 días y el total va como clustering key `DESC`: `LIMIT N` devuelve el Top-N ya ordenado desde una sola partición (D8, D14, D15).

```sql
SELECT org_id, service, total_cost_usd, total_requests, active_days, window_start, as_of_date
FROM org_service_cost_14d
WHERE org_id = 'org_53lc58dr'
LIMIT 5;
```

**Resultado:** 5 fila(s)

| org_id       | service   |   total_cost_usd |   total_requests |   active_days | window_start   | as_of_date   |
|:-------------|:----------|-----------------:|-----------------:|--------------:|:---------------|:-------------|
| org_53lc58dr | analytics |          282.075 |             3671 |            13 | 2025-08-18     | 2025-08-31   |
| org_53lc58dr | genai     |          271.274 |             2016 |            11 | 2025-08-18     | 2025-08-31   |
| org_53lc58dr | compute   |          237.477 |             2807 |            12 | 2025-08-18     | 2025-08-31   |
| org_53lc58dr | database  |          182.779 |             3103 |            14 | 2025-08-18     | 2025-08-31   |
| org_53lc58dr | storage   |           36.266 |             1556 |            11 | 2025-08-18     | 2025-08-31   |

## P3 · Tickets críticos y tasa de SLA breach por día, últimos 30 días (02/08 → 31/08)

**Query-first:** La consulta no filtra por organización: partition key `severity` y clustering `ticket_date DESC`, así los últimos 30 días son un slice de la partición `critical`. La tasa viene de Gold, calculada sobre los conteos (D23, D27).

```sql
SELECT severity, ticket_date, tickets, sla_breaches, sla_breach_rate, open_tickets, csat_avg, orgs
FROM tickets_by_severity_date
WHERE severity = 'critical'
  AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';
```

**Resultado:** 15 fila(s)

| severity   | ticket_date   |   tickets |   sla_breaches |   sla_breach_rate |   open_tickets |   csat_avg |   orgs |
|:-----------|:--------------|----------:|---------------:|------------------:|---------------:|-----------:|-------:|
| critical   | 2025-08-31    |         1 |              0 |                 0 |              0 |     null   |      1 |
| critical   | 2025-08-28    |         1 |              0 |                 0 |              0 |        3   |      1 |
| critical   | 2025-08-27    |         1 |              0 |                 0 |              0 |        4   |      1 |
| critical   | 2025-08-24    |         1 |              0 |                 0 |              1 |     null   |      1 |
| critical   | 2025-08-23    |         1 |              0 |                 0 |              0 |        4   |      1 |
| critical   | 2025-08-20    |         2 |              0 |                 0 |              0 |        4.5 |      2 |
| critical   | 2025-08-17    |         1 |              0 |                 0 |              0 |        5   |      1 |
| critical   | 2025-08-15    |         1 |              0 |                 0 |              1 |        3   |      1 |
| critical   | 2025-08-12    |         1 |              0 |                 0 |              0 |        4   |      1 |
| critical   | 2025-08-11    |         1 |              0 |                 0 |              0 |        2   |      1 |
| critical   | 2025-08-09    |         1 |              0 |                 0 |              0 |     null   |      1 |
| critical   | 2025-08-08    |         1 |              0 |                 0 |              1 |        3   |      1 |
| critical   | 2025-08-05    |         1 |              0 |                 0 |              0 |     null   |      1 |
| critical   | 2025-08-04    |         2 |              0 |                 0 |              2 |        2.5 |      2 |
| critical   | 2025-08-02    |         1 |              0 |                 0 |              0 |     null   |      1 |

## P4 · Revenue mensual con créditos e impuestos, normalizado a USD

**Query-first:** Partition key `org_id` y clustering `month DESC`: los meses de la org, del más reciente al más viejo, en una sola partición. Los importes ya están en USD desde Silver (D24).

```sql
SELECT org_id, month, revenue_usd, credits_usd, taxes_usd, net_revenue_usd, fx_applied, currency_original
FROM revenue_by_org_month
WHERE org_id = 'org_53lc58dr';
```

**Resultado:** 3 fila(s)

| org_id       | month      |   revenue_usd |   credits_usd |   taxes_usd |   net_revenue_usd |   fx_applied | currency_original   |
|:-------------|:-----------|--------------:|--------------:|------------:|------------------:|-------------:|:--------------------|
| org_53lc58dr | 2025-08-01 |        217.58 |             0 |       45.69 |            263.27 |       1      | USD                 |
| org_53lc58dr | 2025-07-01 |        482.04 |             0 |      101.23 |            583.27 |       1      | USD                 |
| org_53lc58dr | 2025-06-01 |       1160.58 |             0 |      243.72 |           1404.29 |       1.1103 | EUR                 |

## P5 · Tokens GenAI y costo estimado por día, última semana (25/08 → 31/08)

**Query-first:** Partition key `org_id` y clustering `usage_date DESC`: el rango de fechas es un slice contiguo. Solo existen filas para los días con tokens medidos (D25).

```sql
SELECT org_id, usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd
FROM genai_tokens_by_org_date
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';
```

**Resultado:** 5 fila(s)

| org_id       | usage_date   |   genai_tokens |   genai_cost_usd |   cost_per_1k_tokens_usd |
|:-------------|:-------------|---------------:|-----------------:|-------------------------:|
| org_53lc58dr | 2025-08-31   |           2208 |          15.1432 |                   6.8583 |
| org_53lc58dr | 2025-08-30   |           1527 |          33.0729 |                  21.6587 |
| org_53lc58dr | 2025-08-28   |           2155 |          14.9901 |                   6.956  |
| org_53lc58dr | 2025-08-27   |           2556 |          43.6883 |                  17.0924 |
| org_53lc58dr | 2025-08-26   |           1958 |           1.8175 |                   0.9282 |
