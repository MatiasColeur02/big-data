-- Las cinco consultas mínimas (consigna §7.4), sobre las tablas de 02_tables.cql.
-- Cada consulta toca una sola partición (org_id, o severity en P3) y no usa ALLOW FILTERING (D8).
--   make queries                              cqlsh en Docker → evidence/final/serving/cqlsh_queries.txt
--   python -m src.serving.queries             cualquier perfil → evidence/final/serving/queries_<provider>.md
-- Valores de ejemplo del dataset provisto: org_53lc58dr usa los 6 servicios y es la de mayor costo
-- entre las que los usan todos; as_of_date = 2025-08-31 (D15).
USE cloud_analytics;

-- P1 · Costos y requests diarios por organización y servicio, última semana (25/08 → 31/08)
SELECT org_id, usage_date, service, daily_cost_usd, requests, events
FROM org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';

-- P2 · Top-5 servicios por costo acumulado en los últimos 14 días (18/08 → 31/08)
SELECT org_id, service, total_cost_usd, total_requests, active_days, window_start, as_of_date
FROM org_service_cost_14d
WHERE org_id = 'org_53lc58dr'
LIMIT 5;

-- P3 · Tickets críticos y tasa de SLA breach por día, últimos 30 días (02/08 → 31/08)
SELECT severity, ticket_date, tickets, sla_breaches, sla_breach_rate, open_tickets, csat_avg, orgs
FROM tickets_by_severity_date
WHERE severity = 'critical'
  AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';

-- P4 · Revenue mensual con créditos e impuestos, normalizado a USD
SELECT org_id, month, revenue_usd, credits_usd, taxes_usd, net_revenue_usd, fx_applied, currency_original
FROM revenue_by_org_month
WHERE org_id = 'org_53lc58dr';

-- P5 · Tokens GenAI y costo estimado por día, última semana (25/08 → 31/08)
SELECT org_id, usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd
FROM genai_tokens_by_org_date
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';
