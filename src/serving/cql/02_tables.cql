-- Tablas del serving, modeladas query-first: una tabla por consulta (D8).
-- Idempotente (IF NOT EXISTS). Corre igual en los dos perfiles (D17):
--   Docker   lo aplica cassandra-init al levantar, y load_cassandra.py antes de cada carga
--   AstraDB  lo aplica load_cassandra.py con cassandra-driver, o se pega en la consola CQL
-- El keyspace se crea en 01_keyspace.cql (Docker) o desde la consola (Astra).
USE cloud_analytics;

-- P1 · Costos y requests diarios por organización y servicio en un rango de fechas.
-- Grano del mart de Gold: (org_id, usage_date, service). org_id como partition key porque la
-- consulta filtra por organización (~138 filas por partición); usage_date DESC primero en el
-- clustering para resolver el rango de fechas con un slice contiguo. La clave no incluye
-- métricas, así que la recarga es un upsert puro (D14).
CREATE TABLE IF NOT EXISTS org_daily_usage_by_service (
    org_id              text,
    usage_date          date,
    service             text,
    daily_cost_usd      double,
    requests            double,
    cpu_hours           double,
    storage_gb_hours    double,
    genai_tokens        bigint,
    carbon_kg           double,
    events              bigint,
    value_null_events   bigint,
    cost_anomaly_events bigint,
    processed_ts        timestamp,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- P2 · Top-N servicios por costo acumulado en los últimos 14 días para una organización.
-- Cassandra no ordena por una columna agregada: Spark pre-agrega la ventana [as_of − 13, as_of]
-- (D15) y el total va como clustering key DESC, así `LIMIT N` devuelve el Top-N ya ordenado (D8).
-- Como el total es parte de la clave, la recarga hace TRUNCATE antes de escribir (D14).
CREATE TABLE IF NOT EXISTS org_service_cost_14d (
    org_id         text,
    total_cost_usd double,
    service        text,
    total_requests double,
    active_days    int,
    rank           int,
    window_start   date,
    as_of_date     date,
    processed_ts   timestamp,
    PRIMARY KEY ((org_id), total_cost_usd, service)
) WITH CLUSTERING ORDER BY (total_cost_usd DESC, service ASC);

CREATE TABLE IF NOT EXISTS tickets_by_severity_date (
    severity        text,
    ticket_date     date,
    tickets         bigint,
    sla_breaches    bigint,
    sla_breach_rate double,
    open_tickets    bigint,
    csat_avg        double,
    csat_responses  bigint,
    orgs            bigint,
    processed_ts    timestamp,
    PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- P4 · Revenue mensual por organización con créditos e impuestos, normalizado a USD.
-- org_id como partition key (3 meses por partición) y month DESC: los meses más recientes
-- primero. Cada componente se convirtió a USD en Silver (D24). Upsert puro (D14).
CREATE TABLE IF NOT EXISTS revenue_by_org_month (
    org_id            text,
    month             date,
    revenue_usd       double,
    credits_usd       double,
    taxes_usd         double,
    net_revenue_usd   double,
    fx_applied        double,
    currency_original text,
    invoices          bigint,
    fx_usd_forced     bigint,
    processed_ts      timestamp,
    PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- P5 · Tokens GenAI y costo estimado por día para una organización, cuando existan.
-- org_id como partition key y usage_date DESC: el rango de fechas es un slice contiguo. Solo
-- hay filas para los días con tokens medidos, desde el 18/07 (D25). Upsert puro (D14).
CREATE TABLE IF NOT EXISTS genai_tokens_by_org_date (
    org_id                 text,
    usage_date             date,
    genai_tokens           bigint,
    genai_cost_usd         double,
    requests               double,
    cost_per_1k_tokens_usd double,
    processed_ts           timestamp,
    PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);
