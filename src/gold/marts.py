"""Marts de Gold (consigna §7.3). Gold no reagrega eventos (D21): parte de tablas Silver.

| Mart                          | Grano                             | Origen Silver           | Consulta (§7.4) |
|-------------------------------|-----------------------------------|-------------------------|-----------------|
| `org_daily_usage_by_service`  | `org_id, usage_date, service`     | `usage_daily_features`  | P1              |
| `org_service_cost_14d`        | `org_id, service`                 | `usage_daily_features`  | P2 (Top-N)      |
| `tickets_by_org_date`         | `org_id, ticket_date, severity`   | `support_tickets`       | — (§7.3)        |
| `tickets_by_severity_date`    | `severity, ticket_date`           | `tickets_by_org_date`   | P3 (D23, D27)   |
| `revenue_by_org_month`        | `org_id, month`                   | `billing_monthly`       | P4 (D24)        |
| `genai_tokens_by_org_date`    | `org_id, usage_date`              | `usage_daily_features`  | P5 (D25)        |

`cost_anomaly_mart` está en `anomalies.py`.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DAILY_COLUMNS = [
    "org_id", "usage_date", "service", "daily_cost_usd", "requests", "cpu_hours", "storage_gb_hours",
    "genai_tokens", "carbon_kg", "events", "value_null_events", "cost_anomaly_events",
]
TOP_N_WINDOW_DAYS = 14


def org_daily_usage_by_service(features: DataFrame) -> DataFrame:
    return features.select(*DAILY_COLUMNS).withColumn("processed_ts", F.current_timestamp())


def resolve_as_of_date(features: DataFrame, configured: str | date | None) -> date:
    """D15: la fecha de la config, o el máximo `usage_date` de los datos. Nunca `current_date()`."""
    if configured:
        return configured if isinstance(configured, date) else date.fromisoformat(str(configured))
    return features.agg(F.max("usage_date")).first()[0]


def org_service_cost_14d(features: DataFrame, as_of: date, days: int = TOP_N_WINDOW_DAYS) -> DataFrame:
    """Costo acumulado por org y servicio en `[as_of − (days−1), as_of]`, con su posición en la org.
    En Cassandra el total es clustering key descendente (D8); la recarga es TRUNCATE + carga (D14)."""
    start = as_of - timedelta(days=days - 1)
    window = features.filter(F.col("usage_date").between(F.lit(start), F.lit(as_of)))
    totals = window.groupBy("org_id", "service").agg(
        F.round(F.sum("daily_cost_usd"), 4).alias("total_cost_usd"),
        F.sum("requests").alias("total_requests"),
        F.countDistinct("usage_date").alias("active_days"),
    )
    rank = F.row_number().over(Window.partitionBy("org_id").orderBy(F.desc("total_cost_usd"), "service"))
    return (
        totals.withColumn("rank", rank)
        .withColumn("window_start", F.lit(start))
        .withColumn("as_of_date", F.lit(as_of))
        .withColumn("processed_ts", F.current_timestamp())
    )


def tickets_by_org_date(tickets: DataFrame) -> DataFrame:
    """D23: conteos por org, día de creación y severidad. La tasa de SLA breach es sobre todos los
    tickets del grupo; el CSAT promedio solo sobre los que tienen respuesta válida (D26)."""
    return (
        tickets.groupBy("org_id", "ticket_date", "severity").agg(
            F.count("*").alias("tickets"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breaches"),
            F.sum(F.col("is_open").cast("int")).alias("open_tickets"),
            F.round(F.avg("csat"), 4).alias("csat_avg"),
            F.count("csat").alias("csat_responses"),
        )
        .withColumn("sla_breach_rate", F.round(F.col("sla_breaches") / F.col("tickets"), 4))
        .withColumn("processed_ts", F.current_timestamp())
    )


def tickets_by_severity_date(by_org: DataFrame) -> DataFrame:
    """D27: P3 pide la evolución diaria sin filtrar por organización, así que el serving publica el
    total por severidad y día. Se suman conteos y se recalculan las tasas (nunca promediar tasas, D23);
    el CSAT se pondera por la cantidad de respuestas de cada org."""
    return (
        by_org.groupBy("severity", "ticket_date").agg(
            F.sum("tickets").alias("tickets"),
            F.sum("sla_breaches").alias("sla_breaches"),
            F.sum("open_tickets").alias("open_tickets"),
            F.sum("csat_responses").alias("csat_responses"),
            F.sum(F.col("csat_avg") * F.col("csat_responses")).alias("_csat_total"),
            F.countDistinct("org_id").alias("orgs"),
        )
        .withColumn("sla_breach_rate", F.round(F.col("sla_breaches") / F.col("tickets"), 4))
        .withColumn("csat_avg", F.round(F.col("_csat_total") / F.col("csat_responses"), 4))
        .drop("_csat_total")
        .withColumn("processed_ts", F.current_timestamp())
    )


def revenue_by_org_month(billing: DataFrame) -> DataFrame:
    """D24: revenue mensual en USD con cada componente convertido en Silver. `fx_applied` es el tipo
    de cambio usado (promedio si hubiera más de una factura en el mes; en el dataset hay una)."""
    return billing.groupBy("org_id", "month").agg(
        F.round(F.sum("subtotal_usd"), 4).alias("revenue_usd"),
        F.round(F.sum("credits_usd"), 4).alias("credits_usd"),
        F.round(F.sum("taxes_usd"), 4).alias("taxes_usd"),
        F.round(F.sum("net_usd"), 4).alias("net_revenue_usd"),
        F.round(F.avg("exchange_rate_to_usd"), 6).alias("fx_applied"),
        F.concat_ws(",", F.array_sort(F.collect_set("currency"))).alias("currency_original"),
        F.count("*").alias("invoices"),
        F.sum(F.array_contains("dq_flags", "fx_usd_forced").cast("int")).alias("fx_usd_forced"),
    ).withColumn("processed_ts", F.current_timestamp())


def genai_tokens_by_org_date(features: DataFrame) -> DataFrame:
    """D25: tokens y costo del servicio genai por org y día, solo cuando hay tokens medidos (los
    eventos v1, antes del 18/07, no los traen: D5). El costo es el `daily_cost_usd` de genai."""
    genai = features.filter((F.col("service") == "genai") & F.col("genai_tokens").isNotNull())
    return (
        genai.groupBy("org_id", "usage_date").agg(
            F.sum("genai_tokens").alias("genai_tokens"),
            F.round(F.sum("daily_cost_usd"), 4).alias("genai_cost_usd"),
            F.sum("requests").alias("requests"),
        )
        .withColumn(
            "cost_per_1k_tokens_usd",
            F.when(F.col("genai_tokens") > 0, F.round(F.col("genai_cost_usd") * 1000 / F.col("genai_tokens"), 6)),
        )
        .withColumn("processed_ts", F.current_timestamp())
    )
