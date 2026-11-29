"""Maestros conformados de Silver para FinOps y Soporte: `billing_monthly` y `support_tickets`.

| Tabla Silver       | Grano               | Reglas (D7, D26)                                   | Mart Gold que alimenta  |
|--------------------|---------------------|----------------------------------------------------|-------------------------|
| `billing_monthly`  | 1 factura           | `fx_usd_forced`, `credits` nulo → 0                | `revenue_by_org_month`  |
| `support_tickets`  | 1 ticket            | `csat_out_of_range` (marca y anula)                | `tickets_by_org_date`   |

Billing (D24): los importes se convierten a USD en Silver, con el tipo de cambio ya corregido,
y cada componente por separado. `net_usd = (subtotal − credits + taxes) × fx`. El `subtotal`
negativo son notas de crédito y se conserva (D7).

Tickets (D26): `ticket_date` es la fecha de creación (UTC, D15). `resolved_at` nulo es un ticket
abierto, no un defecto (D8): se expone como `is_open` y `resolution_days` queda nulo.

Las dos tablas son chicas (240 y 1.000 filas): se reemplazan completas en cada corrida con un
solo archivo, como las dimensiones (D12). Re-ejecutar da el mismo resultado (O6).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import Config
from src.quality.rules import apply_billing_rules, apply_ticket_rules

MASTER_TABLES = ("billing_monthly", "support_tickets")


def build_billing(billing: DataFrame) -> DataFrame:
    fx = F.col("exchange_rate_to_usd")
    return (
        apply_billing_rules(billing.withColumn("currency", F.upper(F.trim("currency"))))
        .withColumn("subtotal_usd", F.round(F.col("subtotal") * fx, 4))
        .withColumn("credits_usd", F.round(F.col("credits") * fx, 4))
        .withColumn("taxes_usd", F.round(F.col("taxes") * fx, 4))
        .withColumn("net_usd", F.round((F.col("subtotal") - F.col("credits") + F.col("taxes")) * fx, 4))
        .withColumn("is_credit_note", F.col("subtotal") < 0)
    )


def build_tickets(tickets: DataFrame, csat_range: tuple[float, float]) -> DataFrame:
    return (
        apply_ticket_rules(
            tickets.withColumn("category", F.lower(F.trim("category"))).withColumn("severity", F.lower(F.trim("severity"))),
            csat_range,
        )
        .withColumn("ticket_date", F.col("created_at"))
        .withColumn("is_open", F.col("resolved_at").isNull())
        .withColumn("resolution_days", F.datediff("resolved_at", "created_at"))
        .withColumn("sla_breached", F.coalesce("sla_breached", F.lit(False)))
    )


def master_path(cfg: Config, name: str) -> str:
    return f"{cfg.zone('silver')}/{name}"


def write_masters(spark: SparkSession, cfg: Config) -> dict:
    """Escribe las dos tablas y devuelve conteos y filas marcadas por regla, para el reporte de Silver."""
    bronze = cfg.zone("bronze")
    csat = tuple(float(x) for x in cfg.get("quality.csat_valid_range"))
    tables = {
        "billing_monthly": build_billing(spark.read.parquet(f"{bronze}/billing_monthly")),
        "support_tickets": build_tickets(spark.read.parquet(f"{bronze}/support_tickets"), csat),
    }
    report = {}
    for name, df in tables.items():
        path = master_path(cfg, name)
        df.coalesce(1).write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(path)
        written = spark.read.parquet(path)
        flags = written.select(F.explode("dq_flags").alias("flag")).groupBy("flag").count().collect()
        report[name] = {"rows": written.count(), "flagged_by_rule": {r.flag: r["count"] for r in flags}}
    report["billing_monthly"]["credits_null_as_zero"] = (
        spark.read.parquet(master_path(cfg, "billing_monthly")).filter(F.col("credits_raw").isNull()).count()
    )
    return report
