from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from src.common.config import load_config
from src.gold import run as gold
from src.gold.anomalies import cost_anomalies
from src.gold.marts import (
    genai_tokens_by_org_date,
    org_service_cost_14d,
    resolve_as_of_date,
    revenue_by_org_month,
    tickets_by_org_date,
    tickets_by_severity_date,
)
from src.ingest import batch_masters, stream_events
from src.silver import run as silver

pytestmark = pytest.mark.spark

FEATURES = "org_id string, usage_date date, service string, daily_cost_usd double, requests double, cost_anomaly_events int"
START = date(2025, 8, 1)
SEVERITY_DAYS = 364    # (severity, ticket_date) distintos


def days(org, service, costs, requests=1.0):
    return [(org, START + timedelta(days=i), service, float(c), requests, 0) for i, c in enumerate(costs)]


def test_mad_detecta_el_spike_y_no_el_ruido(spark):
    costs = [10, 11, 9, 10, 12, 10, 9, 11, 10, 200]                # un spike
    out = {r.usage_date: r for r in cost_anomalies(spark.createDataFrame(days("o", "compute", costs), FEATURES)).collect()}
    flagged = [d for d, r in out.items() if r.is_anomaly]
    assert flagged == [START + timedelta(days=9)]
    spike = out[START + timedelta(days=9)]
    assert spike.method == "mad" and spike.median_cost_usd == 10.0 and spike.mad_cost_usd == 1.0
    assert spike.anomaly_score == pytest.approx(0.6745 * 190)


def test_mad_cero_cae_a_p99(spark):
    costs = [5.0] * 9 + [50.0]                                     # MAD = 0
    rows = cost_anomalies(spark.createDataFrame(days("o", "storage", costs), FEATURES)).collect()
    assert {r.method for r in rows} == {"p99"}
    assert [r.daily_cost_usd for r in rows if r.is_anomaly] == [50.0]
    assert all(r.anomaly_score is None for r in rows)


def test_top_n_ventana_de_14_dias_inclusiva(spark):
    rows = days("o1", "compute", [1.0] * 20) + days("o1", "genai", [5.0] * 20) + days("o2", "db", [2.0] * 20)
    df = spark.createDataFrame(rows, FEATURES)
    as_of = resolve_as_of_date(df, None)
    assert as_of == START + timedelta(days=19)                    # D15: máximo de los datos
    top = {(r.org_id, r.service): r for r in org_service_cost_14d(df, as_of).collect()}
    assert top[("o1", "genai")].total_cost_usd == 70.0 and top[("o1", "genai")].rank == 1
    assert top[("o1", "compute")].total_cost_usd == 14.0 and top[("o1", "compute")].rank == 2
    assert top[("o1", "compute")].window_start == as_of - timedelta(days=13)
    assert resolve_as_of_date(df, "2025-08-05") == date(2025, 8, 5)   # valor fijo de la config


def test_gold_completo_sobre_el_dataset_real(spark, cfg, tmp_path):
    batch_masters.run(cfg, spark)
    stream_events.run(cfg, spark)
    silver.run(cfg, spark)
    first = gold.run(cfg, spark, evidence_dir=tmp_path / "ev")

    assert first["as_of_date"] == "2025-08-31"
    assert first["rows"] == {
        "org_daily_usage_by_service": 11_050, "org_service_cost_14d": 262, "cost_anomaly_mart": 11_050,
        "tickets_by_org_date": 984, "tickets_by_severity_date": SEVERITY_DAYS,
        "revenue_by_org_month": 240, "genai_tokens_by_org_date": 848,
    }
    assert 0 < first["anomalies"]["anomalies"] < first["anomalies"]["evaluated"]
    top = spark.read.parquet(gold.mart_path(cfg, "org_service_cost_14d"))
    assert top.filter("rank = 1").count() == 80                     # un primer puesto por org
    assert (tmp_path / "ev" / "anomalies.md").is_file()

    tickets = spark.read.parquet(gold.mart_path(cfg, "tickets_by_org_date"))
    assert tickets.agg(F.sum("tickets")).first()[0] == 1000                 # ningún ticket se pierde
    critical = tickets.filter("severity = 'critical' AND ticket_date >= DATE'2025-08-02'")
    assert critical.agg(F.sum("tickets")).first()[0] == 17                  # P3: últimos 30 días
    global_ = spark.read.parquet(gold.mart_path(cfg, "tickets_by_severity_date"))
    assert global_.agg(F.sum("tickets")).first()[0] == 1000                 # D27: misma suma que por org
    revenue = spark.read.parquet(gold.mart_path(cfg, "revenue_by_org_month"))
    assert revenue.agg(F.round(F.sum("net_revenue_usd"), 2)).first()[0] == 164_293.06
    genai = spark.read.parquet(gold.mart_path(cfg, "genai_tokens_by_org_date"))
    assert genai.agg(F.sum("genai_tokens"), F.min("usage_date")).first() == (2_558_359, date(2025, 7, 18))  # D5

    second = gold.run(cfg, spark)                                   # O6
    assert second["rows"] == first["rows"] and second["anomalies"] == first["anomalies"]


def test_as_of_date_de_la_config(spark, cfg):
    fixed = load_config("local", overrides={"datalake.root": cfg.get("datalake.root"),
                                            "datalake.zones.landing": cfg.zone("landing"),
                                            "analysis.as_of_date": "2025-08-15"})
    batch_masters.run(fixed, spark)
    stream_events.run(fixed, spark)
    silver.run(fixed, spark)
    assert gold.run(fixed, spark)["as_of_date"] == "2025-08-15"


def test_tickets_tasa_de_sla_y_csat_sin_nulos(spark):
    d = date(2025, 8, 30)
    df = spark.createDataFrame([
        ("o1", d, "critical", True, False, 4.0), ("o1", d, "critical", False, True, None),
        ("o1", d, "critical", False, False, 2.0), ("o1", d, "low", False, False, 5.0),
    ], "org_id string, ticket_date date, severity string, sla_breached boolean, is_open boolean, csat double")
    out = {r.severity: r for r in tickets_by_org_date(df).collect()}
    c = out["critical"]
    assert (c.tickets, c.sla_breaches, c.open_tickets, c.csat_responses) == (3, 1, 1, 2)
    assert c.sla_breach_rate == pytest.approx(0.3333) and c.csat_avg == 3.0      # el nulo no cuenta (D26)
    assert out["low"].sla_breach_rate == 0.0


def test_tickets_globales_recalculan_tasa_y_ponderan_csat(spark):
    d = date(2025, 8, 30)
    by_org = spark.createDataFrame([
        ("o1", d, "critical", 1, 1, 0, 5.0, 1),       # 1 ticket, breach, CSAT 5
        ("o2", d, "critical", 3, 0, 1, 2.0, 2),       # 3 tickets, CSAT 2 con 2 respuestas
    ], "org_id string, ticket_date date, severity string, tickets long, sla_breaches long, "
       "open_tickets long, csat_avg double, csat_responses long")
    [r] = tickets_by_severity_date(by_org).collect()
    assert (r.tickets, r.sla_breaches, r.open_tickets, r.orgs) == (4, 1, 1, 2)
    assert r.sla_breach_rate == 0.25                 # 1/4, no el promedio de tasas (0.5)
    assert r.csat_avg == 3.0                         # (5·1 + 2·2) / 3, no (5 + 2) / 2


def test_revenue_suma_componentes_en_usd(spark):
    m = date(2025, 7, 1)
    df = spark.createDataFrame([
        ("o1", m, 100.0, 10.0, 21.0, 111.0, 1.0, "USD", ["fx_usd_forced"]),
        ("o2", m, 150.0, 0.0, 31.5, 181.5, 0.0015, "ARS", []),
    ], "org_id string, month date, subtotal_usd double, credits_usd double, taxes_usd double, net_usd double, "
       "exchange_rate_to_usd double, currency string, dq_flags array<string>")
    out = {r.org_id: r for r in revenue_by_org_month(df).collect()}
    assert (out["o1"].revenue_usd, out["o1"].credits_usd, out["o1"].net_revenue_usd, out["o1"].fx_usd_forced) == (100.0, 10.0, 111.0, 1)
    assert (out["o2"].currency_original, out["o2"].fx_applied, out["o2"].invoices) == ("ARS", 0.0015, 1)


def test_genai_solo_con_tokens_medidos(spark):
    d = date(2025, 8, 1)
    df = spark.createDataFrame([
        ("o1", d, "genai", 2.0, 10.0, 4000), ("o1", d, "compute", 9.0, 5.0, None),
        ("o2", d, "genai", 1.0, 3.0, None),                       # v1: sin tokens, no entra (D5)
        ("o3", d, "genai", 0.5, 1.0, 0),
    ], "org_id string, usage_date date, service string, daily_cost_usd double, requests double, genai_tokens long")
    out = {r.org_id: r for r in genai_tokens_by_org_date(df).collect()}
    assert set(out) == {"o1", "o3"}
    assert (out["o1"].genai_tokens, out["o1"].genai_cost_usd, out["o1"].cost_per_1k_tokens_usd) == (4000, 2.0, 0.5)
    assert out["o3"].cost_per_1k_tokens_usd is None                # sin división por cero
