"""Serving: scripts CQL, alineación DDL ↔ Gold y errores claros antes de conectar."""

import pytest

from src.gold.marts import DAILY_COLUMNS
from src.serving import load_cassandra
from src.serving.cql_scripts import CQL_DIR, statements, table_columns

TABLES = CQL_DIR / "02_tables.cql"
QUERIES = CQL_DIR / "03_queries.cql"


def test_statements_skip_use_and_header(tmp_path):
    script = tmp_path / "x.cql"
    script.write_text(
        "-- cabecera del archivo\n\nUSE ks;\n\n-- P9 · título\n-- detalle\nSELECT * FROM t\nWHERE a = 1;\n",
        encoding="utf-8",
    )
    [stmt] = statements(script)
    assert stmt.title == "P9 · título"
    assert stmt.cql == "SELECT * FROM t\nWHERE a = 1"


def test_tables_script_defines_one_table_per_query():
    assert set(table_columns(TABLES)) == {t.table for t in load_cassandra.TARGETS}
    assert all(s.cql.startswith("CREATE TABLE IF NOT EXISTS") for s in statements(TABLES))


def test_daily_table_matches_gold_mart():
    # Todas las columnas de la tabla salen del mart; si alguien agrega una al DDL o la saca de
    # Gold, este test falla antes que la carga.
    assert set(table_columns(TABLES)["org_daily_usage_by_service"]) == set(DAILY_COLUMNS) | {"processed_ts"}


def test_queries_are_p1_to_p5_without_allow_filtering():
    stmts = statements(QUERIES)
    assert [s.title.split(" ")[0] for s in stmts] == ["P1", "P2", "P3", "P4", "P5"]
    assert all(s.cql.upper().startswith("SELECT") and "ALLOW FILTERING" not in s.cql.upper() for s in stmts)
    # Una sola partición por consulta (D8): org_id, salvo P3, que es global por severidad (D27).
    partition = {"P3": "WHERE severity ="}
    assert all(partition.get(s.title.split(" ")[0], "WHERE org_id =") in s.cql for s in stmts)


def test_only_top_n_is_truncated():
    # D14: solo el Top-N lleva una métrica en la clave; el resto es upsert puro.
    assert [t.table for t in load_cassandra.TARGETS if t.truncate] == ["org_service_cost_14d"]


@pytest.mark.spark
def test_every_table_column_exists_in_its_gold_mart(spark, cfg):
    # Corre los marts nuevos sobre filas mínimas y verifica que cubren el DDL: si alguien renombra una
    # columna en Gold o en 02_tables.cql, falla acá y no en la carga.
    from datetime import date

    from src.gold import marts

    d = date(2025, 8, 1)
    tickets = marts.tickets_by_org_date(spark.createDataFrame(
        [("o1", d, "critical", True, False, 4.0)],
        "org_id string, ticket_date date, severity string, sla_breached boolean, is_open boolean, csat double"))
    built = {
        "tickets_by_severity_date": marts.tickets_by_severity_date(tickets),
        "revenue_by_org_month": marts.revenue_by_org_month(spark.createDataFrame(
            [("o1", d, 1.0, 0.0, 0.2, 1.2, 1.0, "USD", [])],
            "org_id string, month date, subtotal_usd double, credits_usd double, taxes_usd double, net_usd double, "
            "exchange_rate_to_usd double, currency string, dq_flags array<string>")),
        "genai_tokens_by_org_date": marts.genai_tokens_by_org_date(spark.createDataFrame(
            [("o1", d, "genai", 1.0, 1.0, 10)],
            "org_id string, usage_date date, service string, daily_cost_usd double, requests double, genai_tokens long")),
    }
    columns = table_columns(TABLES)
    for table, df in built.items():
        assert set(columns[table]) <= set(df.columns), table


def test_missing_gold_fails_before_connecting(cfg):
    with pytest.raises(load_cassandra.GoldMissing, match="correr antes"):
        load_cassandra.run(cfg, spark=object())


@pytest.mark.spark
def test_prepare_selects_ddl_columns_with_int_types(spark, cfg):
    from datetime import date

    df = spark.createDataFrame(
        [("o1", "compute", 10.0, 5.0, 3, 1, date(2025, 8, 18), date(2025, 8, 31), None, "extra")],
        "org_id string, service string, total_cost_usd double, total_requests double, active_days long, "
        "rank int, window_start date, as_of_date date, processed_ts timestamp, sobra string",
    )
    df.write.parquet(load_cassandra.gold_path(cfg, "org_service_cost_14d"))
    target = load_cassandra.TARGETS[1]
    columns = table_columns(TABLES)[target.table]
    out = load_cassandra.prepare(spark, cfg, target, columns)
    assert out.columns == columns
    assert dict(out.dtypes)["active_days"] == "int"
