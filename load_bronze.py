"""
load_bronze.py — Carica tutti i dati raw nel layer bronze di TimescaleDB.

Funzioni esportate:
    get_conn()
    bulk_insert(conn, sql, rows)
    table_count(conn, table)
    reset_tables(conn)
    load_bronze_load(conn)
    load_bronze_prices_electricity(conn)
    load_bronze_prices_commodities(conn)
    load_bronze_prices_coal(conn)
    bronze_summary(conn)

Struttura attesa in RAW_DATA_DIR:
    monthly_hourly_load_values_YYYY.csv   (ENTSO-E, anni 2019-2025)
    da_prices.csv                          (Ember electricity prices)
    gas_co2.csv                            (TTF + EUA da yfinance)
    coal_prices.csv                        (Coal ARA da Investing.com)
"""

from pathlib import Path

import polars as pl
import psycopg2
from psycopg2.extras import execute_values
import os
from dotenv import load_dotenv
load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
PAGE_SIZE    = 5000

CONN_STRING  = os.getenv("DATABASE_URL")
RAW_DATA_DIR = Path(os.getenv("RAW_DATA_DIR"))
# ── DB helpers ────────────────────────────────────────────────────────────────

def get_conn():
    return psycopg2.connect(CONN_STRING)


def bulk_insert(conn, sql: str, rows: list) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=PAGE_SIZE)
    conn.commit()
    return len(rows)


def table_count(conn, table: str) -> int:
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        return cur.fetchone()[0]


def reset_tables(conn):
    """DROP tutte le tabelle bronze — poi rieseguire init.sql."""
    print("Reset tabelle bronze...")
    with conn.cursor() as cur:
        cur.execute("""
            DROP TABLE IF EXISTS bronze_load CASCADE;
            DROP TABLE IF EXISTS bronze_prices_electricity CASCADE;
            DROP TABLE IF EXISTS bronze_prices_commodities CASCADE;
            DROP TABLE IF EXISTS bronze_prices_coal CASCADE;
        """)
    conn.commit()
    print("  Tabelle droppate — riesegui init.sql per ricrearle")


# ── Parser ENTSO-E Load ───────────────────────────────────────────────────────

def parse_load_file(path: Path) -> pl.DataFrame:
    """
    Legge un file ENTSO-E load.
    2019-2022: sep=;  date DD/MM/YYYY HH:MM  colonna CreateDate
    2023+:     sep=\t date DD-MM-YYYY HH:MM  colonna UpdateDate
    """
    with open(path, encoding="utf-8", errors="replace") as fh:
        first_line = fh.readline()
    sep = ";" if ";" in first_line else "\t"

    df = pl.read_csv(path, separator=sep, infer_schema_length=0, ignore_errors=True)
    df = df.rename({c: c.strip() for c in df.columns})

    df = df.with_columns(
        pl.col("DateUTC")
          .str.replace_all("-", "/")
          .str.to_datetime("%d/%m/%Y %H:%M", time_zone="UTC", strict=False)
          .alias("date_utc")
    )

    date_col = next(
        (c for c in df.columns if c.strip() in ("CreateDate", "UpdateDate")),
        None
    )

    return df.select([
        pl.lit("Monthly Hourly Load Values").alias("measure_item"),
        pl.col("date_utc"),
        pl.col("DateShort").cast(pl.Utf8).alias("date_short"),
        pl.col("TimeFrom").cast(pl.Utf8).alias("time_from"),
        pl.col("TimeTo").cast(pl.Utf8).alias("time_to"),
        pl.col("CountryCode").cast(pl.Utf8).alias("country_code"),
        pl.col("Cov_ratio").cast(pl.Int16, strict=False).alias("cov_ratio"),
        pl.col("Value").cast(pl.Float64, strict=False).alias("value_mw"),
        pl.col("Value_ScaleTo100").cast(pl.Float64, strict=False).alias("value_scale100"),
        (pl.col(date_col).cast(pl.Utf8) if date_col
         else pl.lit(None).cast(pl.Utf8)).alias("create_date"),
        pl.lit(path.name).alias("source_file"),
    ]).drop_nulls(subset=["date_utc", "country_code"])


def load_bronze_load(conn):
    print("\n── bronze_load ──")
    files = sorted(RAW_DATA_DIR.glob("*load*.csv"))
    if not files:
        print(f"  Nessun file load in {RAW_DATA_DIR.resolve()}")
        return
    print(f"  Trovati {len(files)} file")

    sql = """
        INSERT INTO bronze_load (
            measure_item, date_utc, date_short, time_from, time_to,
            country_code, cov_ratio, value_mw, value_scale100,
            create_date, source_file
        ) VALUES %s
        ON CONFLICT DO NOTHING
    """
    for path in files:
        print(f"  {path.name} ...", end=" ", flush=True)
        try:
            df = parse_load_file(path)
            rows = [
                (r["measure_item"], r["date_utc"], r["date_short"],
                 r["time_from"], r["time_to"], r["country_code"],
                 r["cov_ratio"], r["value_mw"], r["value_scale100"],
                 r["create_date"], r["source_file"])
                for r in df.to_dicts()
            ]
            print(f"{bulk_insert(conn, sql, rows):,} righe")
        except Exception as e:
            print(f"ERRORE: {e}")
            conn.rollback()

    print(f"  Totale bronze_load: {table_count(conn, 'bronze_load'):,}")


# ── Parser Ember Electricity Prices ──────────────────────────────────────────

def parse_electricity_prices(path: Path) -> pl.DataFrame:
    """
    Legge da_prices.csv (solo Italia) oppure ember_prices_raw.csv (tutti i paesi).
    """
    df = pl.read_csv(path, infer_schema_length=0, ignore_errors=True)
    df = df.rename({c: c.strip().lower().replace(" ", "_") for c in df.columns})

    # Caso 1: da_prices.csv — colonne: date, price_eur_mwh
    if "price_eur_mwh" in df.columns and "country" not in df.columns:
        return df.with_columns(
            pl.col("date").str.to_datetime(
                "%Y-%m-%d %H:%M:%S%z", strict=False
            ).alias("date_utc"),
            pl.lit("Italy").alias("country"),
            pl.lit("ITA").alias("iso3_code"),
            pl.col("price_eur_mwh").cast(pl.Float64, strict=False),
            pl.lit(path.name).alias("source_file"),
        ).select(["date_utc", "country", "iso3_code", "price_eur_mwh", "source_file"])

    # Caso 2: ember_prices_raw.csv — tutti i paesi
    price_col = next((c for c in df.columns if "price" in c or "eur" in c), None)
    date_col  = next((c for c in df.columns if "date" in c), None)
    iso_col   = next((c for c in df.columns if "iso" in c or "code" in c), None)
    ctry_col  = next((c for c in df.columns if "country" in c), None)

    return df.with_columns(
        pl.col(date_col).str.to_datetime(
            "%Y-%m-%d %H:%M:%S%z", strict=False
        ).alias("date_utc"),
        pl.col(price_col).cast(pl.Float64, strict=False).alias("price_eur_mwh"),
        (pl.col(ctry_col).cast(pl.Utf8) if ctry_col
         else pl.lit(None).cast(pl.Utf8)).alias("country"),
        (pl.col(iso_col).cast(pl.Utf8) if iso_col
         else pl.lit(None).cast(pl.Utf8)).alias("iso3_code"),
        pl.lit(path.name).alias("source_file"),
    ).select(["date_utc", "country", "iso3_code", "price_eur_mwh", "source_file"])


def load_bronze_prices_electricity(conn):
    print("\n── bronze_prices_electricity ──")
    candidates = (
        list(RAW_DATA_DIR.glob("da_prices.csv")) +
        list(RAW_DATA_DIR.glob("ember_prices*.csv"))
    )
    files = sorted(set(candidates))
    if not files:
        print(f"  Nessun file prezzi in {RAW_DATA_DIR.resolve()}")
        return

    sql = """
        INSERT INTO bronze_prices_electricity
            (date_utc, country, iso3_code, price_eur_mwh, source_file)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    for path in files:
        print(f"  {path.name} ...", end=" ", flush=True)
        try:
            df = parse_electricity_prices(path)
            rows = [
                (r["date_utc"], r["country"], r["iso3_code"],
                 r["price_eur_mwh"], r["source_file"])
                for r in df.to_dicts()
            ]
            print(f"{bulk_insert(conn, sql, rows):,} righe")
        except Exception as e:
            print(f"ERRORE: {e}")
            conn.rollback()

    print(f"  Totale bronze_prices_electricity: "
          f"{table_count(conn, 'bronze_prices_electricity'):,}")


# ── Parser Gas + CO₂ ─────────────────────────────────────────────────────────

def parse_commodities(path: Path) -> pl.DataFrame:
    df = pl.read_csv(path, infer_schema_length=0, ignore_errors=True)
    df = df.rename({c: c.strip().lower() for c in df.columns})
    return df.with_columns(
        pl.col("date").str.to_datetime("%Y-%m-%d %H:%M:%S%z", strict=False).alias("date_utc"),
        pl.col("ttf_eur_mwh").cast(pl.Float64, strict=False),
        pl.col("eua_eur_tonne").cast(pl.Float64, strict=False),
        pl.lit(path.name).alias("source_file"),
    ).select(["date_utc", "ttf_eur_mwh", "eua_eur_tonne", "source_file"])


def load_bronze_prices_commodities(conn):
    print("\n── bronze_prices_commodities ──")
    files = list(RAW_DATA_DIR.glob("gas_co2*.csv"))
    if not files:
        print(f"  Nessun file gas_co2 in {RAW_DATA_DIR.resolve()}")
        return

    sql = """
        INSERT INTO bronze_prices_commodities
            (date_utc, ttf_eur_mwh, eua_eur_tonne, source_file)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    for path in files:
        print(f"  {path.name} ...", end=" ", flush=True)
        try:
            df = parse_commodities(path)
            rows = [
                (r["date_utc"], r["ttf_eur_mwh"],
                 r["eua_eur_tonne"], r["source_file"])
                for r in df.to_dicts()
            ]
            print(f"{bulk_insert(conn, sql, rows):,} righe")
        except Exception as e:
            print(f"ERRORE: {e}")
            conn.rollback()

    print(f"  Totale bronze_prices_commodities: "
          f"{table_count(conn, 'bronze_prices_commodities'):,}")


# ── Parser Coal ARA (Investing.com) ──────────────────────────────────────────

def load_bronze_prices_coal(conn):
    print("\n── bronze_prices_coal ──")
    files = list(RAW_DATA_DIR.glob("coal*.csv"))
    if not files:
        print(f"  Nessun file coal in {RAW_DATA_DIR.resolve()}")
        return

    sql = """
        INSERT INTO bronze_prices_coal (date_utc, price_usd_tonne, source_file)
        VALUES %s
        ON CONFLICT (date_utc) DO NOTHING
    """
    for path in files:
        print(f"  {path.name} ...", end=" ", flush=True)
        try:
            df = pl.read_csv(path, encoding="utf8-lossy", infer_schema_length=0)
            df = df.rename({c: c.strip().strip('"').strip('\ufeff')
                            for c in df.columns})
            df = df.with_columns(
                pl.col("Date")
                  .str.to_datetime("%m/%d/%Y", strict=False)
                  .dt.replace_time_zone("UTC")
                  .alias("date_utc"),
                pl.col("Price")
                  .str.replace_all(",", "")
                  .cast(pl.Float64, strict=False)
                  .alias("price_usd_tonne"),
            ).select(["date_utc", "price_usd_tonne"]).drop_nulls()

            rows = [(r["date_utc"], r["price_usd_tonne"], path.name)
                    for r in df.to_dicts()]
            # Deduplica per date_utc
            seen = {}
            for row in rows:
                seen[row[0]] = row
            rows = list(seen.values())

            print(f"{bulk_insert(conn, sql, rows):,} righe")
        except Exception as e:
            print(f"ERRORE: {e}")
            conn.rollback()

    print(f"  Totale bronze_prices_coal: "
          f"{table_count(conn, 'bronze_prices_coal'):,}")


# ── Riepilogo ─────────────────────────────────────────────────────────────────

def bronze_summary(conn):
    print("\n── Riepilogo bronze layer ──")
    tables = [
        "bronze_load",
        "bronze_prices_electricity",
        "bronze_prices_commodities",
        "bronze_prices_coal",
    ]
    for table in tables:
        try:
            print(f"  {table:<35} {table_count(conn, table):>10,} righe")
        except Exception:
            print(f"  {table:<35} tabella non trovata")