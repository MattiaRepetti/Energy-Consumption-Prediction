"""
load_silver.py — Trasforma i dati bronze nel layer silver.

Ordine di esecuzione:
    1. load_silver_load_hourly()
    2. load_silver_prices_daily()      ← ora include coal dinamico
    3. load_silver_market_monthly()

Uso da notebook:
    from load_silver import (
        get_conn, table_count,
        load_silver_load_hourly,
        load_silver_prices_daily,
        load_silver_market_monthly,
        silver_summary,
    )
"""

import math
from datetime import timezone as tz

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import os
from dotenv import load_dotenv
load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
CONN_STRING = os.getenv("DATABASE_URL")
USD_EUR = float(os.getenv("USD_EUR", "0.92"))


PAGE_SIZE   = 5000

# Parametri tecnici per calcolo spread
ETA_GAS    = 0.52
ETA_COAL   = 0.38
EF_GAS     = 0.34
EF_COAL    = 0.85
P_COAL_MWH_FALLBACK = 14.74   # ARA proxy fisso — usato solo se coal dinamico non disponibile

# USD → EUR tasso di cambio proxy (aggiorna se vuoi precisione)
USD_EUR = 0.92

# Contenuto energetico carbone: 1 tonne hard coal ≈ 8.14 MWh termici
COAL_MWH_PER_TONNE = 8.14

# Festività italiane (mese, giorno)
IT_HOLIDAYS = {
    (1,1),(1,6),(4,25),(5,1),(6,2),
    (8,15),(11,1),(12,8),(12,25),(12,26),
}


# ── DB helpers ────────────────────────────────────────────────────────────────

def get_conn():
    return psycopg2.connect(CONN_STRING)


def table_count(conn, table: str) -> int:
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        return cur.fetchone()[0]


def bulk_insert(conn, sql: str, rows: list) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=PAGE_SIZE)
    conn.commit()
    return len(rows)


def truncate_table(conn, table: str):
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {table}")
    conn.commit()


# ── Helpers ───────────────────────────────────────────────────────────────────

def sin_cos(value: float, period: float):
    angle = 2 * math.pi * value / period
    return math.sin(angle), math.cos(angle)


def is_holiday(dt) -> bool:
    return (dt.month, dt.day) in IT_HOLIDAYS


def f(v):
    """None se NaN, altrimenti float."""
    return None if pd.isna(v) else float(v)


def calc_spreads(ttf, eua, price_el, coal_mwh=None) -> dict:
    """
    Calcola tutti gli spread per una riga giornaliera.

    coal_mwh: prezzo carbone in €/MWh_th (dinamico se disponibile).
              Se None usa il proxy fisso P_COAL_MWH_FALLBACK.
    """
    p_coal = coal_mwh if coal_mwh is not None else P_COAL_MWH_FALLBACK

    out = dict(
        mc_gas_eur_mwh=None, mc_coal_eur_mwh=None,
        spark_spread=None, dark_spread=None,
        clean_spark_spread=None, clean_dark_spread=None,
        fuel_switch_price=None, coal_is_marginal=None,
    )

    if ttf is not None and eua is not None:
        out["mc_gas_eur_mwh"]    = ttf / ETA_GAS + eua * EF_GAS
        out["mc_coal_eur_mwh"]   = p_coal / ETA_COAL + eua * EF_COAL
        out["fuel_switch_price"] = ETA_GAS * (
            p_coal / ETA_COAL + eua * (EF_COAL - EF_GAS)
        )

    if price_el is not None and ttf is not None and eua is not None:
        out["spark_spread"]       = price_el - ttf / ETA_GAS
        out["dark_spread"]        = price_el - p_coal / ETA_COAL
        out["clean_spark_spread"] = price_el - ttf / ETA_GAS  - eua * EF_GAS
        out["clean_dark_spread"]  = price_el - p_coal / ETA_COAL - eua * EF_COAL
        if out["fuel_switch_price"] is not None:
            out["coal_is_marginal"] = ttf > out["fuel_switch_price"]

    return out


def dedup(rows: list) -> list:
    """Deduplica per primo elemento (timestamp) — tieni ultima occorrenza."""
    seen = {}
    for row in rows:
        seen[row[0]] = row
    return list(seen.values())


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_name = %s
            )
        """, (table,))
        return cur.fetchone()[0]


# ── Silver Load Hourly ────────────────────────────────────────────────────────

def load_silver_load_hourly(conn, truncate: bool = True):
    print("\n── silver_load_hourly ──")

    if truncate:
        truncate_table(conn, "silver_load_hourly")
        print("  Tabella svuotata")

    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (date_utc)
                date_utc, value_mw, source_file
            FROM bronze_load
            WHERE country_code = 'IT'
              AND value_mw IS NOT NULL
            ORDER BY date_utc, loaded_at DESC
        """)
        rows_raw = cur.fetchall()

    print(f"  Righe bronze IT: {len(rows_raw):,}")

    sql = """
        INSERT INTO silver_load_hourly (
            date_utc, load_mw,
            hour_of_day, day_of_week, month, year,
            is_weekend, is_holiday_it,
            hour_sin, hour_cos, dow_sin, dow_cos, month_sin, month_cos,
            source_file
        ) VALUES %s
        ON CONFLICT (date_utc) DO UPDATE SET
            load_mw     = EXCLUDED.load_mw,
            source_file = EXCLUDED.source_file,
            created_at  = NOW()
    """

    rows_out = []
    for date_utc, value_mw, source_file in rows_raw:
        h   = date_utc.hour
        dow = date_utc.weekday()
        m   = date_utc.month
        y   = date_utc.year
        h_sin,   h_cos   = sin_cos(h,     24)
        dow_sin, dow_cos = sin_cos(dow,     7)
        m_sin,   m_cos   = sin_cos(m - 1, 12)
        rows_out.append((
            date_utc, value_mw,
            h, dow, m, y,
            dow >= 5,
            is_holiday(date_utc),
            h_sin, h_cos, dow_sin, dow_cos, m_sin, m_cos,
            source_file,
        ))

    rows_out = dedup(rows_out)
    print(f"  Dopo dedup: {len(rows_out):,}")

    n = bulk_insert(conn, sql, rows_out)
    print(f"  Inserite: {n:,} righe")
    print(f"  Totale: {table_count(conn, 'silver_load_hourly'):,}")


# ── Silver Prices Daily ───────────────────────────────────────────────────────

def load_silver_prices_daily(conn, truncate: bool = True):
    print("\n── silver_prices_daily ──")

    if truncate:
        truncate_table(conn, "silver_prices_daily")
        print("  Tabella svuotata")

    # ── Commodity giornaliero (TTF + EUA) ─────────────────────────────────────
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DATE(date_utc) AS day,
                   AVG(ttf_eur_mwh)   AS ttf,
                   AVG(eua_eur_tonne) AS eua
            FROM bronze_prices_commodities
            GROUP BY 1
            ORDER BY 1
        """)
        comm_rows = cur.fetchall()

    if not comm_rows:
        print("  Nessun dato commodity — skip")
        return

    # ── Prezzi elettricità (mensili) ──────────────────────────────────────────
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DATE(date_utc) AS day, AVG(price_eur_mwh) AS price_el
            FROM bronze_prices_electricity
            WHERE iso3_code = 'ITA' OR country ILIKE '%italy%'
            GROUP BY 1
            ORDER BY 1
        """)
        el_rows = cur.fetchall()

    # ── Coal ARA (dinamico, se disponibile) ───────────────────────────────────
    coal_rows = []
    if _table_exists(conn, "bronze_prices_coal"):
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DATE(date_utc) AS day,
                       AVG(price_usd_tonne) AS coal_usd_tonne
                FROM bronze_prices_coal
                GROUP BY 1
                ORDER BY 1
            """)
            coal_rows = cur.fetchall()
        print(f"  Coal ARA: {len(coal_rows)} giorni disponibili")
    else:
        print("  Coal ARA: tabella non trovata — uso proxy fisso ARA")

    # ── Costruisci DataFrame base ─────────────────────────────────────────────
    comm_df = pd.DataFrame(comm_rows, columns=["day","ttf","eua"])
    comm_df["day"] = pd.to_datetime(comm_df["day"]).dt.tz_localize(None)
    comm_df = comm_df.set_index("day")

    el_df = pd.DataFrame(el_rows, columns=["day","price_el"])
    el_df["day"] = pd.to_datetime(el_df["day"]).dt.tz_localize(None)
    el_df = el_df.set_index("day")

    date_range = pd.date_range(
        start=comm_df.index.min(),
        end=comm_df.index.max(),
        freq="D"
    )

    df = pd.DataFrame(index=date_range)
    df.index.name = "day"
    df = df.join(comm_df, how="left")
    df = df.join(el_df.reindex(df.index, method="ffill"), how="left")

    # ── Coal dinamico ─────────────────────────────────────────────────────────
    if coal_rows:
        coal_df = pd.DataFrame(coal_rows, columns=["day","coal_usd_tonne"])
        coal_df["day"] = pd.to_datetime(coal_df["day"]).dt.tz_localize(None)
        coal_df = coal_df.set_index("day")
        df = df.join(coal_df, how="left")
        df["coal_usd_tonne"] = df["coal_usd_tonne"].ffill(limit=7)
        # Converti USD/tonne → EUR/MWh_th
        df["coal_eur_mwh"] = df["coal_usd_tonne"] * USD_EUR / COAL_MWH_PER_TONNE
    else:
        df["coal_eur_mwh"] = None   # usa fallback fisso in calc_spreads

    # ── Flag interpolazione ───────────────────────────────────────────────────
    df["ttf_interp"] = df["ttf"].isna()
    df["eua_interp"] = df["eua"].isna()
    df["el_interp"]  = df["price_el"].isna()

    # ── Forward fill ──────────────────────────────────────────────────────────
    df["ttf"]      = df["ttf"].ffill(limit=3)
    df["eua"]      = df["eua"].ffill(limit=3)
    df["price_el"] = df["price_el"].ffill(limit=31)

    print(f"  Giorni: {len(df):,} | TTF: {df['ttf'].notna().sum()} | "
          f"EUA: {df['eua'].notna().sum()} | El: {df['price_el'].notna().sum()} | "
          f"Coal dinamico: {df['coal_eur_mwh'].notna().sum()}")

    # ── Insert ────────────────────────────────────────────────────────────────
    sql = """
        INSERT INTO silver_prices_daily (
            date_utc,
            ttf_eur_mwh, eua_eur_tonne, price_el_eur_mwh,
            ttf_interpolated, eua_interpolated, el_interpolated,
            mc_gas_eur_mwh, mc_coal_eur_mwh,
            spark_spread, dark_spread,
            clean_spark_spread, clean_dark_spread,
            fuel_switch_price, coal_is_marginal
        ) VALUES %s
        ON CONFLICT (date_utc) DO UPDATE SET
            ttf_eur_mwh        = EXCLUDED.ttf_eur_mwh,
            eua_eur_tonne      = EXCLUDED.eua_eur_tonne,
            price_el_eur_mwh   = EXCLUDED.price_el_eur_mwh,
            mc_coal_eur_mwh    = EXCLUDED.mc_coal_eur_mwh,
            clean_spark_spread = EXCLUDED.clean_spark_spread,
            clean_dark_spread  = EXCLUDED.clean_dark_spread,
            fuel_switch_price  = EXCLUDED.fuel_switch_price,
            coal_is_marginal   = EXCLUDED.coal_is_marginal,
            created_at         = NOW()
    """

    rows_out = []
    for day, row in df.iterrows():
        ttf       = f(row["ttf"])
        eua       = f(row["eua"])
        price_el  = f(row["price_el"])
        coal_mwh  = f(row["coal_eur_mwh"])   # None se non disponibile

        sp = calc_spreads(ttf, eua, price_el, coal_mwh=coal_mwh)

        day_utc = day.to_pydatetime().replace(tzinfo=tz.utc)

        rows_out.append((
            day_utc,
            ttf, eua, price_el,
            bool(row["ttf_interp"]),
            bool(row["eua_interp"]),
            bool(row["el_interp"]),
            sp["mc_gas_eur_mwh"],
            sp["mc_coal_eur_mwh"],
            sp["spark_spread"],
            sp["dark_spread"],
            sp["clean_spark_spread"],
            sp["clean_dark_spread"],
            sp["fuel_switch_price"],
            sp["coal_is_marginal"],
        ))

    rows_out = dedup(rows_out)
    print(f"  Dopo dedup: {len(rows_out):,}")

    n = bulk_insert(conn, sql, rows_out)
    print(f"  Inserite: {n:,} righe")
    print(f"  Totale: {table_count(conn, 'silver_prices_daily'):,}")


# ── Silver Market Monthly ─────────────────────────────────────────────────────

def load_silver_market_monthly(conn, truncate: bool = True):
    print("\n── silver_market_monthly ──")

    if truncate:
        truncate_table(conn, "silver_market_monthly")
        print("  Tabella svuotata")

    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                DATE_TRUNC('month', date_utc) AS month_utc,
                AVG(load_mw)                  AS avg_load_mw,
                SUM(load_mw) / 1000.0         AS total_load_gwh,
                MAX(load_mw)                  AS peak_load_mw,
                MIN(load_mw)                  AS min_load_mw,
                STDDEV(load_mw)               AS load_std_mw,
                COUNT(*)                      AS n_hours
            FROM silver_load_hourly
            GROUP BY 1
            ORDER BY 1
        """)
        load_rows = cur.fetchall()

    load_df = pd.DataFrame(load_rows,
        columns=["month_utc","avg_load_mw","total_load_gwh",
                 "peak_load_mw","min_load_mw","load_std_mw","n_hours"])
    load_df["month_utc"] = pd.to_datetime(load_df["month_utc"])
    load_df = load_df.set_index("month_utc")

    load_df["load_rolling_12m"] = load_df["avg_load_mw"].rolling(12, min_periods=3).mean()
    load_df["load_anomaly_pct"] = (
        (load_df["avg_load_mw"] - load_df["load_rolling_12m"])
        / load_df["load_rolling_12m"] * 100
    )

    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                DATE_TRUNC('month', date_utc) AS month_utc,
                AVG(ttf_eur_mwh)              AS ttf_avg,
                AVG(eua_eur_tonne)            AS eua_avg,
                AVG(price_el_eur_mwh)         AS price_el_avg,
                AVG(clean_spark_spread)       AS clean_spark_avg,
                AVG(clean_dark_spread)        AS clean_dark_avg,
                AVG(fuel_switch_price)        AS fuel_switch_avg
            FROM silver_prices_daily
            WHERE ttf_eur_mwh IS NOT NULL
            GROUP BY 1
            ORDER BY 1
        """)
        price_rows = cur.fetchall()

    price_df = pd.DataFrame(price_rows,
        columns=["month_utc","ttf_avg","eua_avg","price_el_avg",
                 "clean_spark_avg","clean_dark_avg","fuel_switch_avg"])
    price_df["month_utc"] = pd.to_datetime(price_df["month_utc"])
    price_df = price_df.set_index("month_utc")

    df = load_df.join(price_df, how="outer").reset_index()
    print(f"  Mesi disponibili: {len(df)}")

    sql = """
        INSERT INTO silver_market_monthly (
            month_utc,
            avg_load_mw, total_load_gwh, peak_load_mw,
            min_load_mw, load_std_mw, n_hours,
            load_anomaly_pct,
            ttf_avg, eua_avg, price_el_avg,
            clean_spark_avg, clean_dark_avg, fuel_switch_avg,
            month, year, month_sin, month_cos
        ) VALUES %s
        ON CONFLICT (month_utc) DO UPDATE SET
            avg_load_mw      = EXCLUDED.avg_load_mw,
            clean_spark_avg  = EXCLUDED.clean_spark_avg,
            clean_dark_avg   = EXCLUDED.clean_dark_avg,
            fuel_switch_avg  = EXCLUDED.fuel_switch_avg,
            load_anomaly_pct = EXCLUDED.load_anomaly_pct,
            created_at       = NOW()
    """

    rows_out = []
    for _, row in df.iterrows():
        m = int(row["month_utc"].month)
        y = int(row["month_utc"].year)
        m_sin, m_cos = sin_cos(m - 1, 12)

        month_utc = row["month_utc"].to_pydatetime()
        if month_utc.tzinfo is None:
            month_utc = month_utc.replace(tzinfo=tz.utc)

        rows_out.append((
            month_utc,
            f(row.get("avg_load_mw")),   f(row.get("total_load_gwh")),
            f(row.get("peak_load_mw")),  f(row.get("min_load_mw")),
            f(row.get("load_std_mw")),
            int(row["n_hours"]) if pd.notna(row.get("n_hours")) else None,
            f(row.get("load_anomaly_pct")),
            f(row.get("ttf_avg")),       f(row.get("eua_avg")),
            f(row.get("price_el_avg")),
            f(row.get("clean_spark_avg")), f(row.get("clean_dark_avg")),
            f(row.get("fuel_switch_avg")),
            m, y, m_sin, m_cos,
        ))

    rows_out = dedup(rows_out)

    n = bulk_insert(conn, sql, rows_out)
    print(f"  Inserite: {n:,} righe")
    print(f"  Totale: {table_count(conn, 'silver_market_monthly'):,}")


# ── Riepilogo ─────────────────────────────────────────────────────────────────

def silver_summary(conn):
    print("\n── Riepilogo silver layer ──")
    tables = {
        "silver_load_hourly":    "date_utc",
        "silver_prices_daily":   "date_utc",
        "silver_market_monthly": "month_utc",
    }
    for t, ts_col in tables.items():
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*), MIN({ts_col}), MAX({ts_col}) FROM {t}")
                n, min_dt, max_dt = cur.fetchone()
            print(f"  {t:<30} {n:>8,} righe | {min_dt} → {max_dt}")
        except Exception as e:
            print(f"  {t:<30} ERRORE: {e}")