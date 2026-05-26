-- ============================================================
-- Energy Data Platform — Schema Bronze
-- Layer bronze: dati raw, nessuna trasformazione, fedeli alla fonte
-- ============================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ============================================================
-- BRONZE LOAD — ENTSO-E Monthly Hourly Load Values
-- Fonte: ENTSO-E Power Statistics CSV (sep=; o sep=tab)
-- Granularità: oraria per paese
-- ============================================================
CREATE TABLE IF NOT EXISTS bronze_load (
    id              BIGSERIAL,
    measure_item    TEXT,
    date_utc        TIMESTAMPTZ     NOT NULL,
    date_short      TEXT,
    time_from       TEXT,
    time_to         TEXT,
    country_code    TEXT            NOT NULL,
    cov_ratio       SMALLINT,
    value_mw        DOUBLE PRECISION,
    value_scale100  DOUBLE PRECISION,
    create_date     TEXT,
    source_file     TEXT            NOT NULL,
    loaded_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'bronze_load', 'date_utc',
    chunk_time_interval => INTERVAL '1 month',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_bronze_load_country
    ON bronze_load (country_code, date_utc DESC);

CREATE INDEX IF NOT EXISTS idx_bronze_load_source
    ON bronze_load (source_file);


-- ============================================================
-- BRONZE PRICES ELECTRICITY — Ember Monthly DA Prices
-- Fonte: Ember European Wholesale Electricity Price Data (CSV)
-- Granularità: mensile per paese
-- ============================================================
CREATE TABLE IF NOT EXISTS bronze_prices_electricity (
    id              BIGSERIAL,
    date_utc        TIMESTAMPTZ     NOT NULL,
    country         TEXT,
    iso3_code       TEXT,
    price_eur_mwh   DOUBLE PRECISION,
    source_file     TEXT            NOT NULL,
    loaded_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'bronze_prices_electricity', 'date_utc',
    chunk_time_interval => INTERVAL '1 year',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_bronze_prices_elec_country
    ON bronze_prices_electricity (iso3_code, date_utc DESC);


-- ============================================================
-- BRONZE PRICES COMMODITIES — Gas TTF + CO₂ EUA (yfinance)
-- Fonte: Yahoo Finance via yfinance (TTE=F, CO2.L)
-- Granularità: giornaliera
-- ============================================================
CREATE TABLE IF NOT EXISTS bronze_prices_commodities (
    id              BIGSERIAL,
    date_utc        TIMESTAMPTZ     NOT NULL,
    ttf_eur_mwh     DOUBLE PRECISION,
    eua_eur_tonne   DOUBLE PRECISION,
    source_file     TEXT            NOT NULL,
    loaded_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'bronze_prices_commodities', 'date_utc',
    chunk_time_interval => INTERVAL '1 year',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_bronze_prices_comm_date
    ON bronze_prices_commodities (date_utc DESC);


-- ============================================================
-- UTILITY VIEW — dati IT allineati su base giornaliera
-- Utile per join rapidi durante l'analisi
-- ============================================================
CREATE OR REPLACE VIEW v_italy_daily AS
SELECT
    time_bucket('1 day', l.date_utc)   AS day,
    AVG(l.value_mw)                     AS avg_load_mw,
    SUM(l.value_mw)                     AS total_load_mwh,
    COUNT(*)                            AS n_hours,
    AVG(c.ttf_eur_mwh)                  AS ttf_eur_mwh,
    AVG(c.eua_eur_tonne)                AS eua_eur_tonne
FROM bronze_load l
LEFT JOIN bronze_prices_commodities c
    ON time_bucket('1 day', l.date_utc) = time_bucket('1 day', c.date_utc)
WHERE l.country_code = 'IT'
GROUP BY 1
ORDER BY 1 DESC;