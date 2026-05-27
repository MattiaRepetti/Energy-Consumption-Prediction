-- ============================================================
-- Energy Data Platform — Schema Silver
-- Layer silver: dati puliti, trasformati, pronti per l'analisi
-- Fonte: tabelle bronze_*
-- Regole:
--   - Solo trasformazioni su dati esistenti, nessun dato inventato
--   - Solo Italia (country_code = 'IT')
--   - Una granularità per tabella
--   - Spark spread e indicatori derivati calcolati qui
-- ============================================================

-- ============================================================
-- SILVER LOAD HOURLY
-- Load Italia orario pulito con feature temporali
-- Granularità: 1 ora
-- Fonte: bronze_load WHERE country_code = 'IT'
-- ============================================================
CREATE TABLE IF NOT EXISTS silver_load_hourly (
    date_utc        TIMESTAMPTZ     NOT NULL,

    -- Valore
    load_mw         DOUBLE PRECISION NOT NULL,

    -- Feature temporali (pre-calcolate per velocizzare i modelli)
    hour_of_day     SMALLINT        NOT NULL,  -- 0-23
    day_of_week     SMALLINT        NOT NULL,  -- 0=lunedì, 6=domenica
    month           SMALLINT        NOT NULL,  -- 1-12
    year            SMALLINT        NOT NULL,
    is_weekend      BOOLEAN         NOT NULL,
    is_holiday_it   BOOLEAN         NOT NULL,  -- festività italiane

    -- Encoding ciclico (sin/cos) — pronto per ML
    hour_sin        DOUBLE PRECISION,
    hour_cos        DOUBLE PRECISION,
    dow_sin         DOUBLE PRECISION,
    dow_cos         DOUBLE PRECISION,
    month_sin       DOUBLE PRECISION,
    month_cos       DOUBLE PRECISION,

    -- Metadati
    source_file     TEXT,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'silver_load_hourly', 'date_utc',
    chunk_time_interval => INTERVAL '1 month',
    if_not_exists => TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_silver_load_hourly_ts
    ON silver_load_hourly (date_utc);

CREATE INDEX IF NOT EXISTS idx_silver_load_hourly_hour
    ON silver_load_hourly (hour_of_day, day_of_week);


-- ============================================================
-- SILVER PRICES DAILY
-- Tutti i prezzi allineati al giorno + spread calcolati
-- Granularità: 1 giorno
-- Fonte: bronze_prices_commodities + bronze_prices_electricity
-- ============================================================
CREATE TABLE IF NOT EXISTS silver_prices_daily (
    date_utc            TIMESTAMPTZ     NOT NULL,

    -- Prezzi raw
    ttf_eur_mwh         DOUBLE PRECISION,   -- gas TTF (yfinance)
    eua_eur_tonne       DOUBLE PRECISION,   -- CO₂ EUA (yfinance)
    price_el_eur_mwh    DOUBLE PRECISION,   -- prezzo DA elettricità

    -- Flag qualità dato
    ttf_interpolated    BOOLEAN DEFAULT FALSE,   -- forward-fill applicato
    eua_interpolated    BOOLEAN DEFAULT FALSE,
    el_interpolated     BOOLEAN DEFAULT FALSE,

    -- Spread calcolati
    -- Parametri: CCGT eta=0.52, EF_gas=0.34 | Coal eta=0.38, EF_coal=0.85
    mc_gas_eur_mwh      DOUBLE PRECISION,   -- costo marginale gas
    mc_coal_eur_mwh     DOUBLE PRECISION,   -- costo marginale carbone (proxy fisso ARA)
    spark_spread        DOUBLE PRECISION,   -- price_el - mc_gas
    dark_spread         DOUBLE PRECISION,   -- price_el - mc_coal
    clean_spark_spread  DOUBLE PRECISION,   -- price_el - ttf/0.52 - eua*0.34
    clean_dark_spread   DOUBLE PRECISION,   -- price_el - coal/0.38 - eua*0.85
    fuel_switch_price   DOUBLE PRECISION,   -- soglia gas: dark_mc = spark_mc

    -- Regime
    coal_is_marginal    BOOLEAN,            -- TRUE se gas > fuel_switch_price

    created_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'silver_prices_daily', 'date_utc',
    chunk_time_interval => INTERVAL '1 year',
    if_not_exists => TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_silver_prices_daily_ts
    ON silver_prices_daily (date_utc);


-- ============================================================
-- SILVER MARKET MONTHLY
-- Vista analitica mensile — tutto allineato
-- Granularità: 1 mese
-- Fonte: silver_load_hourly + silver_prices_daily
-- ============================================================
CREATE TABLE IF NOT EXISTS silver_market_monthly (
    month_utc           TIMESTAMPTZ     NOT NULL,  -- primo giorno del mese

    -- Load aggregato
    avg_load_mw         DOUBLE PRECISION,   -- media oraria mensile
    total_load_gwh      DOUBLE PRECISION,   -- totale mensile in GWh
    peak_load_mw        DOUBLE PRECISION,   -- picco massimo orario
    min_load_mw         DOUBLE PRECISION,   -- minimo orario
    load_std_mw         DOUBLE PRECISION,   -- deviazione standard oraria
    n_hours             INTEGER,            -- ore disponibili (ideale=720/744)

    -- Load anomaly (deviazione dalla media stagionale rolling 12 mesi)
    load_anomaly_pct    DOUBLE PRECISION,

    -- Prezzi medi mensili
    ttf_avg             DOUBLE PRECISION,
    eua_avg             DOUBLE PRECISION,
    price_el_avg        DOUBLE PRECISION,

    -- Spread medi mensili
    clean_spark_avg     DOUBLE PRECISION,
    clean_dark_avg      DOUBLE PRECISION,
    fuel_switch_avg     DOUBLE PRECISION,

    -- Feature ML pronte
    month               SMALLINT,
    year                SMALLINT,
    month_sin           DOUBLE PRECISION,
    month_cos           DOUBLE PRECISION,

    created_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'silver_market_monthly', 'month_utc',
    chunk_time_interval => INTERVAL '1 year',
    if_not_exists => TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_silver_market_monthly_ts
    ON silver_market_monthly (month_utc);


-- ============================================================
-- UTILITY VIEWS
-- ============================================================

-- Ultime 24 ore di load Italia
CREATE OR REPLACE VIEW v_silver_load_last24h AS
SELECT date_utc, load_mw, hour_of_day, day_of_week, is_weekend
FROM silver_load_hourly
WHERE date_utc >= NOW() - INTERVAL '24 hours'
ORDER BY date_utc;

-- Spread corrente vs media storica
CREATE OR REPLACE VIEW v_silver_spread_summary AS
SELECT
    date_utc,
    clean_spark_spread,
    clean_dark_spread,
    coal_is_marginal,
    AVG(clean_spark_spread) OVER (
        ORDER BY date_utc
        ROWS BETWEEN 364 PRECEDING AND CURRENT ROW
    ) AS spark_rolling_avg_365d,
    STDDEV(clean_spark_spread) OVER (
        ORDER BY date_utc
        ROWS BETWEEN 364 PRECEDING AND CURRENT ROW
    ) AS spark_rolling_std_365d
FROM silver_prices_daily
WHERE clean_spark_spread IS NOT NULL
ORDER BY date_utc DESC;

CREATE TABLE IF NOT EXISTS bronze_prices_coal (
    id              BIGSERIAL,
    date_utc        TIMESTAMPTZ     NOT NULL,
    price_usd_tonne DOUBLE PRECISION,
    source_file     TEXT            NOT NULL,
    loaded_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'bronze_prices_coal', 'date_utc',
    chunk_time_interval => INTERVAL '1 year',
    if_not_exists => TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bronze_coal_date
    ON bronze_prices_coal (date_utc);