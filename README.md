# Energy-Data-Analysis

![Python](https://img.shields.io/badge/Python-3.11+-blue?logo=python&logoColor=white)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL-orange?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)
![Status](https://img.shields.io/badge/Status-In%20Progress-yellow)

Fundamental analysis of the Italian power market — from raw data ingestion to structured storage, economic signal generation, and systematic trading signals.

Built entirely on public data sources. No proprietary data required.

---

## What this project does

European electricity prices are determined by a physical mechanism: the **merit order**. Generation technologies are dispatched from cheapest to most expensive until demand is met. The last plant called sets the price for everyone. In Italy, that plant is almost always a **gas-fired CCGT**.

This project builds a complete analytical pipeline around this insight — ingesting real market data, computing the fundamental economics of power generation, and detecting when the spark spread deviates from its mean-reverting equilibrium.

---

## Data sources

| Source | Data | Granularity | Access |
|---|---|---|---|
| ENTSO-E Power Statistics | Hourly load, all European countries | Hourly | Free CSV download |
| Ember Energy | Day-ahead electricity price, Italy | Monthly | Free, Google Storage |
| Yahoo Finance (yfinance) | TTF natural gas, EU ETS CO₂ | Daily | Free API |
| Investing.com | Coal API2 CIF ARA (ARA benchmark) | Daily | Free CSV download |

All sources are publicly available. ENTSO-E publishes under EU Regulation 543/2013. Ember data is CC-BY 4.0. Yahoo Finance and Investing.com data used for personal research only.

---

## Architecture

```
Raw sources
  ENTSO-E CSVs         →  hourly load, 2019–2025, all EU countries
  Ember Energy CSV     →  monthly DA electricity price, Italy
  yfinance             →  TTF gas + EU ETS CO₂, daily
  Investing.com CSV    →  Coal ARA (API2 CIF ARA), daily

Bronze layer  (TimescaleDB — raw data, no transformations)
  bronze_load                    hourly load, all countries, all years
  bronze_prices_electricity      monthly electricity price, Italy
  bronze_prices_commodities      daily TTF + EUA
  bronze_prices_coal             daily coal ARA (USD/tonne)

Silver layer  (TimescaleDB — clean, derived, analysis-ready)
  silver_load_hourly             Italy only + temporal features (sin/cos encoding)
  silver_prices_daily            all prices aligned daily + spreads computed
  silver_market_monthly          monthly aggregates + ML-ready features

Analysis
  02_analysis.py                 merit order stack, spreads, OU calibration
  03_backtest.py                 walk-forward backtest with purging
```

**Bronze** stores data exactly as received from the source — every row knows its origin file. **Silver** transforms, aligns, and enriches: it filters Italy, forward-fills weekend gaps, converts coal from USD/tonne to EUR/MWh, and computes all spreads for every day in the sample.

---

## Key concepts and formulas

### Marginal cost of a thermal plant

```
MC = P_fuel / η + P_CO₂ × EF
```

### Clean spark spread — net margin of a gas CCGT

```
CSS = P_el - P_TTF / η_gas - P_CO₂ × EF_gas
```

### Clean dark spread — net margin of a coal plant

```
CDS = P_el - P_coal / η_coal - P_CO₂ × EF_coal
```

### Fuel switching price — gas price at which coal becomes cheaper

Derived by setting MC_gas = MC_coal and solving for P_gas:

```
P_switch = η_gas × (P_coal / η_coal + P_CO₂ × (EF_coal - EF_gas))
```

When TTF > P_switch → coal is marginal. When TTF < P_switch → gas is marginal.

### Parameters

| Parameter | Gas CCGT | Hard coal |
|---|---|---|
| Efficiency η | 0.52 | 0.38 |
| Emission factor EF (tCO₂/MWh_el) | 0.34 | 0.85 |

Coal price converted: `P_coal (€/MWh_th) = P_coal (USD/t) × USD_EUR / 8.14`

With dynamic coal prices from Investing.com, the fuel switching price and dark spread now vary daily — reflecting actual market conditions instead of a fixed proxy.

---

## Key charts

### Gas TTF and CO₂ EUA — price drivers
![TTF and EUA](figures/panel1_ttf_eua.png)

TTF spikes from ~10 to 100 €/MWh in 2022 following the Russia-Ukraine war. EUA follows a similar trajectory. Both normalise from 2023 onward.

### Clean spark spread
![Spark spread](figures/panel2_spark_spread.png)

The clean spark spread peaks at ~400 €/MWh during the 2022 crisis and stabilises around 60-80 €/MWh from 2023. The 30-day rolling bands show the mean-reversion structure that motivates the OU model.

### Marginal fuel regime
![Regime](figures/panel3_regime.png)

The fuel switching price (green) is now computed dynamically using daily coal ARA prices. When TTF exceeds this threshold, coal is the marginal generator. The brief coal-marginal periods in 2022 reflect the moment when gas became so expensive that even the carbon-penalised coal was cheaper to burn.

---

## Repository structure

```
Energy-Data-Analysis/
│
├── data_raw/                       # Source files (not committed)
│   ├── monthly_hourly_load_values_YYYY.csv
│   ├── da_prices.csv
│   ├── gas_co2.csv
│   └── coal_prices.csv
│
├── load_bronze.py                  # Bronze layer loader
├── load_silver.py                  # Silver layer loader + spread computation
├── init.sql                        # Bronze schema (TimescaleDB)
├── init_silver.sql                 # Silver schema (TimescaleDB)
├── docker-compose.yml              # TimescaleDB container
│
├── 01_load_and_ingestion.ipynb     # Data ingestion notebook
├── 02_analysis.py                  # Merit order, spreads, OU calibration
├── 03_backtest.py                  # Walk-forward backtest
│
└── figures/                        # Generated charts
```

---

## Setup

**Requirements:**
```bash
pip install polars pandas numpy matplotlib psycopg2-binary
pip install entsoe-py yfinance requests
```

**Start TimescaleDB:**
```bash
docker compose up -d
# wait ~10 seconds

docker exec -i energy_tsdb psql -U esl -d energy < init.sql
docker exec -i energy_tsdb psql -U esl -d energy < init_silver.sql
```

**Source files — place in `data_raw/`:**

| File | Source |
|---|---|
| `monthly_hourly_load_values_YYYY.csv` (2019–2025) | [ENTSO-E Power Statistics](https://www.entsoe.eu/publications/data/power-stats/) — direct download per year |
| `da_prices.csv` | Auto-downloaded by `01_ingestion.py` (Ember Energy) |
| `gas_co2.csv` | Auto-downloaded by `01_ingestion.py` (yfinance) |
| `coal_prices.csv` | [Investing.com](https://www.investing.com/commodities/coal-(api2)-cif-ara-futures-historical-data) — download as CSV, rename to `coal_prices.csv` |

> **Note:** raw data files are not included in this repository.
> See the Setup section for instructions on how to download each source.
> Data from Investing.com is used for personal research purposes only
> and is not redistributed.

**Run the pipeline:**

```python
# In notebook 01_load_and_ingestion.ipynb

from load_bronze import (
    get_conn, load_bronze_load,
    load_bronze_prices_electricity,
    load_bronze_prices_commodities,
    load_bronze_prices_coal,
    bronze_summary,
)

conn = get_conn()

load_bronze_load(conn)
load_bronze_prices_electricity(conn)
load_bronze_prices_commodities(conn)
load_bronze_prices_coal(conn)       # dynamic coal ARA prices

bronze_summary(conn)
conn.close()
```

```python
# Silver layer — from any notebook

from load_silver import (
    get_conn, load_silver_load_hourly,
    load_silver_prices_daily,
    load_silver_market_monthly,
    silver_summary,
)

conn = get_conn()
load_silver_load_hourly(conn)
load_silver_prices_daily(conn)      # uses dynamic coal if available
load_silver_market_monthly(conn)
silver_summary(conn)
conn.close()
```

```bash
# Analysis and backtest
python 02_analysis.py
python 03_backtest.py
```

**Expected database state after full load:**
```
silver_load_hourly        61,362 rows   2019-01-01 → 2025-12-31
silver_prices_daily        1,822 rows   2021-01-04 → 2025-12-30
silver_market_monthly         84 rows   2019-01-01 → 2025-12-01
bronze_prices_coal         1,755 rows   2020-01-02 → 2025-12-26
```

---

## Limitations

- **Electricity price is monthly** (Ember) — the daily spark spread reflects only gas and CO₂ movements within each month. Hourly DA prices via ENTSO-E API will be added when available.
- **Coal price in USD** — converted to EUR using a fixed proxy rate (0.92). A live EUR/USD feed would improve precision marginally.
- **Backtest sample is 36 monthly observations** — statistically limited. Walk-forward produces 4 OOS windows. Results validate methodology, not future performance.
- **Transaction costs are flat** (1 €/MWh) — real bid-ask on Power Italy futures is 2–5 €/MWh in normal conditions, wider under stress.

---

## Next steps

- **Hourly DA electricity prices** — ENTSO-E API (`query_day_ahead_prices`), unlocks hourly spark spread and robust OU calibration on ~26,000 observations
- **PUN daily** — `mercati-energetici` Python library (GME public API), immediate improvement to daily spark spread precision
- **Load forecasting** — LightGBM on `silver_load_hourly` (61k hours, temporal features already in DB)
- **Multi-country analysis** — Germany, Netherlands; Johansen cointegration on cross-border spreads