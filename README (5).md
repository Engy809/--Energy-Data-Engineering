# World Energy and Economy Data Pipeline

Data Engineering course project

## Team
- Member 1: alaa mohamed
- Member 2: esraa ahmed
- Member 3: engy mohamed 

## Pipeline
Sources -> Bronze (raw) -> Silver (clean Parquet) -> PostgreSQL star schema -> Gold (analytics-ready Parquet) -> SQL and charts

## Data Sources
| Source | Format | Licence |
|---|---|---|
| Our World in Data energy dataset: https://github.com/owid/energy-data | CSV | CC BY 4.0 |
| World Bank GDP per capita (NY.GDP.PCAP.CD): https://api.worldbank.org/v2/country/all/indicator/NY.GDP.PCAP.CD | JSON API | CC BY 4.0 |
| World Bank country list (region, income group): https://api.worldbank.org/v2/country | JSON API | CC BY 4.0 |

## Folder Layout
```
lake/bronze/    raw files as downloaded
lake/silver/    energy_clean.parquet, gdp_clean.parquet, quarantine.parquet, quality_report.csv
lake/gold/      country_year_enriched.parquet, yearly_renewables_trend.parquet, country_profile.parquet
state/          watermark.json
logs/           pipeline_run_log.csv, row_counts.csv
schema.sql      star schema (dim_country, dim_year, fact_energy_gdp)
queries.sql     business questions
clean_and_quality.py, load_warehouse.py, pipeline.py
```

## Star Schema
Grain of fact_energy_gdp: one row per country per year.
Dimensions: dim_country (iso_code, country_name, region, income_level) and dim_year (year).

## How to Run
Requirements: Python 3, PostgreSQL, `pip install pandas pyarrow psycopg2-binary requests`.

Connection settings are read from PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD (defaults: localhost, 5432, energy_dw, postgres, postgres).

```
python pipeline.py                     full run: ingest, silver and quality, warehouse load, gold, row counts
python pipeline.py --skip-ingest       reuse the files already in lake/bronze
python pipeline.py --full              ignore the watermark and reload everything
python pipeline.py --incremental-test  delete the latest years from the warehouse and reload only them
python load_warehouse.py               load the warehouse and run the idempotency check
```

## Incremental Load
The watermark in state/watermark.json stores the latest year loaded into the fact table. Each run loads only rows with a later year. Loads use upserts, so running the pipeline twice gives the same warehouse.
