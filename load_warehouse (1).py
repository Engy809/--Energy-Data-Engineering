import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

DB = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=os.getenv("PGPORT", "5432"),
    database=os.getenv("PGDATABASE", "energy_dw"),
    user=os.getenv("PGUSER", "postgres"),
    password=os.getenv("PGPASSWORD", "postgres"),
)
SILVER = "lake/silver"
COLS = ["iso_code", "year", "population", "gdp_total", "gdp_per_capita", "renewables_share_energy",
        "renewables_consumption", "fossil_fuel_consumption", "greenhouse_gas_emissions"]


def build_frames():
    energy_df = pd.read_parquet(f"{SILVER}/energy_clean.parquet")
    gdp_df = pd.read_parquet(f"{SILVER}/gdp_clean.parquet")
    fact_df = energy_df.rename(columns={"gdp": "gdp_total"}).merge(
        gdp_df[["iso_code", "year", "gdp_per_capita"]], on=["iso_code", "year"], how="left")
    countries = (energy_df[["iso_code", "country"]].drop_duplicates("iso_code")
                 .merge(gdp_df[["iso_code", "region", "income_level"]].drop_duplicates("iso_code"),
                        on="iso_code", how="left"))
    years = pd.DataFrame({"year": sorted(fact_df["year"].unique())})
    return fact_df, countries, years


def records(df):
    return [tuple(None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in row)
            for row in df.itertuples(index=False, name=None)]


def snapshot(cur):
    out = {}
    for t in ["dim_country", "dim_year", "fact_energy_gdp"]:
        cur.execute(f"SELECT COUNT(*), md5(string_agg(x::text, '|' ORDER BY x::text)) FROM {t} x")
        out[t] = cur.fetchone()
    return out


def load(conn, since_year=None):
    fact_df, countries, years = build_frames()
    if since_year is not None:
        fact_df = fact_df[fact_df["year"] > since_year]
    cur = conn.cursor()
    with open("schema.sql") as f:
        cur.execute(f.read())
    execute_values(cur, """INSERT INTO dim_country VALUES %s ON CONFLICT (iso_code) DO UPDATE SET
        country_name = EXCLUDED.country_name, region = EXCLUDED.region, income_level = EXCLUDED.income_level""",
        records(countries))
    execute_values(cur, "INSERT INTO dim_year VALUES %s ON CONFLICT (year) DO NOTHING", records(years))
    execute_values(cur, f"""INSERT INTO fact_energy_gdp ({",".join(COLS)}) VALUES %s ON CONFLICT (iso_code, year) DO UPDATE SET
        {",".join(f"{c} = EXCLUDED.{c}" for c in COLS[2:])}""", records(fact_df[COLS]))
    conn.commit()
    return len(fact_df)


if __name__ == "__main__":
    admin = psycopg2.connect(**{**DB, "database": "postgres"})
    admin.autocommit = True
    acur = admin.cursor()
    acur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DB["database"],))
    if not acur.fetchone():
        acur.execute(f'CREATE DATABASE "{DB["database"]}"')
    admin.close()

    conn = psycopg2.connect(**DB)
    load(conn)
    before = snapshot(conn.cursor())
    load(conn)
    after = snapshot(conn.cursor())
    print(before)
    print("Idempotency:", before == after)
    conn.close()
