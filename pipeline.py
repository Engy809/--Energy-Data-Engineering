import argparse
import glob
import json
import os
import subprocess
import sys
import time
from datetime import datetime

import pandas as pd
import psycopg2
import requests

import load_warehouse as dw

BRONZE, SILVER, GOLD = "lake/bronze", "lake/silver", "lake/gold"
STATE = "state/watermark.json"
LOG = "logs/pipeline_run_log.csv"
OWID_URL = "https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv"
GDP_URL = "https://api.worldbank.org/v2/country/all/indicator/NY.GDP.PCAP.CD?format=json&date=2000:2023&per_page=20000"
COUNTRY_URL = "https://api.worldbank.org/v2/country?format=json&per_page=400"

RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
logs = []


def read_watermark():
    if os.path.exists(STATE):
        with open(STATE) as f:
            return json.load(f)
    return {}


def write_watermark(wm):
    os.makedirs("state", exist_ok=True)
    with open(STATE, "w") as f:
        json.dump(wm, f)


def run_task(name, func):
    for attempt in range(1, 4):
        t0 = time.time()
        try:
            rows = func()
            logs.append({"run_id": RUN_ID, "task": name, "status": "SUCCESS",
                         "duration_sec": round(time.time() - t0, 2), "rows": rows})
            print(f"[OK] {name} | rows: {rows}")
            return rows
        except Exception as e:
            print(f"[RETRY {attempt}] {name}: {e}")
            time.sleep(1)
    logs.append({"run_id": RUN_ID, "task": name, "status": "FAILED", "duration_sec": 0, "rows": 0})
    raise SystemExit(f"Task {name} failed")


def ingest_owid_csv():
    os.makedirs(BRONZE, exist_ok=True)
    r = requests.get(OWID_URL, timeout=60)
    r.raise_for_status()
    with open(f"{BRONZE}/owid_energy_raw.csv", "wb") as f:
        f.write(r.content)
    return len(pd.read_csv(f"{BRONZE}/owid_energy_raw.csv"))


def ingest_wb_api():
    os.makedirs(BRONZE, exist_ok=True)
    gdp = requests.get(GDP_URL, timeout=60).json()
    countries = requests.get(COUNTRY_URL, timeout=60).json()
    with open(f"{BRONZE}/wb_gdp_raw.json", "w") as f:
        json.dump(gdp, f)
    with open(f"{BRONZE}/wb_countries_raw.json", "w") as f:
        json.dump(countries, f)
    return len(gdp[1]) + len(countries[1])


def silver_quality():
    subprocess.run([sys.executable, "clean_and_quality.py"], check=True, stdout=subprocess.DEVNULL)
    return len(pd.read_parquet(f"{SILVER}/energy_clean.parquet")) + len(pd.read_parquet(f"{SILVER}/gdp_clean.parquet"))


def load_dw(conn, full):
    wm = read_watermark()
    since = None if full else wm.get("fact_year")
    loaded = dw.load(conn, since_year=since)
    fact_df, _, _ = dw.build_frames()
    wm["fact_year"] = int(fact_df["year"].max())
    write_watermark(wm)
    return loaded


def build_gold():
    os.makedirs(GOLD, exist_ok=True)
    fact_df, countries, _ = dw.build_frames()
    wide = fact_df.merge(countries[["iso_code", "region", "income_level"]], on="iso_code", how="left")
    measures = ["renewables_share_energy", "renewables_consumption", "fossil_fuel_consumption", "greenhouse_gas_emissions"]
    wide = wide[wide[measures].notna().any(axis=1)].copy()
    wide["emissions_tonnes_per_capita"] = wide["greenhouse_gas_emissions"] * 1e6 / wide["population"]
    wide.to_parquet(f"{GOLD}/country_year_enriched.parquet", index=False)

    trend = (wide[wide["year"].between(2000, 2023)].groupby("year", as_index=False)["renewables_share_energy"]
             .mean().rename(columns={"renewables_share_energy": "avg_renewables"}))
    trend.to_parquet(f"{GOLD}/yearly_renewables_trend.parquet", index=False)

    recent = wide[wide["year"] >= 2000]
    profile = recent.groupby(["iso_code", "country"], as_index=False).agg(
        avg_renewables=("renewables_share_energy", "mean"),
        latest_year=("year", "max"))
    last_gdp = (wide.dropna(subset=["gdp_per_capita"]).sort_values("year")
                .groupby("iso_code", as_index=False).last()[["iso_code", "gdp_per_capita"]]
                .rename(columns={"gdp_per_capita": "latest_gdp_per_capita"}))
    profile = profile.merge(last_gdp, on="iso_code", how="left").merge(
        countries[["iso_code", "region", "income_level"]], on="iso_code", how="left")
    profile.to_parquet(f"{GOLD}/country_profile.parquet", index=False)
    return len(wide)


def row_counts(conn):
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM fact_energy_gdp")
    fact = cur.fetchone()[0]
    qr = pd.read_csv(f"{SILVER}/quality_report.csv")
    rows = [
        ("source_owid_csv", len(pd.read_csv(f"{BRONZE}/owid_energy_raw.csv"))),
        ("bronze_wb_gdp_json", len(json.load(open(f"{BRONZE}/wb_gdp_raw.json"))[1])),
        ("silver_energy_clean", len(pd.read_parquet(f"{SILVER}/energy_clean.parquet"))),
        ("silver_gdp_clean", len(pd.read_parquet(f"{SILVER}/gdp_clean.parquet"))),
        ("quarantine_total", len(pd.read_parquet(f"{SILVER}/quarantine.parquet"))),
        ("warehouse_fact_energy_gdp", fact),
    ]
    rows += [(f"quarantine_{r.dataset}_{r.rule}", int(r.failed_rows)) for r in qr.itertuples() if r.dataset != "join"]
    os.makedirs("logs", exist_ok=True)
    pd.DataFrame(rows, columns=["stage", "rows"]).to_csv("logs/row_counts.csv", index=False)
    return fact


def incremental_test(conn, cut_year=2023):
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM fact_energy_gdp")
    total = cur.fetchone()[0]
    cur.execute("DELETE FROM fact_energy_gdp WHERE year > %s", (cut_year,))
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM fact_energy_gdp")
    after_delete = cur.fetchone()[0]
    wm = read_watermark()
    wm["fact_year"] = cut_year
    write_watermark(wm)
    loaded = load_dw(conn, full=False)
    cur.execute("SELECT COUNT(*) FROM fact_energy_gdp")
    after_reload = cur.fetchone()[0]
    print(pd.DataFrame([
        ("rows before test", total), ("rows after deleting year > %d" % cut_year, after_delete),
        ("rows loaded incrementally", loaded), ("rows after reload", after_reload)],
        columns=["step", "rows"]).to_string(index=False))
    print("Incremental test:", loaded == total - after_delete and after_reload == total)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-ingest", action="store_true")
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--incremental-test", action="store_true")
    args = ap.parse_args()

    admin = psycopg2.connect(**{**dw.DB, "database": "postgres"})
    admin.autocommit = True
    acur = admin.cursor()
    acur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dw.DB["database"],))
    if not acur.fetchone():
        acur.execute(f'CREATE DATABASE "{dw.DB["database"]}"')
    admin.close()
    conn = psycopg2.connect(**dw.DB)

    if args.incremental_test:
        incremental_test(conn)
        conn.close()
        return

    if not args.skip_ingest:
        run_task("ingest_owid_csv", ingest_owid_csv)
        run_task("ingest_wb_api", ingest_wb_api)
    run_task("silver_quality", silver_quality)
    full = args.full or "fact_year" not in read_watermark()
    run_task("load_dw", lambda: load_dw(conn, full))
    run_task("build_gold", build_gold)
    run_task("row_counts", lambda: row_counts(conn))

    os.makedirs("logs", exist_ok=True)
    log_df = pd.DataFrame(logs)
    log_df.to_csv(LOG, mode="a", header=not os.path.exists(LOG), index=False)
    print(log_df.to_string(index=False))
    conn.close()


if __name__ == "__main__":
    main()
