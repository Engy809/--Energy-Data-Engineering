import json, os
import pandas as pd

BRONZE, SILVER = "lake/bronze", "lake/silver"
os.makedirs(SILVER, exist_ok=True)
YEAR_MIN, YEAR_MAX = 1900, 2026
report = []

def add(dataset, rule, desc, mask, total):
    report.append({"dataset": dataset, "rule": rule, "description": desc,
                   "total_rows": total, "failed_rows": int(mask.sum()),
                   "status": "PASS" if mask.sum() == 0 else "FAIL"})
    return mask

def apply_rules(df, dataset, rules):
    """rules: list of (rule_id, description, fail_mask). Returns clean, quarantine."""
    total = len(df)
    df = df.copy(); df["failed_rules"] = ""
    for rid, desc, mask in rules:
        mask = add(dataset, rid, desc, mask, total)
        df.loc[mask, "failed_rules"] += rid + ";"
    bad = df["failed_rules"] != ""
    q = df[bad].copy(); q["failed_rules"] = q["failed_rules"].str.rstrip(";"); q.insert(0, "source", dataset)
    return df[~bad].drop(columns="failed_rules"), q

# ================= ENERGY (OWID) =================
KEEP = ["country","iso_code","year","population","gdp","renewables_share_energy",
        "renewables_consumption","fossil_fuel_consumption","greenhouse_gas_emissions"]
NUM = KEEP[3:]
e = pd.read_csv(f"{BRONZE}/owid_energy_raw.csv", usecols=KEEP)[KEEP]
n_raw = len(e)
e["country"] = e["country"].astype("string").str.strip()
e["iso_code"] = e["iso_code"].astype("string").str.strip().str.upper()
e["year"] = pd.to_numeric(e["year"], errors="coerce").astype("Int64")
for c in NUM:
    e[c] = pd.to_numeric(e[c], errors="coerce")          # missing stays NaN (rows kept)

# exact duplicate country-year: keep first, quarantine the rest
dup = e.duplicated(["country","year"], keep="first")
rules = [
 ("Q1","country is not NULL", e["country"].isna() | (e["country"] == "")),
 ("Q2","iso_code not NULL and exactly 3 letters (aggregates have no ISO)",
        ~e["iso_code"].fillna("").str.fullmatch(r"[A-Z]{3}")),
 ("Q3",f"year in [{YEAR_MIN},{YEAR_MAX}]", e["year"].isna() | (e["year"] < YEAR_MIN) | (e["year"] > YEAR_MAX)),
 ("Q4","country+year unique", dup),
 ("Q5","renewables_share_energy between 0 and 100", (e["renewables_share_energy"] < 0) | (e["renewables_share_energy"] > 100)),
 ("Q6","population/consumption/emissions >= 0",
        (e[["population","renewables_consumption","fossil_fuel_consumption","greenhouse_gas_emissions"]] < 0).any(axis=1)),
]
energy_clean, q_energy = apply_rules(e, "energy", rules)
energy_clean["year"] = energy_clean["year"].astype("int64")

# ================= GDP (World Bank) =================
cj = json.load(open(f"{BRONZE}/wb_countries_raw.json"))[1]
ctry = pd.DataFrame([{"iso_code": x["id"], "wb_country_name": x["name"], "region": x["region"]["value"].strip(),
                      "income_level": x["incomeLevel"]["value"], "is_aggregate": x["region"]["value"] == "Aggregates"} for x in cj])
gj = json.load(open(f"{BRONZE}/wb_gdp_raw.json"))[1]
g = pd.DataFrame([{"country": r["country"]["value"], "iso_code": r["countryiso3code"], "year": r["date"],
                   "gdp_per_capita": r["value"]} for r in gj])
g["iso_code"] = g["iso_code"].astype("string").str.strip().str.upper()
g["year"] = pd.to_numeric(g["year"], errors="coerce").astype("Int64")
g["gdp_per_capita"] = pd.to_numeric(g["gdp_per_capita"], errors="coerce")
g = g.merge(ctry, on="iso_code", how="left")
grules = [
 ("G1","country is not NULL", g["country"].isna()),
 ("G2","iso_code exactly 3 letters", ~g["iso_code"].fillna("").str.fullmatch(r"[A-Z]{3}")),
 ("G3","iso_code is a real country, not a WB aggregate (region != Aggregates)",
       g["is_aggregate"].fillna(True) .astype(bool) & g["iso_code"].fillna("").str.fullmatch(r"[A-Z]{3}")),
 ("G4","year in [2000,2023]", g["year"].isna() | (g["year"] < 2000) | (g["year"] > 2023)),
 ("G5","iso_code+year unique", g["iso_code"].fillna("").str.fullmatch(r"[A-Z]{3}") & g.duplicated(["iso_code","year"], keep="first")),
 ("G6","gdp_per_capita >= 0 (NULL allowed)", g["gdp_per_capita"] < 0),
]
gdp_clean, q_gdp = apply_rules(g, "gdp", grules)
gdp_clean = gdp_clean.drop(columns="is_aggregate")
gdp_clean["year"] = gdp_clean["year"].astype("int64")

# ================= JOIN CHECK =================
e_iso, g_iso = set(energy_clean.iso_code), set(gdp_clean.iso_code)
join_ok = len(e_iso & g_iso)
report.append({"dataset":"join","rule":"J1","description":"ISO codes in energy that also exist in gdp",
               "total_rows":len(e_iso),"failed_rows":len(e_iso-g_iso),"status":"INFO (failed_rows = unmatched ISO)"})
report.append({"dataset":"join","rule":"J2","description":"ISO codes in gdp that also exist in energy",
               "total_rows":len(g_iso),"failed_rows":len(g_iso-e_iso),"status":"INFO (failed_rows = unmatched ISO)"})

# ================= SAVE =================
quarantine = pd.concat([q_energy, q_gdp.drop(columns="is_aggregate")], ignore_index=True)
energy_clean.to_parquet(f"{SILVER}/energy_clean.parquet", index=False)
gdp_clean.to_parquet(f"{SILVER}/gdp_clean.parquet", index=False)
quarantine.to_parquet(f"{SILVER}/quarantine.parquet", index=False)
pd.DataFrame(report).to_csv(f"{SILVER}/quality_report.csv", index=False)
print(pd.DataFrame(report).to_string(index=False))
print("energy raw/clean/quarantine:", n_raw, len(energy_clean), len(q_energy))
print("gdp raw/clean/quarantine:", len(g), len(gdp_clean), len(q_gdp))
print("shared ISO:", join_ok, "| energy-only:", sorted(e_iso-g_iso)[:15], "| gdp-only:", sorted(g_iso-e_iso)[:15])
