CREATE TABLE IF NOT EXISTS dim_country (
    iso_code VARCHAR(3) PRIMARY KEY,
    country_name TEXT NOT NULL,
    region TEXT,
    income_level TEXT
);

CREATE TABLE IF NOT EXISTS dim_year (
    year INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS fact_energy_gdp (
    iso_code VARCHAR(3) REFERENCES dim_country(iso_code),
    year INTEGER REFERENCES dim_year(year),
    population DOUBLE PRECISION,
    gdp_total DOUBLE PRECISION,
    gdp_per_capita DOUBLE PRECISION,
    renewables_share_energy DOUBLE PRECISION,
    renewables_consumption DOUBLE PRECISION,
    fossil_fuel_consumption DOUBLE PRECISION,
    greenhouse_gas_emissions DOUBLE PRECISION,
    PRIMARY KEY (iso_code, year)
);
