-- Q1: Top 10 countries by average renewable share (2000+)
SELECT c.country_name, ROUND(AVG(f.renewables_share_energy)::numeric, 2) AS avg_renewables
FROM fact_energy_gdp f
JOIN dim_country c USING (iso_code)
WHERE f.year >= 2000 AND f.renewables_share_energy IS NOT NULL
GROUP BY c.country_name
HAVING COUNT(*) >= 10
ORDER BY avg_renewables DESC
LIMIT 10;

-- Q2: Average renewable share by income level (2000-2023)
SELECT c.income_level, ROUND(AVG(f.renewables_share_energy)::numeric, 2) AS avg_renewables
FROM fact_energy_gdp f
JOIN dim_country c USING (iso_code)
WHERE f.year BETWEEN 2000 AND 2023
  AND f.renewables_share_energy IS NOT NULL
  AND c.income_level IS NOT NULL
GROUP BY c.income_level
ORDER BY avg_renewables DESC;

-- Q3: Renewable share trend by year (2000-2023)
SELECT year, ROUND(AVG(renewables_share_energy)::numeric, 2) AS avg_renewables
FROM fact_energy_gdp
WHERE year BETWEEN 2000 AND 2023 AND renewables_share_energy IS NOT NULL
GROUP BY year
ORDER BY year;

-- Q4: Top 10 greenhouse gas emitters per capita in 2022
SELECT c.country_name,
       ROUND((f.greenhouse_gas_emissions * 1e6 / f.population)::numeric, 2) AS tonnes_per_capita
FROM fact_energy_gdp f
JOIN dim_country c USING (iso_code)
WHERE f.year = 2022 AND f.population > 1e6 AND f.greenhouse_gas_emissions IS NOT NULL
ORDER BY tonnes_per_capita DESC
LIMIT 10;

-- Q5: Top 10 countries by average GDP per capita
SELECT c.country_name, ROUND(AVG(f.gdp_per_capita)::numeric, 2) AS avg_gdp
FROM fact_energy_gdp f
JOIN dim_country c USING (iso_code)
WHERE f.gdp_per_capita IS NOT NULL
GROUP BY c.country_name
ORDER BY avg_gdp DESC
LIMIT 10;
