-- Dashboard view: one row per country and year, real current countries only
-- (no aggregates such as World/regions, no historical entities such as Sudan (former)).
-- Carbon is NULL where GFN publishes no land-type breakdown: 2024-2025 estimates and
-- some countries in every year (see has_breakdown). Portable SQL: DuckDB and Snowflake.
CREATE OR REPLACE VIEW core.vw_carbon_by_country_year AS
SELECT
    c.country_code,
    c.iso_a2,
    c.country_name,
    f.year,
    MAX(CASE WHEN f.record = 'Population'   THEN f.value  END) AS population,
    MAX(CASE WHEN f.record = 'EFConsTotGHA' THEN f.value  END) AS footprint_total_gha,
    MAX(CASE WHEN f.record = 'EFConsPerCap' THEN f.value  END) AS footprint_per_capita_gha,
    MAX(CASE WHEN f.record = 'EFConsTotGHA' THEN f.carbon END) AS carbon_total_gha,
    MAX(CASE WHEN f.record = 'EFConsPerCap' THEN f.carbon END) AS carbon_per_capita_gha,
    MAX(CASE WHEN f.record = 'EFConsTotGHA' THEN f.carbon / NULLIF(f.value, 0) END)
        AS carbon_share_of_footprint,
    MAX(CASE WHEN f.record = 'EFConsTotGHA'
             THEN CASE WHEN f.has_breakdown THEN 1 ELSE 0 END END) = 1 AS has_breakdown,
    MAX(CASE WHEN f.record = 'EFConsTotGHA' THEN f.score END) AS data_quality_score,
    MAX(f._updated_at) AS _updated_at
FROM core.fct_footprint f
JOIN core.dim_country c
    ON c.country_code = f.country_code
WHERE NOT c.is_aggregate
  AND NOT c.is_historical
GROUP BY c.country_code, c.iso_a2, c.country_name, f.year
