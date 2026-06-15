{{
  config(
    materialized = 'table',
    description = 'Mart: annual district-level summary aggregating rainfall, crop yield, and electricity. One row per district per year.'
  )
}}

/*
  This is the primary analytical mart. Joins rainfall, crop, and electricity
  facts at district-year grain to produce the composite agri-stress score.

  Agri-stress score: 0–100
    - High rainfall deficit  → pushes score up
    - Low crop yield         → pushes score up
    - Low score = healthy district
*/

with rainfall_annual as (
    select
        district_name,
        year,
        round(sum(rainfall_mm), 2)                          as annual_rainfall_mm,
        round(avg(rainfall_5yr_avg_mm), 2)                  as avg_5yr_rainfall_mm,
        count(*) filter (where is_deficit_month)            as deficit_months_count,
        round(avg(rainfall_deviation_mm), 2)                as avg_rainfall_deviation_mm
    from {{ ref('fact_rainfall') }}
    group by district_name, year
),

crop_annual as (
    select
        district_name,
        crop_year                                           as year,
        round(sum(area_hectares), 2)                        as total_area_hectares,
        round(sum(production_tonnes), 2)                    as total_production_tonnes,
        round(avg(yield_kg_per_hectare), 2)                 as avg_yield_kg_per_hectare,
        count(distinct crop_name)                           as crop_diversity_count,
        -- Weighted yield (area-weighted average)
        round(
            sum(yield_kg_per_hectare * area_hectares) / nullif(sum(area_hectares), 0),
        2)                                                  as area_weighted_yield
    from {{ ref('fact_crop_yield') }}
    group by district_name, crop_year
),

electricity_annual as (
    select
        district_name,
        fy_start_year                                       as year,
        round(sum(consumption_mu), 4)                       as total_consumption_mu,
        round(avg(kwh_per_capita), 4)                       as avg_kwh_per_capita,
        round(
            sum(consumption_mu) filter (where consumer_category = 'Agricultural')
            / nullif(sum(consumption_mu), 0) * 100
        , 2)                                                as agricultural_pct_of_total
    from {{ ref('fact_electricity') }}
    group by district_name, fy_start_year
),

districts as (
    select district_sk, district_name, region, population_tier, population_2011
    from {{ ref('dim_district') }}
),

combined as (
    select
        d.district_sk,
        coalesce(r.district_name, c.district_name, e.district_name)
                                                            as district_name,
        coalesce(r.year, c.year, e.year)                    as year,
        d.region,
        d.population_tier,
        d.population_2011,

        -- Rainfall
        r.annual_rainfall_mm,
        r.avg_5yr_rainfall_mm,
        r.deficit_months_count,

        -- Crop
        c.total_area_hectares,
        c.total_production_tonnes,
        c.avg_yield_kg_per_hectare,
        c.crop_diversity_count,
        c.area_weighted_yield,

        -- Electricity
        e.total_consumption_mu,
        e.avg_kwh_per_capita,
        e.agricultural_pct_of_total,

        -- Composite agri-stress score (0 = healthy, 100 = critical)
        round(
            least(100,
                -- Rainfall deficit component (0-50 pts)
                greatest(0,
                    (1 - coalesce(r.annual_rainfall_mm, r.avg_5yr_rainfall_mm)
                           / nullif(r.avg_5yr_rainfall_mm, 0)
                    ) * 50
                )
                -- Yield component (0-50 pts): relative to state avg
                + greatest(0,
                    (1 - coalesce(c.area_weighted_yield, 0)
                           / nullif(
                               avg(c.area_weighted_yield) over (partition by coalesce(r.year, c.year)),
                             0)
                    ) * 50
                )
            )
        , 1)                                                as agri_stress_score,

        current_timestamp                                   as dbt_updated_at

    from districts d
    full outer join rainfall_annual r using (district_name)
    full outer join crop_annual c
        on r.district_name = c.district_name and r.year = c.year
    full outer join electricity_annual e
        on r.district_name = e.district_name and r.year = e.year
)

select * from combined
where district_name is not null
order by district_name, year
