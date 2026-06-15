{{
  config(
    materialized = 'table',
    description = 'District dimension with geography and population data.'
  )
}}

/*
  Static district reference including census population and geographic region.
  Tamil Nadu has 38 districts as of 2022.
*/

with districts as (
    select * from {{ ref('dim_district_seed') }}
),

enriched as (
    select
        {{ dbt_utils.generate_surrogate_key(['district_name']) }}
                                        as district_sk,
        district_name,
        district_code,
        region,                         -- North / South / Central / West / East
        headquarters,
        area_sq_km,
        population_2011,
        population_density_per_sq_km,
        literacy_rate_pct,
        -- Derived tier by population
        case
            when population_2011 > 3000000 then 'Tier-1'
            when population_2011 > 1500000 then 'Tier-2'
            else 'Tier-3'
        end                             as population_tier,
        current_timestamp               as dbt_updated_at
    from districts
)

select * from enriched
