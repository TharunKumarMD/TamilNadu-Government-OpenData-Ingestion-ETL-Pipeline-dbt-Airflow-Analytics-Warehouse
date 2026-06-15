{{
  config(
    materialized = 'table',
    description = 'Fact table: crop production per district-year-season-crop. Grain: district + crop_year + season + crop_name.'
  )
}}

with crop as (
    select * from {{ ref('stg_crop_yield') }}
    where not is_outlier_yield
),

districts as (
    select district_sk, district_name from {{ ref('dim_district') }}
),

joined as (
    select
        {{ dbt_utils.generate_surrogate_key(['c.district_name','c.crop_year','c.season','c.crop_name']) }}
                                                        as crop_yield_sk,
        d.district_sk,
        c.district_name,
        c.crop_year,
        c.season,
        c.crop_name,
        c.crop_category,
        c.area_hectares,
        c.production_tonnes,
        c.yield_kg_per_hectare,

        -- District rank within crop-season-year (for leaderboard queries)
        rank() over (
            partition by c.crop_name, c.season, c.crop_year
            order by c.yield_kg_per_hectare desc nulls last
        )                                               as district_yield_rank,

        -- Year-over-year yield change
        c.yield_kg_per_hectare - lag(c.yield_kg_per_hectare) over (
            partition by c.district_name, c.crop_name, c.season
            order by c.crop_year
        )                                               as yoy_yield_change_kg,

        c._loaded_at

    from crop c
    left join districts d using (district_name)
)

select * from joined
