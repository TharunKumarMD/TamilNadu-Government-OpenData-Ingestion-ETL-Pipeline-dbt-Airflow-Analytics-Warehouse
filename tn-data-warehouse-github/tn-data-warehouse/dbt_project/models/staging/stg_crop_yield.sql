{{
  config(
    materialized = 'view',
    description = 'Cleaned crop production records. One row per district-year-season-crop.'
  )
}}

with source as (
    select * from {{ source('raw', 'crop_yield_raw') }}
),

cleaned as (
    select
        trim(district_name)                                 as district_name,
        crop_year::integer                                  as crop_year,
        initcap(trim(season))                               as season,
        initcap(trim(crop_name))                            as crop_name,
        lower(trim(crop_category))                          as crop_category,

        round(area_hectares::numeric, 2)                    as area_hectares,
        round(production_tonnes::numeric, 2)                as production_tonnes,
        round(yield_kg_per_hectare::numeric, 2)             as yield_kg_per_hectare,

        -- Flag records with suspiciously high yield (possible data entry errors)
        case when yield_kg_per_hectare > 50000 then true else false end
                                                            as is_outlier_yield,

        _loaded_at,
        _run_id

    from source
    where
        crop_year >= {{ var('min_year') }}
        and district_name is not null
        and crop_name is not null
        and area_hectares > 0
)

select * from cleaned
