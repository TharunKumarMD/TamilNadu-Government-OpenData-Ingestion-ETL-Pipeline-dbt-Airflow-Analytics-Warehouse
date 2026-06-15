{{
  config(
    materialized = 'view',
    description = 'Cleaned and standardised rainfall records. One row per district-year-month.'
  )
}}

with source as (
    select * from {{ source('raw', 'rainfall_raw') }}
),

cleaned as (
    select
        -- Natural key
        trim(district_name)                         as district_name,
        year::integer                               as year,
        initcap(month)                              as month,
        month_number::integer                       as month_number,

        -- Measure
        round(rainfall_mm::numeric, 2)              as rainfall_mm,

        -- Derived
        case
            when month_number between 6 and 9 then 'Southwest Monsoon'
            when month_number between 10 and 12 then 'Northeast Monsoon'
            when month_number in (1, 2) then 'Winter'
            else 'Summer'
        end                                         as rainfall_season,

        -- Metadata
        _loaded_at,
        _run_id

    from source
    where
        year >= {{ var('min_year') }}
        and rainfall_mm >= 0
        and rainfall_mm <= {{ var('max_rainfall_mm') }}
        and district_name is not null
)

select * from cleaned
