{{
  config(
    materialized = 'view',
    description = 'Cleaned electricity consumption records. One row per district-year-month-category.'
  )
}}

with source as (
    select * from {{ source('raw', 'electricity_raw') }}
),

cleaned as (
    select
        trim(district_name)                             as district_name,
        trim(financial_year)                            as financial_year,

        -- Extract start year of financial year (e.g. "2022-23" → 2022)
        left(trim(financial_year), 4)::integer          as fy_start_year,

        initcap(trim(month))                            as month,
        month_fy_order::integer                         as month_fy_order,
        initcap(trim(consumer_category))                as consumer_category,

        round(consumption_mu::numeric, 4)               as consumption_mu,
        -- Convert MU to kWh for readability (1 MU = 1,000,000 kWh)
        round((consumption_mu * 1000000)::numeric, 0)   as consumption_kwh,

        consumer_count::bigint                          as consumer_count,

        _loaded_at,
        _run_id

    from source
    where
        district_name is not null
        and financial_year is not null
        and consumption_mu > 0
)

select * from cleaned
