{{
  config(
    materialized = 'table',
    description = 'Fact table: monthly electricity consumption by district and consumer category.'
  )
}}

with elec as (
    select * from {{ ref('stg_electricity') }}
),

districts as (
    select district_sk, district_name, population_2011 from {{ ref('dim_district') }}
),

joined as (
    select
        {{ dbt_utils.generate_surrogate_key(['e.district_name','e.financial_year','e.month','e.consumer_category']) }}
                                                            as electricity_sk,
        d.district_sk,
        e.district_name,
        e.financial_year,
        e.fy_start_year,
        e.month,
        e.month_fy_order,
        e.consumer_category,
        e.consumption_mu,
        e.consumption_kwh,
        e.consumer_count,

        -- Per capita consumption (kWh / population)
        case
            when d.population_2011 > 0
            then round(e.consumption_kwh::numeric / d.population_2011, 4)
            else null
        end                                                 as kwh_per_capita,

        -- Month-over-month change within category
        e.consumption_mu - lag(e.consumption_mu) over (
            partition by e.district_name, e.consumer_category
            order by e.fy_start_year, e.month_fy_order
        )                                                   as mom_change_mu,

        e._loaded_at

    from elec e
    left join districts d using (district_name)
)

select * from joined
