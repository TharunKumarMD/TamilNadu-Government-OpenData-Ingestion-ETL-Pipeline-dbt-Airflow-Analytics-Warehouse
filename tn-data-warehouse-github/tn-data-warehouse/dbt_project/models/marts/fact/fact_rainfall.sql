{{
  config(
    materialized = 'table',
    description = 'Fact table: monthly rainfall per district. Grain: district + year + month.'
  )
}}

with rainfall as (
    select * from {{ ref('stg_rainfall') }}
),

districts as (
    select district_sk, district_name from {{ ref('dim_district') }}
),

joined as (
    select
        {{ dbt_utils.generate_surrogate_key(['r.district_name', 'r.year', 'r.month']) }}
                                                    as rainfall_sk,
        d.district_sk,
        r.district_name,
        r.year,
        r.month,
        r.month_number,
        r.rainfall_mm,
        r.rainfall_season,

        -- Rolling window averages (computed inline for portability)
        avg(r.rainfall_mm) over (
            partition by r.district_name, r.month_number
            order by r.year
            rows between 4 preceding and current row
        )                                           as rainfall_5yr_avg_mm,

        r.rainfall_mm - avg(r.rainfall_mm) over (
            partition by r.district_name, r.month_number
            order by r.year
            rows between 4 preceding and current row
        )                                           as rainfall_deviation_mm,

        -- Is this month a deficit? (below 80% of 5yr avg)
        case
            when r.rainfall_mm < 0.8 * avg(r.rainfall_mm) over (
                partition by r.district_name, r.month_number
                order by r.year
                rows between 4 preceding and current row
            ) then true else false
        end                                         as is_deficit_month,

        r._loaded_at

    from rainfall r
    left join districts d using (district_name)
)

select * from joined
