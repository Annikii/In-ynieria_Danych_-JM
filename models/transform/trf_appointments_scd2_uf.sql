{{
    config(
        materialized = 'table'
    )
}}

with base as (

    select * except (appointments_sk)
    from {{ ref('trf_appointments_scd2') }}

),

dates as (

    select day
    from unnest((
        select generate_date_array(min(valid_from), max(valid_from))
        from base
    )) as day

)

select
    base.*,
    dates.day as reference_date
from base
join dates
    on dates.day between base.valid_from and coalesce(base.valid_to, date '9999-12-31')