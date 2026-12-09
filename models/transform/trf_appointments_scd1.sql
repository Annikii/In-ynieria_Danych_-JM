{{
    config(
        materialized = 'table'
    )
}}

with appointments_scd1 as (

    select *
    from {{ source("ljm_source", "appointments") }}
    qualify row_number() over (partition by id order by updated_at desc) = 1

),

doctors_latest as (

    select
        doctor_id,
        email as rls_doctor_email
    from {{ source("ljm_source", "doctors") }}
    qualify row_number() over (partition by doctor_id order by updated_at desc) = 1

)

select
    a.*,
    d.rls_doctor_email
from appointments_scd1 a
left join doctors_latest d
    on a.doctor_id = d.doctor_id