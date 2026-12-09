{{
    config(
        materialized = 'table'
    )
}}

with base as (

    select
        *,
        cast(date(updated_at) as date) as reference_date
    from {{ source("ljm_source", "appointments") }}

),

last_version_per_day as (

    select *
    from base
    qualify row_number() over (partition by id, reference_date order by updated_at desc) = 1

),

doctors_latest as (

    select
        doctor_id,
        email as rls_doctor_email
    from {{ source("ljm_source", "doctors") }}
    qualify row_number() over (partition by doctor_id order by updated_at desc) = 1

),

version_bounds as (

    select
        a.id,
        a.client_id,
        a.doctor_id,
        d.rls_doctor_email,
        a.appointment_reason,
        a.status,
        a.appointment_date,
        a.created_at,
        a.reference_date,
        a.reference_date as valid_from,
        lead(a.reference_date) over (partition by a.id order by a.reference_date) - 1 as valid_to
    from last_version_per_day a
    left join doctors_latest d
        on a.doctor_id = d.doctor_id

)

select
    md5(cast(id as string) || cast(reference_date as string)) as appointments_sk,
    id,
    client_id,
    doctor_id,
    rls_doctor_email,
    appointment_reason,
    status,
    appointment_date,
    created_at,
    valid_from,
    valid_to,
    case when valid_to is null then true else false end as is_active
from version_bounds