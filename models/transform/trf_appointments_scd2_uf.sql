with base as (

    select * except (appointments_sk)
    from {{ ref('trf_appointments_scd2') }}

),

dates as (

    SELECT day
    FROM UNNEST((
    SELECT GENERATE_DATE_ARRAY(MIN(valid_from), MAX(valid_from))
    FROM base
    )) AS day

)

select base.*, dates.day as reference_date
from base
    join dates on dates.day between base.valid_from and base.valid_to