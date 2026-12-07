select *
from {{ source("ljm_source", "appointments") }}
qualify row_number() over (partition by id order by updated_at desc) = 1