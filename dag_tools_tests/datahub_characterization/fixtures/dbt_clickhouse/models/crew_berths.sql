select s.crew, s.berth, b.crates
from {{ source('dlt_landing', 'landing___dock_shifts') }} s
left join {{ ref('berth_load') }} b on b.berth = s.berth
