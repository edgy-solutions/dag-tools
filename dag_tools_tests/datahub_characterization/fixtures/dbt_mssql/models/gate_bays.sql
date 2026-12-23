select g.gate, g.bay, b.cranes
from {{ source('dlt_yard', 'yard___gate_logs') }} g
left join {{ ref('bay_lifts') }} b on b.bay = g.bay
