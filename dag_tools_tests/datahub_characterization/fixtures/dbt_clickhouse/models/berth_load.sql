select c.berth, count(*) as crates, sum(c.weight_kg) as weight_kg
from {{ source('dlt_landing', 'landing___crates') }} c
group by c.berth
