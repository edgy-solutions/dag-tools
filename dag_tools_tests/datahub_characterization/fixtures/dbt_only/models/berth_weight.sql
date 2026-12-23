select b.berth, b.crew, sum(c.weight_kg) as weight_kg
from {{ ref('crates') }} c
join {{ ref('berths') }} b on b.berth = c.berth
group by b.berth, b.crew
