select c.bay, count(*) as cranes, sum(c.lift_tonnes) as lift_tonnes
from {{ source('dlt_yard', 'yard___cranes') }} c
group by c.bay
