select g.pass_id, g.crate_id, c.CrateCode, c.weight_kg
from {{ source('yard_raw', 'gate_passes') }} g
join {{ ref('crates') }} c on c.crate_id = g.crate_id
