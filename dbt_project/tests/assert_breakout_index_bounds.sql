-- Singular data quality test:
-- Ensure composite breakout_index stays strictly within [0, 100].

select
    prospect_key,
    player_id,
    breakout_index
from {{ ref('mart_breakout_prospects') }}
where breakout_index < 0 or breakout_index > 100 or breakout_index is null
