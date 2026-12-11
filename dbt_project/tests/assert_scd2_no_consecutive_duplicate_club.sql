-- Singular data quality test:
-- Ensure no player has consecutive SCD Type 2 rows for the exact same club & league
-- (catches non-deterministic team_id flip-flops across dbt builds).

with ordered as (
    select
        player_id,
        coalesce(current_team_name_normalized, current_team_name, '') as club_key,
        coalesce(cast(current_league_id as varchar), '') as league_key,
        dbt_valid_from,
        lag(coalesce(current_team_name_normalized, current_team_name, '')) over (
            partition by player_id order by dbt_valid_from
        ) as prev_club_key,
        lag(coalesce(cast(current_league_id as varchar), '')) over (
            partition by player_id order by dbt_valid_from
        ) as prev_league_key
    from {{ ref('snap_players_scd2') }}
)
select *
from ordered
where prev_club_key is not null
  and club_key = prev_club_key
  and league_key = prev_league_key
