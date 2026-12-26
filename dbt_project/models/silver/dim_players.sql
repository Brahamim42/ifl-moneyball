{{ config(materialized='table') }}

-- SCD Type 1 + Type 2 hybrid dimension:
-- Club/league validity history comes from snap_players_scd2 (dbt_valid_to is null),
-- while latest biographical attributes (birth_date, clean full_name, nationality)
-- are overlaid from stg_players & stg_appearances so late-enriched DOBs always backfill.
with current_players as (
    select * from {{ ref('snap_players_scd2') }}
    where dbt_valid_to is null
),
latest_bio as (
    select
        player_id,
        birth_date,
        full_name,
        nationality,
        current_team_id
    from {{ ref('stg_players') }}
),
clean_appearance_names as (
    select
        player_id,
        player_name
    from {{ ref('stg_appearances') }}
    where player_name is not null
      and player_name not like '%*%'
      and trim(player_name) != ''
    qualify row_number() over (partition by player_id order by match_id desc) = 1
),
players_with_bio as (
    select
        cp.player_id,
        coalesce(
            nullif(case when lb.full_name like '%*%' then null else trim(cast(lb.full_name as varchar)) end, ''),
            nullif(case when cp.full_name like '%*%' then null else trim(cast(cp.full_name as varchar)) end, ''),
            nullif(trim(cast(can.player_name as varchar)), ''),
            'Protected Player #' || cast(cp.player_id as varchar)
        ) as full_name,
        cast(coalesce(lb.birth_date, cp.birth_date) as date) as birth_date,
        cast(coalesce(lb.nationality, cp.nationality) as varchar) as nationality,
        cast(coalesce(lb.current_team_id, cp.current_team_id) as bigint) as current_team_id,
        cast(cp.current_league_id as bigint) as current_league_id,
        cast(cp.dbt_valid_from as timestamp) as dbt_valid_from,
        cast(cp.dbt_valid_to as timestamp) as dbt_valid_to
    from current_players cp
    left join latest_bio lb
        on cp.player_id = lb.player_id
    left join clean_appearance_names can
        on cp.player_id = can.player_id
),
players_with_age as (
    select
        player_id,
        full_name,
        birth_date,
        cast(date_part('year', birth_date) as integer) as birth_year,
        case
            when birth_date is not null
            then cast(
                date_diff('year', birth_date, current_date)
                - case
                    when (month(current_date) < month(birth_date))
                         or (month(current_date) = month(birth_date) and day(current_date) < day(birth_date))
                    then 1
                    else 0
                  end
            as integer)
            else null
        end as age,
        nationality,
        current_team_id,
        current_league_id,
        dbt_valid_from,
        dbt_valid_to
    from players_with_bio
)
select
    cast(player_id as bigint) as player_id,
    full_name,
    birth_date,
    birth_year,
    age,
    nationality,
    current_team_id,
    current_league_id,
    case
        when age is not null and age <= 21
        then true
        else false
    end as is_u21,
    case
        when age is not null and age <= 23
        then true
        else false
    end as is_u23,
    dbt_valid_from,
    dbt_valid_to,
    true as is_current
from players_with_age
