with raw_players as (
    select * from {{ source('bronze', 'players') }}
),
matches_teams_by_league as (
    select
        cast(league_id as bigint) as league_id,
        {{ normalize_hebrew_club_name('team_name') }} as norm_name,
        min(cast(team_id as bigint)) as team_id
    from (
        select league_id, home_team_id as team_id, home_team_name as team_name
        from {{ source('bronze', 'matches') }}
        where home_team_id is not null and home_team_name is not null
        union all
        select league_id, away_team_id as team_id, away_team_name as team_name
        from {{ source('bronze', 'matches') }}
        where away_team_id is not null and away_team_name is not null
    ) all_match_teams
    group by 1, 2
),
matches_teams_fallback as (
    select
        norm_name,
        min(team_id) as team_id
    from matches_teams_by_league
    group by 1
),
appearances_names as (
    select distinct player_id, player_name
    from {{ source('bronze', 'appearances') }}
    where player_name is not null
    qualify row_number() over (partition by player_id order by match_id desc) = 1
),
enriched_players as (
    select
        cast(p.player_id as bigint) as player_id,
        coalesce(cast(p.full_name as varchar), an.player_name, 'שחקן ' || cast(p.player_id as varchar)) as full_name,
        cast(p.birth_date as date) as birth_date,
        coalesce(cast(p.nationality as varchar), 'ישראל') as nationality,
        coalesce(cast(p.current_team_id as bigint), mtl.team_id, mtf.team_id) as current_team_id,
        cast(p.current_team_name as varchar) as current_team_name,
        {{ normalize_hebrew_club_name('p.current_team_name') }} as current_team_name_normalized,
        cast(p.current_league_id as bigint) as current_league_id,
        cast(p.current_league_name as varchar) as current_league_name,
        cast(p.scraped_at as timestamp) as scraped_at
    from raw_players p
    left join appearances_names an
        on p.player_id = an.player_id
    left join matches_teams_by_league mtl
        on cast(p.current_league_id as bigint) = mtl.league_id
        and {{ normalize_hebrew_club_name('p.current_team_name') }} = mtl.norm_name
    left join matches_teams_fallback mtf
        on {{ normalize_hebrew_club_name('p.current_team_name') }} = mtf.norm_name
    where p.player_id is not null
    qualify row_number() over (
        partition by p.player_id
        order by p.scraped_at desc, coalesce(cast(p.current_team_id as bigint), mtl.team_id, mtf.team_id) asc
    ) = 1
),
appearances_players as (
    select
        cast(a.player_id as bigint) as player_id,
        coalesce(cast(a.player_name as varchar), 'שחקן ' || cast(a.player_id as varchar)) as full_name,
        cast(null as date) as birth_date,
        'ישראל' as nationality,
        coalesce(mtl.team_id, mtf.team_id) as current_team_id,
        cast(a.team_name as varchar) as current_team_name,
        {{ normalize_hebrew_club_name('a.team_name') }} as current_team_name_normalized,
        cast(a.league_id as bigint) as current_league_id,
        cast(null as varchar) as current_league_name,
        current_timestamp as scraped_at
    from {{ source('bronze', 'appearances') }} a
    left join matches_teams_by_league mtl
        on cast(a.league_id as bigint) = mtl.league_id
        and {{ normalize_hebrew_club_name('a.team_name') }} = mtl.norm_name
    left join matches_teams_fallback mtf
        on {{ normalize_hebrew_club_name('a.team_name') }} = mtf.norm_name
    where a.player_id is not null
      and a.player_id not in (select player_id from enriched_players)
    qualify row_number() over (
        partition by a.player_id
        order by a.match_id desc, coalesce(mtl.team_id, mtf.team_id) asc
    ) = 1
)
select * from enriched_players
union all
select * from appearances_players
