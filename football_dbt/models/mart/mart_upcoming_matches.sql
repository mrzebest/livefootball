{{ config(materialized='view') }}

with m as (
  select
    match_id,
    mode,
    source,
    ingested_at,
    version_ts,
    competition_id,
    competition_code,
    competition_name,
    season_id,
    matchday,
    stage,
    status,
    match_utc_ts,
    match_utc_date,
    home_team_id,
    away_team_id
  from {{ ref('stg_match_events') }}
),

home as (
  select team_id, team_name, team_tla, team_crest
  from {{ ref('dim_team') }}
),

away as (
  select team_id, team_name, team_tla, team_crest
  from {{ ref('dim_team') }}
)

select
  m.match_id,
  m.competition_id,
  m.competition_code,
  m.competition_name,
  m.season_id,
  m.matchday,
  m.stage,
  m.status,
  m.match_utc_ts,
  m.match_utc_date,

  m.home_team_id,
  home.team_name  as home_team_name,
  home.team_tla   as home_team_tla,
  home.team_crest as home_team_crest,

  m.away_team_id,
  away.team_name  as away_team_name,
  away.team_tla   as away_team_tla,
  away.team_crest as away_team_crest,

  m.mode,
  m.source,
  m.ingested_at,
  m.version_ts

from m
left join home on m.home_team_id = home.team_id
left join away on m.away_team_id = away.team_id

where
  m.match_utc_ts >= current_timestamp()
  and m.status in ('SCHEDULED', 'TIMED')

qualify row_number() over (
  partition by m.match_id
  order by m.version_ts desc, m.ingested_at desc
) = 1

order by m.match_utc_ts asc
