{{ config(materialized='table') }}

with m as (
  select
    ingested_at,
    match_id,
    source,
    mode,

    version_ts,
    last_updated_ts,

    competition_id,
    competition_code,
    competition_name,
    season_id,

    match_utc_ts,
    match_utc_date,
    status,
    stage,
    matchday,

    home_team_id,
    home_team_name,
    home_team_tla,
    home_team_crest,

    away_team_id,
    away_team_name,
    away_team_tla,
    away_team_crest,

    winner,
    ft_home,
    ft_away,
    ht_home,
    ht_away
  from {{ ref('stg_match_events') }}
),

ranked as (
  select
    ingested_at,
    match_id,
    source,
    mode,

    version_ts,
    last_updated_ts,

    competition_id,
    competition_code,
    competition_name,
    season_id,

    match_utc_ts,
    match_utc_date,
    status,
    stage,
    matchday,

    home_team_id,
    home_team_name,
    home_team_tla,
    home_team_crest,

    away_team_id,
    away_team_name,
    away_team_tla,
    away_team_crest,

    winner,
    ft_home,
    ft_away,
    ht_home,
    ht_away,

    row_number() over (
      partition by match_id
      order by version_ts desc, ingested_at desc
    ) as rn
  from m
)

select
  ingested_at,
  match_id,
  source,
  mode,

  version_ts,
  last_updated_ts,

  competition_id,
  competition_code,
  competition_name,
  season_id,

  match_utc_ts,
  match_utc_date,
  status,
  stage,
  matchday,

  home_team_id,
  home_team_name,
  home_team_tla,
  home_team_crest,

  away_team_id,
  away_team_name,
  away_team_tla,
  away_team_crest,

  winner,
  ft_home,
  ft_away,
  ht_home,
  ht_away
from ranked
where rn = 1
