{{ config(materialized='table') }}

with latest as (
  select
    match_id,
    mode,
    source,
    ingested_at,
    version_ts,
    competition_id,
    season_id,
    matchday,
    stage,
    status,
    match_utc_ts,
    match_utc_date,
    home_team_id,
    away_team_id,
    winner,
    ft_home,
    ft_away,
    ht_home,
    ht_away
  from {{ ref('fct_match_latest') }}
  where competition_id = 2001
    and status = 'FINISHED'
),

last_date as (
  select
    max(match_utc_date) as last_played_date
  from latest
),

matches as (
  select
    l.match_id,
    l.mode,
    l.source,
    l.ingested_at,
    l.version_ts,
    l.competition_id,
    l.season_id,
    l.matchday,
    l.stage,
    l.status,
    l.match_utc_ts,
    l.match_utc_date,
    l.home_team_id,
    l.away_team_id,
    l.winner,
    l.ft_home,
    l.ft_away,
    l.ht_home,
    l.ht_away
  from latest as l
  join last_date as d
    on l.match_utc_date = d.last_played_date
)

select
  match_id,
  mode,
  source,
  ingested_at,
  version_ts,
  competition_id,
  season_id,
  matchday,
  stage,
  status,
  match_utc_ts,
  match_utc_date,
  home_team_id,
  away_team_id,
  winner,
  ft_home,
  ft_away,
  ht_home,
  ht_away
from matches
