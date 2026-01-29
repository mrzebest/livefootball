{{ config(materialized='table') }}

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
  ft_home, ft_away,
  ht_home, ht_away
from {{ ref('int_match_latest') }}
