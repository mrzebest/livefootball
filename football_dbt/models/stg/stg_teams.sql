{{ config(materialized='view') }}

with m as (
  select
    match_id,
    version_ts,
    mode,
    competition_id,
    season_id,
    match_utc_ts,
    match_utc_date,
    home_team_id,
    home_team_name,
    home_team_tla,
    home_team_crest,
    away_team_id,
    away_team_name,
    away_team_tla,
    away_team_crest
  from {{ ref('stg_match_events') }}
),

teams as (
  select
    match_id,
    version_ts,
    mode,
    competition_id,
    season_id,
    match_utc_ts,
    match_utc_date,
    'HOME' as side,
    home_team_id as team_id,
    home_team_name as team_name,
    home_team_tla as team_tla,
    home_team_crest as team_crest
  from m

  union all

  select
    match_id,
    version_ts,
    mode,
    competition_id,
    season_id,
    match_utc_ts,
    match_utc_date,
    'AWAY' as side,
    away_team_id as team_id,
    away_team_name as team_name,
    away_team_tla as team_tla,
    away_team_crest as team_crest
  from m
)

select
  match_id,
  version_ts,
  mode,
  competition_id,
  season_id,
  match_utc_ts,
  match_utc_date,
  side,
  team_id,
  team_name,
  team_tla,
  team_crest
from teams
where team_id is not null
