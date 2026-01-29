{{ config(materialized='view') }}

with m as (
  select
    match_id,
    competition_id,
    season_id,
    matchday,
	mode,
    stage,
    status,
    match_utc_ts,
    match_utc_date,
    ingested_at,
    version_ts,

    home_team_id,
    away_team_id,
    winner,
    ft_home, ft_away,
    ht_home, ht_away
  from {{ ref('fct_match_latest') }}
),

home as (
  select
    team_id,
    team_name,
    team_tla,
    team_crest
  from {{ ref('dim_team') }}
),

away as (
  select
    team_id,
    team_name,
    team_tla,
    team_crest
  from {{ ref('dim_team') }}
)

select
  m.match_id,

  -- contexte match
  m.season_id,
  m.matchday,
  m.mode,
  m.stage,
  m.status,
  m.match_utc_ts,
  m.match_utc_date,

  -- équipes domicile
  m.home_team_id,
  home.team_name as home_team_name,
  home.team_tla  as home_team_tla,
  home.team_crest as home_team_crest,

  -- équipes extérieur
  m.away_team_id,
  away.team_name as away_team_name,
  away.team_tla  as away_team_tla,
  away.team_crest as away_team_crest,

  -- score
  m.winner,
  m.ht_home,
  m.ht_away,
  m.ft_home,
  m.ft_away,

  -- métadonnées (utile BI / debug)
  m.ingested_at,
  m.version_ts

from m
left join home on m.home_team_id = home.team_id
left join away on m.away_team_id = away.team_id
