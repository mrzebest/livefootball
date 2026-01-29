{{ config(materialized='view') }}

with src as (
  select
    ingested_at,
    match_id,
    source,
    mode,
    payload
  from {{ source('source', 'ex_matches') }}
),

parsed as (
 select
    ingested_at,
    match_id,
    source,
    mode,

    safe_cast(json_value(payload, '$.id') as int64) as payload_match_id,
    timestamp(json_value(payload, '$.utcDate')) as match_utc_ts,
    date(timestamp(json_value(payload, '$.utcDate'))) as match_utc_date,
    json_value(payload, '$.status') as status,
    json_value(payload, '$.stage') as stage,
    safe_cast(json_value(payload, '$.matchday') as int64) as matchday,
    timestamp(json_value(payload, '$.lastUpdated')) as last_updated_ts,

    safe_cast(json_value(payload, '$.competition.id') as int64) as competition_id,
    json_value(payload, '$.competition.code') as competition_code,
    json_value(payload, '$.competition.name') as competition_name,
    safe_cast(json_value(payload, '$.season.id') as int64) as season_id,

    safe_cast(json_value(payload, '$.homeTeam.id') as int64) as home_team_id,
    json_value(payload, '$.homeTeam.name') as home_team_name,
    json_value(payload, '$.homeTeam.tla') as home_team_tla,
    json_value(payload, '$.homeTeam.crest') as home_team_crest,

    safe_cast(json_value(payload, '$.awayTeam.id') as int64) as away_team_id,
    json_value(payload, '$.awayTeam.name') as away_team_name,
    json_value(payload, '$.awayTeam.tla') as away_team_tla,
    json_value(payload, '$.awayTeam.crest') as away_team_crest,

    json_value(payload, '$.score.winner') as winner,
    safe_cast(json_value(payload, '$.score.fullTime.home') as int64) as ft_home,
    safe_cast(json_value(payload, '$.score.fullTime.away') as int64) as ft_away,
    safe_cast(json_value(payload, '$.score.halfTime.home') as int64) as ht_home,
    safe_cast(json_value(payload, '$.score.halfTime.away') as int64) as ht_away

  from src
)

select
  ingested_at,
  match_id,
  source,
  mode,
  payload_match_id,
  match_utc_ts,
  match_utc_date,
  status,
  stage,
  matchday,
  last_updated_ts,
  competition_id,
  competition_code,
  competition_name,
  season_id,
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
  coalesce(last_updated_ts, timestamp(ingested_at)) as version_ts,
  case
    when payload_match_id is null then true
    when payload_match_id = match_id then true
    else false
  end as match_id_consistent
from parsed
where match_id is not null
