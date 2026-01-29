{{ config(materialized='table') }}

with t as (
  select * from {{ ref('stg_teams') }}
),

ranked as (
  select
    team_id,
    any_value(team_tla) as team_tla,
    any_value(team_crest) as team_crest,
    -- dernier nom connu
    (array_agg(team_name order by version_ts desc limit 1))[offset(0)] as team_name
  from t
  group by team_id
)

select * from ranked
