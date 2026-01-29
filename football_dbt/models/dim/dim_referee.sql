{{ config(materialized='table') }}

with r as (
  select * from {{ ref('stg_match_referees') }}
)

select
  referee_id,
  (array_agg(referee_name order by version_ts desc limit 1))[offset(0)] as referee_name,
  (array_agg(referee_nationality order by version_ts desc limit 1))[offset(0)] as referee_nationality
from r
group by referee_id
