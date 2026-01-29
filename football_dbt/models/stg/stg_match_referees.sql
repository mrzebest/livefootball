{{ config(materialized='view') }}

with base as (
  select
    match_id,
    coalesce(
      timestamp(json_value(payload, '$.lastUpdated')),
      timestamp(ingested_at)
    ) as version_ts,
    mode,
    json_query_array(payload, '$.referees') as referees_json
  from {{ source('source', 'ex_matches') }}
),

referees as (
  select
    b.match_id,
    b.version_ts,
    b.mode,
    safe_cast(json_value(r, '$.id') as int64) as referee_id,
    json_value(r, '$.name') as referee_name,
    json_value(r, '$.type') as referee_type,
    json_value(r, '$.nationality') as referee_nationality
  from base b
  cross join unnest(ifnull(b.referees_json, [])) as r
)

select *
from referees
where referee_id is not null
