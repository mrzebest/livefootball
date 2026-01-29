{{ config(materialized='incremental', unique_key='match_version_id') }}

with m as (
  select * from {{ ref('stg_match_events') }}
),

final as (
  select
    -- clé stable versionnée :Sans hash, ta clé serait une chaîne longue du style 551949|2026-01-23 00:20:53+00|replay : ça marche, mais c’est plus lourd à stocker, comparer et utiliser comme unique_key. Le hash donne un identifiant compact et “normalisé”.
    to_hex(md5(concat(cast(match_id as string), '|', cast(version_ts as string), '|', coalesce(mode,'')))) as match_version_id,

    match_id,
    mode,
    source,
    ingested_at,
    version_ts,
    last_updated_ts,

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
  from m
)

select * from final

{% if is_incremental() %}
where version_ts > (select coalesce(max(version_ts), timestamp('1970-01-01')) from {{ this }})
{% endif %}
