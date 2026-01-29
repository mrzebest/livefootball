{% macro create_grid_external() %}
  {% set ddl %}
  CREATE OR REPLACE EXTERNAL TABLE `{{ target.project }}.source.ex_matches` (
    ingested_at STRING,
    match_id INT64,
    source STRING,
    mode STRING,
    payload JSON,
    kafka JSON
  )
  OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://livefootball/kafka/matches/*.jsonl']
  );
  {% endset %}

  {% do run_query(ddl) %}
{% endmacro %}
