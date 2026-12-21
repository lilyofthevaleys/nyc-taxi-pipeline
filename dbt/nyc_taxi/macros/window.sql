{#
  The days a run works on, as BigQuery DATE expressions.

  period_*: the whole package (January and February 2026)
  window_*: the days this run rebuilds; Airflow passes from_date and to_date
#}

{% macro period_start() -%}
    date('{{ var("period_start") }}')
{%- endmacro %}

{% macro period_end() -%}
    date('{{ var("period_end") }}')
{%- endmacro %}

{% macro window_from() -%}
    date('{{ var("from_date") }}')
{%- endmacro %}

{% macro window_to() -%}
    date('{{ var("to_date") }}')
{%- endmacro %}
