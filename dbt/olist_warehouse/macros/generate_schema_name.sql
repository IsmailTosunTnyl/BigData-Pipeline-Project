{#
  By default dbt prefixes custom schemas with the target schema
  (e.g. public_silver). We want the medallion layers to be literally
  `silver` and `gold`, so use the custom schema name as-is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
