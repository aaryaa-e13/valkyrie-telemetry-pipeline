{#- The schema is the model's own ("staging", "marts"), not "<target>_<own>" as dbt does by default.
    WAREHOUSE_SCHEMA_PREFIX puts a second build beside the first one, to compare them (E4). -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ env_var('WAREHOUSE_SCHEMA_PREFIX', '') }}{{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
