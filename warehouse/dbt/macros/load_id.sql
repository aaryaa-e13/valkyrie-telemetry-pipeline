{#- One build reads one load: the caller says which, with --vars '{"load_id": 7}' (F1, D6.3b). There is
    no default, so a build that does not know its load fails. Without this a load that comes in the
    middle of a build is seen by the later models only: the second fact then joined matches that the
    first one did not have yet, lost them, and noted the load as done. -#}
{% macro load_id() -%}
    {{ var('load_id') | int }}
{%- endmacro %}

{#- Runs before every build (dbt_project.yml). The callers look for "REFUSED: " in dbt's output. -#}
{% macro refuse_wrong_load() -%}
    {%- if execute -%}
        {%- set wanted = load_id() | int -%}
        {%- if run_query('select 1 from ' ~ source('raw', 'loads') ~ ' where load_id = ' ~ wanted)
                .rows | length == 0 -%}
            {{ exceptions.raise_compiler_error('REFUSED: load ' ~ wanted ~ ' is not in raw.loads') }}
        {%- endif -%}
        {%- for fact in ('fct_match', 'fct_player_match') -%}
            {%- set table = adapter.get_relation(
                target.database, generate_schema_name('marts', none), fact) -%}
            {%- if table is not none -%}
                {%- set newest = run_query('select max(built_load_id) from ' ~ table).rows[0][0] -%}
                {%- if newest is not none and newest | int > wanted -%}
                    {{ exceptions.raise_compiler_error('REFUSED: ' ~ fact ~ ' holds load '
                        ~ (newest | int) ~ ' already, load ' ~ wanted ~ ' is older') }}
                {%- endif -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro %}
