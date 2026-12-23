{#- For the incremental models: only matches that a load touched since THIS table was built last.
    All events of such a match are read again, never only the new ones: a late event changes the
    whole row. The table is asked itself, not a common note of "the last load": after a kill
    between two models, the second one still knows what it missed. -#}
{% macro only_touched_matches() -%}
    {%- if is_incremental() %}
    and match_id in (
        select match_id
        from {{ source('raw', 'events') }}
        where load_id > (select coalesce(max(built_load_id), 0) from {{ this }})
    )
    {%- endif %}
{%- endmacro %}
