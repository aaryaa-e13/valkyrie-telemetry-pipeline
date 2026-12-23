{#- For the incremental models: only matches that a load touched since THIS table was built last.
    All events of such a match are read again, never only the new ones: a late event changes the
    whole row. The table is asked itself, not a common note of "the last load": after a kill
    between two models, the second one still knows what it missed.
    `stale`: a query for further matches, whose stored key into a dimension no longer fits. Without
    it, a corrected seed would never reach the old rows. -#}
{% macro only_touched_matches(stale) -%}
    {%- if is_incremental() %}
    and (
        match_id in (
            select match_id
            from {{ source('raw', 'events') }}
            where load_id > (select coalesce(max(built_load_id), 0) from {{ this }})
        )
        or match_id in ({{ stale }})
    )
    {%- endif %}
{%- endmacro %}
