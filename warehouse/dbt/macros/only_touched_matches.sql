{#- For the incremental models: only matches that a load touched since THIS table was built last.
    All events of such a match are read again, never only the new ones: a late event changes the
    whole row. The table is asked itself, not a common note of "the last load": after a kill
    between two models, the second one still knows what it missed.
    `stale`: a query for further matches, whose stored key into a dimension no longer fits. Without
    it, a corrected seed would never reach the old rows.
    One list, not two joined by OR: with an OR Postgres cannot use a semi join, and above some size
    it walks the whole list for every event (F5, D6.3b: 100 new matches took 20 times as long as
    everything from nothing). -#}
{% macro only_touched_matches(stale) -%}
    {%- if is_incremental() %}
    and match_id in (
        select match_id
        from {{ source('raw', 'events') }}
        where load_id > (select coalesce(max(built_load_id), 0) from {{ this }})
            and load_id <= {{ load_id() }}
        union
        {{ stale }}
    )
    {%- endif %}
{%- endmacro %}
