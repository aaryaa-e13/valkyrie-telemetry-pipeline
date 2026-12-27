{#- The gold of the purchases among some rows, or NULL if one of them has no price: from rules version 4
    on such a purchase is kept (flag price_unknown, DR.3). SUM leaves a NULL out, so the sum of the
    others would look like the whole. `purchases`: the condition for the rows to add up. -#}
{% macro gold_spent(purchases, gold='gold') -%}
case
            when count(*) filter (where {{ purchases }} and {{ gold }} is null) = 0
                then coalesce(sum({{ gold }}) filter (where {{ purchases }}), 0)
        end
{%- endmacro %}
