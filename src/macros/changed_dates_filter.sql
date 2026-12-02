{# Also rebuild dates left over from the pre-deduplication version of the facts. #}
{% macro changed_dates_filter(relation) -%}
    {% if is_incremental() %}
        {% set columns = adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list %}
        {% if '_first_loaded_at' in columns %}
            event_date in (
                select distinct event_date from {{ relation }}
                where _last_seen_at >= (
                    select coalesce(max(_loaded_through), timestamp '1970-01-01') from {{ this }}
                )
                union
                select distinct event_date from {{ this }} where _first_loaded_at is null
            )
        {% else %}
            true
        {% endif %}
    {% else %}
        true
    {% endif %}
{%- endmacro %}
