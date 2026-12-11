{% macro repo_topic_label(response) -%}
    case when get_json_object({{ response }}, '$.error_message') is null
        and get_json_object({{ response }}, '$.response[0]') in (
            {%- for label in var('repo_topic_labels') %}
            {{ dbt.string_literal(label) }}{{ ',' if not loop.last }}
            {%- endfor %}
        ) then get_json_object({{ response }}, '$.response[0]') end
{%- endmacro %}
