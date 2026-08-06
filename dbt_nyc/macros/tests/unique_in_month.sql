{% test unique_in_month(model, column_name, source_month) %}
    {{ config(tags=['trip_key_uniqueness']) }}

    select {{ column_name }}
    from {{ model }}
    where source_month = '{{ source_month }}'
    group by {{ column_name }}
    having count() > 1
{% endtest %}
