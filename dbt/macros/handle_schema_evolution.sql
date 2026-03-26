-- Macro: handle_schema_evolution
-- Detects new columns in the source table and adds them to the target
-- table automatically. Prevents pipeline failures when upstream schemas change.
--
-- Usage: {{ handle_schema_evolution(source_relation, target_relation) }}

{% macro handle_schema_evolution(source_relation, target_relation) %}

    {% set source_columns = adapter.get_columns_in_relation(source_relation) %}
    {% set target_columns = adapter.get_columns_in_relation(target_relation) %}

    {% set source_col_names = source_columns | map(attribute='name') | map('upper') | list %}
    {% set target_col_names = target_columns | map(attribute='name') | map('upper') | list %}

    {% set new_columns = [] %}
    {% for col in source_columns %}
        {% if col.name | upper not in target_col_names %}
            {% do new_columns.append(col) %}
        {% endif %}
    {% endfor %}

    {% if new_columns | length > 0 %}
        {% for col in new_columns %}
            {% set alter_sql %}
                alter table {{ target_relation }}
                add column {{ col.name }} {{ col.data_type }}
            {% endset %}

            {% do run_query(alter_sql) %}
            {{ log("Schema evolution: added column " ~ col.name ~ " (" ~ col.data_type ~ ") to " ~ target_relation, info=true) }}
        {% endfor %}
    {% endif %}

{% endmacro %}


-- Macro: generate_schema_name
-- Ensures dbt uses the correct schema per environment without prefixing.

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}


-- Macro: record_count_check
-- Asserts that a model has at least min_count rows. Use in dbt tests.

{% macro record_count_check(model, min_count=1) %}

    select count(*) as actual_count
    from {{ model }}
    having count(*) < {{ min_count }}

{% endmacro %}
