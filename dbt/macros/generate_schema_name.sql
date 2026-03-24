{% macro generate_schema_name(custom_schema_name, node) %}
    {# Route all models into the Iceberg REST catalog #}
    {%- if custom_schema_name is not none -%}
        rest.{{ custom_schema_name }}
    {%- else -%}
        rest.{{ target.schema }}
    {%- endif -%}
{% endmacro %}
