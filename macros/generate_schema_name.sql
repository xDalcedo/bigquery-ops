{% macro default__generate_schema_name(custom_schema_name, node) -%}
    {% set dataset_prefix = var('orgId') %}
    {%- if node.config != null and (node.config.materialized == 'test' or node.resource_type == 'analysis') -%}
        {{ target.schema }}
    {%- else -%}
        {% set model_name = node.name %}
        {% set model_name_parts = model_name.split('__') %}
        {%- if model_name_parts|length == 2 -%}
            {% set dataset_name = model_name_parts[0] | trim %}
            {{ dataset_prefix ~ "_" ~ dataset_name }}
        {%- else -%}
           {{ exceptions.raise_compiler_error('Invalid dataset name. Use "<dataset>__<table>" format. Got: ' ~ model_name) }}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}

