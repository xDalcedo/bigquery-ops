
{% macro default__generate_alias_name(custom_alias_name=none, node=none) -%}
    {% set node_name = node.name %}
    {%- if node.resource_type == 'model' or node.resource_type == 'seed' -%}
        {% set model_name_parts = node_name.split('__') %}
        {%- if model_name_parts|length == 2 -%}
            {% set node_name = model_name_parts[1] %}
        {%- else -%}
           {{ exceptions.raise_compiler_error('Invalid model name. Use <dataset>__<table> format. Got: ' ~ node_name) }}
        {%- endif -%}
    {%- endif -%}
    {%- if custom_alias_name -%}
        {{ custom_alias_name | trim }}
    {%- elif node.version -%}
        {{ return(node_name ~ "_v" ~ (node.version | replace(".", "_"))) }}
    {%- else -%}
        {{ node_name }}
    {%- endif -%}
{%- endmacro %}