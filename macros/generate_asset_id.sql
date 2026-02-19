{% macro generate_asset_id(project_id, dataset_id, table_id, canonicalize=true) -%}
    {% if canonicalize %}
        CONCAT('BIG_QUERY.', {{ project_id }}, '.', {{ dataset_id }}, '.',REGEXP_REPLACE(REPLACE({{ table_id }}, '__dbt_tmp', ''), r'_dbt_tmp_([0-9a-fA-F-]{36})$', ''))
    {% else %}
        CONCAT('BIG_QUERY.', {{ project_id }}, '.', {{ dataset_id }}, '.', {{ table_id }})
    {% endif %}
{% endmacro %}