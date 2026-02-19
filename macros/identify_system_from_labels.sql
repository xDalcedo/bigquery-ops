{#
  Generates a CASE expression to identify the system that triggered a job based on labels.
  Uses the system_tracking_labels variable to map label keys/patterns to system names.

  Variable format:
    system_tracking_labels:
      - label_key: "dag_id"
        label_value_pattern: "*"  # "*" means any value
        system_name: "airflow"
      - label_key: "dbt_invocation_id"
        label_value_pattern: "*"
        system_name: "dbt"
      - label_key: "app"
        label_value_pattern: "dataflow"
        system_name: "dataflow"

  Usage:
    {{ identify_system_from_labels('j.labels') }}
#}

{% macro identify_system_from_labels(labels_column) %}
    {% set system_labels = var('system_tracking_labels', []) %}

    {% if system_labels | length == 0 %}
        CAST(NULL AS STRING)
    {% else %}
        CASE
        {% for mapping in system_labels %}
            WHEN EXISTS(
                SELECT 1 FROM UNNEST({{ labels_column }}) lbl
                WHERE lbl.key = '{{ mapping.label_key }}'
                {% if mapping.label_value_pattern != '*' %}
                    AND lbl.value = '{{ mapping.label_value_pattern }}'
                {% endif %}
            ) THEN '{{ mapping.system_name }}'
        {% endfor %}
            ELSE NULL
        END
    {% endif %}
{% endmacro %}
