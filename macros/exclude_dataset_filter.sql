{#
  Generates a filter to exclude datasets based on patterns.
  Uses the exclude_dataset_patterns variable.

  Variable format:
    exclude_dataset_patterns:
      - pattern: "_script"
        type: "prefix"        # matches _script*, _script123, etc.
      - pattern: "_temp"
        type: "prefix"
      - pattern: "test_"
        type: "prefix"
      - pattern: "_staging$"
        type: "regex"         # regex match

  Pattern types:
    - prefix: STARTS_WITH match
    - suffix: ENDS_WITH match
    - contains: CONTAINS_SUBSTR match
    - regex: REGEXP_CONTAINS match
    - exact: exact string match

  Usage:
    {{ exclude_dataset_filter('ref.dataset_id') }}
    {{ exclude_dataset_filter('destination_table.dataset_id') }}
#}

{% macro exclude_dataset_filter(dataset_column) %}
    {% set patterns = var('exclude_dataset_patterns', []) %}
    {% if patterns | length > 0 %}
        AND NOT (
            1=0
            {% for p in patterns %}
                {% if p.type == 'prefix' %}
                    OR STARTS_WITH({{ dataset_column }}, '{{ p.pattern }}')
                {% elif p.type == 'suffix' %}
                    OR ENDS_WITH({{ dataset_column }}, '{{ p.pattern }}')
                {% elif p.type == 'contains' %}
                    OR CONTAINS_SUBSTR({{ dataset_column }}, '{{ p.pattern }}')
                {% elif p.type == 'regex' %}
                    OR REGEXP_CONTAINS({{ dataset_column }}, r'{{ p.pattern }}')
                {% elif p.type == 'exact' %}
                    OR {{ dataset_column }} = '{{ p.pattern }}'
                {% endif %}
            {% endfor %}
        )
    {% endif %}
{% endmacro %}
