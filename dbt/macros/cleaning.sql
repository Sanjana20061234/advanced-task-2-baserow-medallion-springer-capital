{# Reusable ClickHouse SQL cleaning macros for the Baserow ELT Medallion silver layer. #}

{% macro fix_mojibake(col_expr) -%}
    trim(BOTH ' \t\r\n' FROM
        replaceAll(
            replaceAll(
                replaceAll(
                    replaceAll(
                        replaceAll({{ col_expr }}, 'â€™', '\''),
                        'â€˜', '\''
                    ),
                    'â€œ', '"'
                ),
                'â€“', '-'
            ),
            'â€”', '-'
        )
    )
{%- endmacro %}

{% macro parse_py_list(col_expr) -%}
    arrayFilter(
        x -> x != '',
        arrayMap(
            x -> trim(BOTH ' \t\r\n\'"' FROM x),
            splitByChar(',', trim(BOTH '[] \t\r\n' FROM {{ col_expr }}))
        )
    )
{%- endmacro %}

{% macro canonicalize_product(elem_expr) -%}
    multiIf(
        lower(trim(BOTH ' ' FROM {{ elem_expr }})) = 'api development',  'API Development',
        lower(trim(BOTH ' ' FROM {{ elem_expr }})) = 'api monitoring',   'API Monitoring',
        lower(trim(BOTH ' ' FROM {{ elem_expr }})) = 'cloud management', 'Cloud Management',
        lower(trim(BOTH ' ' FROM {{ elem_expr }})) = 'iam service',      'IAM Service',
        lower(trim(BOTH ' ' FROM {{ elem_expr }})) = 'mercury language', 'Mercury Language',
        trim(BOTH ' ' FROM {{ elem_expr }})
    )
{%- endmacro %}

{% macro parse_utc_timestamp(col_expr) -%}
    parseDateTime64BestEffortOrNull(trim(BOTH ' ' FROM {{ col_expr }}), 3, 'UTC')
{%- endmacro %}
