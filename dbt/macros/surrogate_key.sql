{#
    Deterministic surrogate key.

    The raw feed ships no primary key, so downstream incremental models need a
    stable hash to merge on. NULLs are coerced to a sentinel before hashing: left
    as NULL they would make the whole concatenation NULL and collapse every
    partially-null row onto a single key.
#}
{% macro stratus_surrogate_key(field_list) -%}
    md5(
        {%- for field in field_list %}
        coalesce(cast({{ field }} as varchar), '_stratus_null_')
        {%- if not loop.last %} || '|' || {% endif %}
        {%- endfor %}
    )
{%- endmacro %}


{#
    Round a monetary column to cents.

    Floating-point sums over millions of rows drift by enough to make two
    independently-computed revenue figures disagree in the third decimal place.
    Rounding at the point of aggregation keeps reconciliations clean.
#}
{% macro to_cents(column) -%}
    round(cast({{ column }} as double), 2)
{%- endmacro %}
