{#
    Use the configured schema verbatim instead of dbt's default
    `<target_schema>_<custom_schema>` concatenation.

    The medallion layers are part of the warehouse's public contract: analysts,
    BI tools and the ad-hoc CLI all reference `silver.` and `gold.` by name.
    Prefixing them with the target schema would make those names differ between
    local, CI and production, which is exactly the kind of difference that turns
    a dashboard migration into an afternoon of find-and-replace.

    Developer isolation, which the default behaviour exists to provide, is
    achieved here by pointing each developer at their own DuckDB file.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema | trim }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
