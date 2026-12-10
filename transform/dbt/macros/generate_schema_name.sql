{#
  Par défaut, dbt préfixe les schémas personnalisés (gold_staging, gold_gold...).
  Ici on veut exactement les schémas "staging" et "gold" : on utilise le nom tel quel.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
