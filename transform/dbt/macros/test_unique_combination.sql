{#
  Test générique : la combinaison de plusieurs colonnes est unique.
  (Équivalent simple de dbt_utils.unique_combination_of_columns, sans dépendance externe.)
#}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
