{#
  A generic test: fails when two rows have the same values in all the given columns,
  so the model doesn't have the grain it says it has.
  Usage in a .yml file:
      data_tests:
        - unique_combination:
            arguments:
              columns: [pickup_borough, snow_intensity]
#}
{% test unique_combination(model, columns) %}

select
    {{ columns | join(', ') }},
    count(*) as rows_found
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
