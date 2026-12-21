{#
  A generic test: fails for every row where the expression is false.
  Usage in a .yml file:
      data_tests:
        - expression_is_true:
            arguments:
              expression: "dropoff_datetime >= pickup_datetime"
#}
{% test expression_is_true(model, expression) %}

select *
from {{ model }}
where not ({{ expression }})

{% endtest %}
