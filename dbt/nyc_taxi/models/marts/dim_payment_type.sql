{# One row per payment type, from the data dictionary (seeds/payment_types.csv). #}

select
    payment_type_id     as payment_type_key,
    payment_type_name,
    is_tip_recorded
from {{ ref('payment_types') }}
