select
    transaction_id,
    customer_id,
    txn_date,
    amount_gbp,
    direction,
    counterparty_country
from {{ source('cdd', 'silver_transactions') }}
