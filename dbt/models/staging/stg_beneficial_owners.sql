select
    customer_id,
    owner_name,
    ownership_pct
from {{ source('cdd', 'silver_beneficial_owners') }}
