-- One row per customer record (duplicates kept and flagged, so data quality can count them).
select
    customer_id,
    customer_type,
    name,
    date_of_birth,
    company_reg_no,
    address_line1,
    postcode,
    address_key,
    risk_rating,
    last_review_date,
    is_duplicate,
    kept_customer_id
from {{ source('cdd', 'silver_customers') }}
