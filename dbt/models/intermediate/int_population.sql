-- 1. Population analysis: which customers are overdue for review, given their risk rating.
-- Review cycle: High 12 months, Medium 24, Low 36.
with customers as (
    select * from {{ ref('stg_customers') }}
    where not is_duplicate
),

due as (
    select
        *,
        add_months(
            last_review_date,
            case risk_rating when 'High' then 12 when 'Medium' then 24 else 36 end
        ) as review_due_date
    from customers
)

select
    customer_id,
    customer_type,
    name,
    risk_rating,
    last_review_date,
    review_due_date,
    review_due_date < to_date('{{ var("as_of_date") }}') as review_overdue
from due
