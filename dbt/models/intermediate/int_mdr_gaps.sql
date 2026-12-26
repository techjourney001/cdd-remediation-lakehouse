-- 3. MDR analysis: which minimum data requirements each customer is missing.
with owners as (
    select customer_id, count(*) as owner_count
    from {{ ref('stg_beneficial_owners') }}
    group by customer_id
),

customers as (
    select c.*, coalesce(o.owner_count, 0) as owner_count
    from {{ ref('stg_customers') }} as c
    left join owners as o on c.customer_id = o.customer_id
    where not c.is_duplicate
),

gaps as (
    select
        customer_id,
        customer_type,
        owner_count,
        array_compact(array(
            case when name is null then 'name' end,
            case when address_line1 is null then 'address' end,
            case when postcode is null then 'postcode' end,
            case when customer_type = 'Individual' and date_of_birth is null then 'date_of_birth' end,
            case when customer_type = 'Company' and company_reg_no is null then 'company_reg_no' end,
            case when customer_type = 'Company' and owner_count = 0 then 'beneficial_owner' end
        )) as gap_list
    from customers
)

select
    customer_id,
    customer_type,
    owner_count,
    size(gap_list) as mdr_gap_count,
    array_join(gap_list, ', ') as mdr_gaps
from gaps
