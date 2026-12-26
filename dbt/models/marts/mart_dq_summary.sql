-- 2. Data quality analysis: completeness and duplicates across all customer records.
with c as (select * from {{ ref('stg_customers') }})

select 'Missing date of birth (individuals)' as dq_check,
       count_if(date_of_birth is null) as failing_records, count(*) as total_records
from c where customer_type = 'Individual'
union all
select 'Missing registration number (companies)',
       count_if(company_reg_no is null), count(*)
from c where customer_type = 'Company'
union all
select 'Missing postcode', count_if(postcode is null), count(*) from c
union all
select 'Duplicate customer records', count_if(is_duplicate), count(*) from c
