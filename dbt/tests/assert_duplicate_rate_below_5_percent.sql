-- Data quality gate: fails if 5% or more of customer records are duplicates.
select failing_records, total_records
from {{ ref('mart_dq_summary') }}
where dq_check = 'Duplicate customer records'
  and failing_records >= 0.05 * total_records
