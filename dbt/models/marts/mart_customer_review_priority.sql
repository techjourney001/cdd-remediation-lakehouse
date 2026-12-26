-- Gold: the remediation team's work queue, one row per unique customer.
-- The score is a simple sum, so every point can be explained to an analyst.
with population as (select * from {{ ref('int_population') }}),
     mdr        as (select * from {{ ref('int_mdr_gaps') }}),
     txn        as (select * from {{ ref('int_txn_flags') }}),

joined as (
    select
        p.customer_id,
        p.customer_type,
        p.name,
        p.risk_rating,
        p.last_review_date,
        p.review_overdue,
        m.mdr_gap_count,
        m.mdr_gaps,
        coalesce(t.flag_structuring, 0)       as flag_structuring,
        coalesce(t.high_risk_country_txns, 0) as high_risk_country_txns,
        coalesce(t.large_txns, 0)             as large_txns,
        coalesce(t.txn_count, 0)              as txn_count
    from population as p
    join mdr as m on p.customer_id = m.customer_id
    left join txn as t on p.customer_id = t.customer_id
),

scored as (
    select
        *,
        case risk_rating when 'High' then 3 when 'Medium' then 1 else 0 end
        + cast(review_overdue as int) * 2
        + least(mdr_gap_count, 3)
        + flag_structuring * 4
        + case when high_risk_country_txns > 0 then 2 else 0 end
        + case when large_txns > 0 then 1 else 0 end as priority_score
    from joined
)

select
    *,
    case
        when priority_score >= 7 then '1 - Urgent'
        when priority_score >= 4 then '2 - High'
        when priority_score >= 2 then '3 - Standard'
        else '4 - Low'
    end as priority_tier
from scored
