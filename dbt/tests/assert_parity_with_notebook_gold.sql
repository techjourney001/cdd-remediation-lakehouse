-- Parallel-run check: the dbt review queue must match the PySpark notebook's review queue
-- tier by tier. Any row returned is a mismatch, so the test fails.
with dbt_tiers as (
    select priority_tier, count(*) as n
    from {{ ref('mart_customer_review_priority') }}
    group by priority_tier
),

notebook_tiers as (
    select priority_tier, count(*) as n
    from {{ source('cdd', 'gold_customer_review_priority') }}
    group by priority_tier
)

select
    coalesce(d.priority_tier, nb.priority_tier) as priority_tier,
    d.n  as dbt_count,
    nb.n as notebook_count
from dbt_tiers as d
full outer join notebook_tiers as nb on d.priority_tier = nb.priority_tier
where d.n is null or nb.n is null or d.n <> nb.n
