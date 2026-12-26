-- 4. Transaction analysis, one row per customer:
--   structuring-like: 4+ incoming payments of £9,000–£9,999.99 within any 7-day window
--   high-risk country: payments involving a high-risk counterparty country
--   large: over £10,000 and over 5x the customer's average payment
with txns as (
    select
        *,
        datediff(txn_date, to_date('1970-01-01')) as day_num,
        case when direction = 'IN' and amount_gbp >= 9000 and amount_gbp < 10000 then 1 else 0 end as in_band
    from {{ ref('stg_transactions') }}
),

windowed as (
    select
        *,
        sum(in_band) over (
            partition by customer_id order by day_num
            range between 6 preceding and current row
        ) as band_7d,
        avg(amount_gbp) over (partition by customer_id) as avg_amount
    from txns
)

select
    customer_id,
    max(case when in_band = 1 and band_7d >= 4 then 1 else 0 end) as flag_structuring,
    sum(case when counterparty_country in (
        {%- for c in var('high_risk_countries') %}'{{ c }}'{% if not loop.last %}, {% endif %}{% endfor -%}
    ) then 1 else 0 end) as high_risk_country_txns,
    sum(case when amount_gbp > 10000 and amount_gbp > 5 * avg_amount then 1 else 0 end) as large_txns,
    count(*) as txn_count,
    sum(amount_gbp) as txn_value_gbp
from windowed
group by customer_id
