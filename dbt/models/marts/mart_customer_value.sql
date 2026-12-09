-- Giá trị mỗi khách: số đơn, doanh thu đơn hoàn tất, giá trị đơn trung bình và hạng theo doanh thu (4 nhóm bằng nhau).
with per_customer as (
    select
        customer_id,
        count(*) as orders,
        count(*) filter (where is_completed) as completed_orders,
        coalesce(sum(total_amount) filter (where is_completed), 0) as revenue,
        min(order_ts) as first_order_ts,
        max(order_ts) as last_order_ts
    from {{ ref('int_orders') }}
    group by customer_id
)

select
    *,
    case when completed_orders > 0 then revenue / completed_orders end as avg_order_value,
    case ntile(4) over (order by revenue desc, customer_id)
        when 1 then 'top' when 2 then 'high' when 3 then 'mid' else 'low'
    end as value_tier
from per_customer
