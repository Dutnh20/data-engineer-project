-- Doanh thu đơn hoàn tất theo ngành hàng × segment của khách lúc đặt hàng (dùng lịch sử SCD2, không dùng segment hiện tại).
select
    p.category,
    o.segment_at_order,
    count(distinct o.order_id) as orders,
    sum(i.quantity) as units,
    sum(i.line_amount) as revenue
from {{ ref('int_orders') }} as o
join {{ source('dw', 'fact_order_items') }} as i on i.order_sk = o.order_sk
join {{ source('dw', 'dim_product') }} as p on p.product_sk = i.product_sk
where o.is_completed
group by p.category, o.segment_at_order
