-- Đơn hàng kèm thuộc tính khách TẠI THỜI ĐIỂM ĐẶT: customer_sk của fact trỏ đúng phiên bản SCD2 trong dim_customer.
select
    o.order_sk,
    o.order_id,
    o.order_ts,
    d.date_actual as order_date,
    o.status,
    o.is_completed,
    o.total_amount,
    c.customer_id,
    c.segment as segment_at_order,
    c.city as city_at_order
from {{ source('dw', 'fact_orders') }} as o
join {{ source('dw', 'dim_customer') }} as c on c.customer_sk = o.customer_sk
join {{ source('dw', 'dim_date') }} as d on d.date_sk = o.date_sk
