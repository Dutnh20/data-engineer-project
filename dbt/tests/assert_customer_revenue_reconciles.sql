-- Tổng doanh thu của mart phải bằng tổng total_amount của đơn hoàn tất trong fact_orders:
-- join trong int_orders không được làm mất hay nhân đôi đơn. Trả về dòng nghĩa là test hỏng.
select mart.revenue as mart_revenue, fact.revenue as fact_revenue
from (select sum(revenue) as revenue from {{ ref('mart_customer_value') }}) as mart
cross join (select sum(total_amount) as revenue from {{ source('dw', 'fact_orders') }} where is_completed) as fact
where mart.revenue is distinct from fact.revenue
