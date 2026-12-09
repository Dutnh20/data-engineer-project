-- SCD2: mỗi customer_id có đúng một phiên bản is_current. Trả về dòng nghĩa là test hỏng.
select customer_id, count(*) filter (where is_current) as current_versions
from {{ source('dw', 'dim_customer') }}
group by customer_id
having count(*) filter (where is_current) <> 1
