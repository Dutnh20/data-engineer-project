-- Khóa chính/khóa ngoại để DBeaver vẽ được quan hệ dim-fact (ERD). Chạy sau khi đã đo index (khóa chính tạo thêm index).
-- PostgreSQL kiểm tra lại toàn bộ dữ liệu: lệnh lỗi nghĩa là Gold có khóa trùng hoặc FK mồ côi. Chạy một lần sau mỗi lần nạp.
BEGIN;
ALTER TABLE dim_customer     ADD CONSTRAINT pk_dim_customer     PRIMARY KEY (customer_sk);
ALTER TABLE dim_product      ADD CONSTRAINT pk_dim_product      PRIMARY KEY (product_sk);
ALTER TABLE dim_date         ADD CONSTRAINT pk_dim_date         PRIMARY KEY (date_sk);
ALTER TABLE fact_orders      ADD CONSTRAINT pk_fact_orders      PRIMARY KEY (order_sk);
ALTER TABLE fact_order_items ADD CONSTRAINT pk_fact_order_items PRIMARY KEY (order_item_sk);
ALTER TABLE fact_orders      ADD CONSTRAINT fk_orders_customer  FOREIGN KEY (customer_sk) REFERENCES dim_customer (customer_sk);
ALTER TABLE fact_orders      ADD CONSTRAINT fk_orders_date      FOREIGN KEY (date_sk)     REFERENCES dim_date (date_sk);
ALTER TABLE fact_order_items ADD CONSTRAINT fk_items_order      FOREIGN KEY (order_sk)    REFERENCES fact_orders (order_sk);
ALTER TABLE fact_order_items ADD CONSTRAINT fk_items_product    FOREIGN KEY (product_sk)  REFERENCES dim_product (product_sk);
COMMIT;
