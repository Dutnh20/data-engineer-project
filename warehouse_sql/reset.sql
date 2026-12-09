-- Xóa bảng fact (kèm khóa ngoại của constraints.sql) để schema.sql xóa được bảng dim khi chạy lại.
DROP TABLE IF EXISTS fact_order_items, fact_orders CASCADE;
