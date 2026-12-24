"""Sinh bộ câu hỏi tiếng Việt -> SQL PostgreSQL trên warehouse gold (5 bảng) để fine-tune LoRA và chấm A/B.

Mỗi mẫu (template) có vài cách hỏi và một câu SQL chuẩn. Tập eval gồm các tổ hợp tham số KHÔNG có trong tập train
(chia theo tổ hợp, mỗi mẫu đều có mặt ở cả hai tập), nên điểm eval đo khả năng tổng quát hóa sang tham số mới.

Dùng: python -m llm.sql_dataset --out data/llm   -> train.jsonl (dạng chat), eval.jsonl (question, sql, template)
"""
import argparse
import itertools
import json
import random
from pathlib import Path

SYSTEM_PROMPT = """Bạn chuyển câu hỏi tiếng Việt thành MỘT câu SQL PostgreSQL chạy trên data warehouse thương mại điện tử.
Chỉ trả về câu SQL, không giải thích, không markdown. Tiền là VND (số nguyên).

Bảng:
fact_orders(order_id, customer_sk, date_sk, order_ts, status, shipping_city, coupon_code, total_amount, has_coupon, is_completed)
  status: 'completed' | 'pending' | 'cancelled'; shipping_city: 'Ho Chi Minh' | 'Ha Noi' | 'Da Nang'
fact_order_items(order_item_id, order_id, product_sk, product_id, quantity, unit_price, discount_amount, line_amount)
dim_customer(customer_sk, customer_id, customer_name, city, segment, device_type, valid_from_ts, valid_to_ts, is_current, signup_ts)
  SCD2: fact_orders.customer_sk trỏ đúng phiên bản khách tại thời điểm đặt; đếm khách hiện tại thì lọc is_current
  segment: 'loyal' | 'standard'; device_type: 'mobile' | 'desktop'
dim_product(product_sk, product_id, product_name, category, brand, base_price, is_active)
  category: 'electronics' | 'fashion' | 'home'
dim_date(date_sk, date_actual, year, quarter, month, month_name_vi, day_of_month, day_of_week, day_name_vi, is_weekend, week_of_year)

Quy ước: doanh thu = sum(total_amount) của đơn is_completed; nối ngày qua fact_orders.date_sk = dim_date.date_sk."""

CITY = {"Ho Chi Minh": ["TP.HCM", "Hồ Chí Minh", "Sài Gòn"], "Ha Noi": ["Hà Nội"], "Da Nang": ["Đà Nẵng"]}
CATEGORY = {"electronics": ["điện tử", "đồ điện tử"], "fashion": ["thời trang"], "home": ["đồ gia dụng"]}
STATUS = {"completed": ["hoàn tất", "đã hoàn thành"], "pending": ["đang chờ xử lý"], "cancelled": ["bị hủy", "đã hủy"]}
SEGMENT = {"loyal": ["thân thiết"], "standard": ["thông thường"]}
DEVICE = {"mobile": ["điện thoại"], "desktop": ["máy tính"]}
YEAR = 2025
MONTHS = list(range(1, 13))
QUARTERS = [1, 2, 3, 4]
TOP_N = [3, 5, 10]

# (tên, các cách hỏi, SQL chuẩn, không gian tham số). {city_vi}... lấy từ bảng dịch ở trên theo tham số tiếng Anh.
TEMPLATES = [
    ("orders_by_city", ["Có bao nhiêu đơn hàng giao tới {city_vi}?", "Đếm số đơn giao đến {city_vi}."],
     "SELECT count(*) FROM fact_orders WHERE shipping_city = '{city}';", {"city": CITY}),
    ("orders_by_status", ["Có bao nhiêu đơn {status_vi}?", "Số lượng đơn hàng {status_vi} là bao nhiêu?"],
     "SELECT count(*) FROM fact_orders WHERE status = '{status}';", {"status": STATUS}),
    ("revenue_month", ["Doanh thu tháng {month}/{year} là bao nhiêu?", "Tổng doanh thu trong tháng {month} năm {year}?"],
     "SELECT sum(f.total_amount) FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND d.year = {year} AND d.month = {month};", {"month": MONTHS}),
    ("revenue_city_quarter", ["Doanh thu tại {city_vi} quý {quarter}/{year}?", "{city_vi} có doanh thu bao nhiêu trong quý {quarter} năm {year}?"],
     "SELECT sum(f.total_amount) FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND f.shipping_city = '{city}' AND d.year = {year} AND d.quarter = {quarter};",
     {"city": CITY, "quarter": QUARTERS}),
    ("top_products_category", ["Top {n} sản phẩm {category_vi} bán chạy nhất theo số lượng?", "Liệt kê {n} sản phẩm {category_vi} bán được nhiều nhất."],
     "SELECT p.product_name, sum(i.quantity) AS qty FROM fact_order_items i "
     "JOIN dim_product p ON i.product_sk = p.product_sk JOIN fact_orders f ON f.order_id = i.order_id "
     "WHERE f.is_completed AND p.category = '{category}' GROUP BY p.product_name ORDER BY qty DESC, p.product_name LIMIT {n};",
     {"category": CATEGORY, "n": TOP_N}),
    ("top_brands_category", ["Top {n} thương hiệu {category_vi} có doanh số cao nhất?", "{n} thương hiệu {category_vi} nào bán được nhiều tiền nhất?"],
     "SELECT p.brand, sum(i.line_amount) AS sales FROM fact_order_items i "
     "JOIN dim_product p ON i.product_sk = p.product_sk JOIN fact_orders f ON f.order_id = i.order_id "
     "WHERE f.is_completed AND p.category = '{category}' GROUP BY p.brand ORDER BY sales DESC, p.brand LIMIT {n};",
     {"category": CATEGORY, "n": TOP_N}),
    ("avg_order_segment", ["Giá trị đơn hoàn tất trung bình của khách {segment_vi}?", "Khách {segment_vi} chi trung bình bao nhiêu mỗi đơn?"],
     "SELECT round(avg(f.total_amount), 2) FROM fact_orders f JOIN dim_customer c ON f.customer_sk = c.customer_sk "
     "WHERE f.is_completed AND c.segment = '{segment}';", {"segment": SEGMENT}),
    ("cancel_rate_city", ["Tỷ lệ đơn bị hủy ở {city_vi} là bao nhiêu phần trăm?", "Bao nhiêu % đơn giao tới {city_vi} bị hủy?"],
     "SELECT round(100.0 * count(*) FILTER (WHERE status = 'cancelled') / count(*), 2) FROM fact_orders WHERE shipping_city = '{city}';",
     {"city": CITY}),
    ("customers_city_segment", ["Hiện có bao nhiêu khách {segment_vi} ở {city_vi}?", "Đếm khách hàng {segment_vi} đang sống tại {city_vi}."],
     "SELECT count(*) FROM dim_customer WHERE is_current AND city = '{city}' AND segment = '{segment}';",
     {"city": CITY, "segment": SEGMENT}),
    ("coupon_orders_month", ["Tháng {month}/{year} có bao nhiêu đơn dùng mã giảm giá?", "Số đơn áp mã giảm giá trong tháng {month} năm {year}?"],
     "SELECT count(*) FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.has_coupon AND d.year = {year} AND d.month = {month};", {"month": MONTHS}),
    ("revenue_by_city_month", ["Doanh thu từng thành phố trong tháng {month}/{year}?", "Chia doanh thu tháng {month} năm {year} theo thành phố."],
     "SELECT f.shipping_city, sum(f.total_amount) AS revenue FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND d.year = {year} AND d.month = {month} GROUP BY f.shipping_city ORDER BY revenue DESC;",
     {"month": MONTHS}),
    ("weekend_orders_quarter", ["Quý {quarter}/{year} có bao nhiêu đơn đặt vào cuối tuần?", "Số đơn cuối tuần trong quý {quarter} năm {year}?"],
     "SELECT count(*) FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE d.is_weekend AND d.year = {year} AND d.quarter = {quarter};", {"quarter": QUARTERS}),
    ("revenue_by_weekday_month", ["Doanh thu theo thứ trong tuần của tháng {month}/{year}?", "Tháng {month} năm {year}, mỗi thứ trong tuần thu được bao nhiêu?"],
     "SELECT d.day_name_vi, sum(f.total_amount) AS revenue FROM fact_orders f JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND d.year = {year} AND d.month = {month} GROUP BY d.day_name_vi ORDER BY revenue DESC;",
     {"month": MONTHS}),
    ("active_products_category", ["Có bao nhiêu sản phẩm {category_vi} đang bán?", "Đếm sản phẩm {category_vi} còn kinh doanh."],
     "SELECT count(*) FROM dim_product WHERE is_active AND category = '{category}';", {"category": CATEGORY}),
    ("discount_category_month", ["Tổng tiền giảm giá cho hàng {category_vi} tháng {month}/{year}?", "Tháng {month} năm {year} đã giảm giá bao nhiêu cho sản phẩm {category_vi}?"],
     "SELECT sum(i.discount_amount) FROM fact_order_items i JOIN dim_product p ON i.product_sk = p.product_sk "
     "JOIN fact_orders f ON f.order_id = i.order_id JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND p.category = '{category}' AND d.year = {year} AND d.month = {month};",
     {"category": CATEGORY, "month": MONTHS}),
    ("completed_orders_device_city", ["Khách dùng {device_vi} đã có bao nhiêu đơn hoàn tất giao tới {city_vi}?", "Số đơn hoàn tất từ khách {device_vi} ở {city_vi}?"],
     "SELECT count(*) FROM fact_orders f JOIN dim_customer c ON f.customer_sk = c.customer_sk "
     "WHERE f.is_completed AND c.device_type = '{device}' AND f.shipping_city = '{city}';",
     {"device": DEVICE, "city": CITY}),
    ("top_customers_city", ["Top {n} khách chi tiêu nhiều nhất ở {city_vi}?", "{n} khách hàng tại {city_vi} mua nhiều tiền nhất là ai?"],
     "SELECT c.customer_id, sum(f.total_amount) AS spend FROM fact_orders f JOIN dim_customer c ON f.customer_sk = c.customer_sk "
     "WHERE f.is_completed AND f.shipping_city = '{city}' GROUP BY c.customer_id ORDER BY spend DESC, c.customer_id LIMIT {n};",
     {"city": CITY, "n": TOP_N}),
    ("items_per_order_month", ["Trung bình mỗi đơn hoàn tất tháng {month}/{year} có bao nhiêu sản phẩm?", "Số lượng hàng trung bình trên một đơn hoàn tất trong tháng {month} năm {year}?"],
     "SELECT round(sum(i.quantity)::numeric / count(DISTINCT f.order_id), 2) FROM fact_orders f "
     "JOIN fact_order_items i ON i.order_id = f.order_id JOIN dim_date d ON f.date_sk = d.date_sk "
     "WHERE f.is_completed AND d.year = {year} AND d.month = {month};", {"month": MONTHS}),
]


def expand(template):
    """Every parameter combination of one template, as (params, Vietnamese-label options)."""
    name, questions, sql, space = template
    keys = list(space)
    for values in itertools.product(*(list(space[k]) for k in keys)):
        params = dict(zip(keys, values), year=YEAR)
        labels = {f"{k}_vi": space[k][params[k]] for k in keys if isinstance(space[k], dict)}
        yield params, labels


def render(text, params, labels, choice):
    """Fill a question or SQL with params and one Vietnamese label per dictionary parameter."""
    return text.format(**params, **{k: v[choice % len(v)] for k, v in labels.items()})


def build(seed=42, eval_fraction=0.2):
    """Return (train, eval): eval holds whole parameter combinations unseen in train, from every template."""
    rng = random.Random(seed)
    train, evaluation = [], []
    for template in TEMPLATES:
        name, questions, sql, _ = template
        combos = list(expand(template))
        rng.shuffle(combos)
        n_eval = max(1, round(len(combos) * eval_fraction))
        for index, (params, labels) in enumerate(combos):
            gold = render(sql, params, labels, 0)
            if index < n_eval:
                question = render(questions[rng.randrange(len(questions))], params, labels, rng.randrange(3))
                evaluation.append({"template": name, "question": question, "sql": gold})
                continue
            # Mỗi tổ hợp train dùng mọi cách hỏi, mỗi cách hỏi chọn một nhãn tiếng Việt khác nhau.
            for variant, text in enumerate(questions):
                question = render(text, params, labels, variant + index)
                train.append({"messages": [{"role": "system", "content": SYSTEM_PROMPT},
                                           {"role": "user", "content": question},
                                           {"role": "assistant", "content": gold}]})
    rng.shuffle(train)
    return train, evaluation


def main():
    """Write train.jsonl and eval.jsonl."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    train, evaluation = build(args.seed)
    args.out.mkdir(parents=True, exist_ok=True)
    for name, rows in (("train.jsonl", train), ("eval.jsonl", evaluation)):
        with (args.out / name).open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(json.dumps({"train": len(train), "eval": len(evaluation), "templates": len(TEMPLATES)}))


if __name__ == "__main__":
    main()
