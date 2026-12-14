"""Kiểm thử benchmark skew: mọi mode cho cùng kết quả và khóa skew đúng là shipping_city.

Chạy: spark-submit --master local[2] tests_spark/test_bench.py
"""
import os
import unittest

from pyspark.sql import SparkSession

from spark_jobs.bench_offline import MODES, find_hot_keys, key_distribution, workload


def new_spark():
    """SparkSession cục bộ, broadcast tắt để mode không-broadcast thật sự shuffle."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return (SparkSession.builder.master("local[2]").appName("EDAI-bench-tests")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


class BenchWorkloadTests(unittest.TestCase):
    """Dữ liệu nhỏ có skew giống generator: 80% đơn ở một thành phố."""

    @classmethod
    def setUpClass(cls):
        """Dựng 1.000 đơn, mỗi đơn 2 dòng, 10 sản phẩm thuộc 3 danh mục."""
        cls.spark = new_spark()
        orders = [(i, "Ho Chi Minh" if i % 10 < 8 else ("Ha Noi" if i % 10 == 8 else "Da Nang"))
                  for i in range(1, 1001)]
        items = [(i * 10 + k, i, (i + k) % 10 + 1, 1000 * k + i) for i in range(1, 1001) for k in (1, 2)]
        products = [(p, ["electronics", "fashion", "home"][p % 3]) for p in range(1, 11)]
        cls.orders = cls.spark.createDataFrame(orders, "order_id long, shipping_city string")
        cls.items = cls.spark.createDataFrame(items, "order_item_id long, order_id long, product_id long, line_amount long")
        cls.products = cls.spark.createDataFrame(products, "product_id long, category string")
        cls.expected_total = sum(row[3] for row in items)

    @classmethod
    def tearDownClass(cls):
        """Dừng Spark."""
        cls.spark.stop()

    def run_mode(self, mode):
        """Kết quả của một mode, sắp xếp để so sánh."""
        hot = find_hot_keys(self.items, self.orders, 1)
        rows = workload(mode, self.items, self.orders, self.products, hot, 4).collect()
        return sorted((r["shipping_city"], r["category"], int(r["revenue"]), r["lines"],
                       round(r["share_of_city"], 9)) for r in rows)

    def test_skew_key_is_shipping_city(self):
        """Phân bố khóa phản ánh skew 80% và khóa nóng là TP.HCM."""
        distribution = key_distribution(self.items, self.orders)
        self.assertAlmostEqual(distribution["Ho Chi Minh"], 0.8, places=2)
        self.assertEqual(find_hot_keys(self.items, self.orders, 1), ["Ho Chi Minh"])

    def test_all_modes_return_identical_results(self):
        """Tối ưu không được làm đổi kết quả: mọi mode cùng doanh thu, số dòng và tỷ trọng."""
        baseline = self.run_mode("baseline")
        self.assertEqual(sum(r[2] for r in baseline), self.expected_total)
        self.assertEqual(sum(r[3] for r in baseline), 2000)
        for mode in MODES[1:]:
            with self.subTest(mode=mode):
                self.assertEqual(self.run_mode(mode), baseline)

    def test_shares_sum_to_one_per_city(self):
        """Tỷ trọng các danh mục trong mỗi thành phố cộng lại bằng 1."""
        totals = {}
        for city, _, _, _, share in self.run_mode("salting"):
            totals[city] = totals.get(city, 0) + share
        for city, total in totals.items():
            self.assertAlmostEqual(total, 1.0, places=9, msg=city)


if __name__ == "__main__":
    unittest.main()
