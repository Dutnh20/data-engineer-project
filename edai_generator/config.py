"""Load, validate and fingerprint a reproducible generator configuration."""

from dataclasses import asdict, dataclass
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path

from . import __version__

# How buyers behave without drift. Config.drift overrides any of these from its start_day on.
BEHAVIOUR = {"loyal_order_share": 0.6, "completed_fraction": 0.85, "quantity_multiplier": 1}
# completed_fraction stops at 0.95 because 5 % of the orders stay pending.
DRIFT_BOUNDS = {"loyal_order_share": (0, 1), "completed_fraction": (0, 0.95), "quantity_multiplier": (1, 10)}


@dataclass(frozen=True)
class Config:
    """Counts, distributions and a physical-byte stopping condition for one run."""

    seed: int = 42
    customers: int = 2000
    products: int = 1000
    orders: int = 12000
    target_gb: float | None = None
    batch_orders: int = 1000
    dimension_batch: int = 20000
    start_ts: str = "2025-01-01T00:00:00+00:00"
    history_days: int = 180
    order_interval_seconds: float = 1.0
    schema_change_after_order: int = 6000
    offline_duplicate_fraction: float = 0.02
    stream_duplicate_fraction: float = 0.015
    late_mobile_fraction: float = 0.15
    late_min_seconds: int = 300
    late_max_seconds: int = 600
    customer_change_fraction: float = 0.05
    compression: str = "zstd"
    min_free_gb: float = 0.25
    drift: dict | None = None  # {"start_day": <day of the history>, <BEHAVIOUR key>: <new value>, ...}

    def validate(self):
        """Reject impossible counts/rates before writing any files."""
        if type(self.seed) is not int:
            raise ValueError("seed must be an integer")
        for name in ("late_min_seconds", "late_max_seconds"):
            if type(getattr(self, name)) is not int:
                raise ValueError(f"{name} must be an integer")
        for name in ("order_interval_seconds", "offline_duplicate_fraction", "stream_duplicate_fraction",
                     "late_mobile_fraction", "customer_change_fraction", "min_free_gb"):
            value = getattr(self, name)
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"{name} must be a finite number")
        if self.target_gb is not None and (type(self.target_gb) not in (int, float)
                                           or not math.isfinite(self.target_gb)):
            raise ValueError("target_gb must be a finite number or null")
        if not isinstance(self.start_ts, str) or not isinstance(self.compression, str):
            raise ValueError("start_ts and compression must be strings")
        for name in ("customers", "products", "orders", "batch_orders", "dimension_batch",
                     "history_days", "schema_change_after_order"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.customers < 10 or self.products < 4:
            raise ValueError("Use at least 10 customers and 4 products")
        if self.orders <= self.schema_change_after_order:
            raise ValueError("orders must exceed schema_change_after_order to create both schemas")
        for name in ("offline_duplicate_fraction", "stream_duplicate_fraction"):
            if not 0 < getattr(self, name) < 0.5:
                raise ValueError(f"{name} must be between 0 and 0.5")
        if not 0 < self.late_mobile_fraction < 1:
            raise ValueError("late_mobile_fraction must be between 0 and 1")
        if not 0 < self.late_min_seconds <= self.late_max_seconds:
            raise ValueError("Invalid late-arrival bounds")
        if self.target_gb is not None and self.target_gb <= 0:
            raise ValueError("target_gb must be positive, or null for a row-count run")
        if self.order_interval_seconds <= 0 or self.min_free_gb < 0:
            raise ValueError("Invalid time interval or free-space setting")
        if not math.isfinite(self.order_interval_seconds) or self.order_interval_seconds >= self.history_days * 86400:
            raise ValueError("order_interval_seconds must be finite and shorter than history_days")
        if not 0 <= self.customer_change_fraction <= 1:
            raise ValueError("customer_change_fraction must be between 0 and 1")
        if self.compression not in ("zstd", "snappy", "NONE"):
            raise ValueError("compression must be zstd, snappy or NONE")
        if datetime.fromisoformat(self.start_ts).utcoffset() is None:
            raise ValueError("start_ts must have a timezone")
        if self.drift is not None:
            self._validate_drift()
        return self

    def _validate_drift(self):
        """Drift needs a start day inside the history and at least one known behaviour within its bounds."""
        if not isinstance(self.drift, dict) or "start_day" not in self.drift or len(self.drift) < 2:
            raise ValueError("drift must be an object with start_day and at least one changed behaviour")
        unknown = set(self.drift) - {"start_day", *DRIFT_BOUNDS}
        if unknown:
            raise ValueError(f"drift has unknown keys {sorted(unknown)}; allowed: {sorted(DRIFT_BOUNDS)}")
        day = self.drift["start_day"]
        if type(day) is not int or not 0 <= day < self.history_days:
            raise ValueError("drift.start_day must be an integer day inside history_days")
        for name, (low, high) in DRIFT_BOUNDS.items():
            value = self.drift.get(name, low)
            if type(value) not in (int, float) or not low <= value <= high:  # NaN fails the comparison
                raise ValueError(f"drift.{name} must be a number between {low} and {high}")

    def behaviour(self, seconds):
        """Buyer behaviour `seconds` after start_ts: the baseline, or the drifted one from drift.start_day on."""
        if self.drift and seconds >= self.drift["start_day"] * 86400:
            return {**BEHAVIOUR, **self.drift}
        return BEHAVIOUR

    def to_dict(self):
        """Return a JSON-compatible configuration. `drift` appears only when set, so the fingerprint of runs
        published before this option existed stays the same."""
        body = asdict(self)
        if self.drift is None:
            del body["drift"]
        return body

    def fingerprint(self):
        """Bind checkpoints to configuration and generator version."""
        body = json.dumps({"generator_version": __version__, **self.to_dict()}, sort_keys=True)
        return hashlib.sha256(body.encode()).hexdigest()

    @property
    def target_bytes(self):
        """Use decimal GB: 100 GB = 100,000,000,000 actual Parquet bytes."""
        return None if self.target_gb is None else int(self.target_gb * 1_000_000_000)

    @property
    def minimum_span_seconds(self):
        """Time covered before the first wrap by the minimum configured orders.

        Lịch thay đổi khách hàng cố định theo config, không phụ thuộc số batch
        đã chạy. Vì vậy resume không làm thay đổi lịch sử đã sinh.
        """
        first_cycle_last = math.ceil(self.history_days * 86400 / self.order_interval_seconds) - 1
        return min(self.orders - 1, first_cycle_last) * self.order_interval_seconds


def load_config(path):
    """Read JSON; unknown keys intentionally fail rather than being ignored."""
    return Config(**json.loads(Path(path).read_text(encoding="utf-8-sig"))).validate()
