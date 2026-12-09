"""Website clickstream generated around the real orders.

Olist has no web events, so we generate them, tied to the orders replayed
each day so the funnel always reconciles with sales:

* **Converting sessions:** one per order placed that day. Landing page, a
  view and an add-to-cart for each product actually bought, checkout, then a
  ``purchase`` event carrying the real ``order_id`` at the real purchase time.
* **Browsing sessions:** sized so about ``conversion_rate`` of all sessions
  convert. Product views favour products that really sell more; some add to
  cart, and some of those start checkout and abandon it. They never purchase.

Every session has a channel (``utm_source``/``utm_medium``) and a device.
Email and direct traffic convert better than paid social, as they usually do.
About 15% of sessions come from a newer app version that sends
``schema_version`` 2 with an extra ``app_version`` field.

Business timestamps are simulated local time, like the store database.

``scale`` samples the *browsing* traffic only (0.1 keeps 10%); converting
sessions are never sampled, so purchases always match orders exactly.

Delivery problems (duplicated and late events) are applied by the shared
fault injector and recorded in the truth ledger. ``FileSink`` writes what's
delivered as gzipped JSON Lines in the layout the data lake will use::

    <root>/dt=2026-09-03/hour=14/events-2026-09-03-14.json.gz
    <root>/dt=2026-09-05/hour=00/late-from-2026-09-03.json.gz
"""

import gzip
import io
import json
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from desim import FaultInjector, FaultSpec, deterministic_uuid
from retail.timeline import shift_frames

SCENARIO = "retail-clickstream"
SCHEMA_V2_SHARE = 0.15
APP_VERSION = "5.2.0"

# (utm_source, utm_medium): share of browsing sessions, relative conversion
CHANNELS: dict[tuple[str, str], tuple[float, float]] = {
    ("google", "cpc"): (0.30, 1.0),
    ("google", "organic"): (0.25, 1.0),
    ("direct", "none"): (0.20, 1.5),
    ("facebook", "paid_social"): (0.12, 0.6),
    ("email", "newsletter"): (0.08, 2.0),
    ("instagram", "organic_social"): (0.05, 0.6),
}
DEVICES = {"mobile": 0.60, "desktop": 0.35, "tablet": 0.05}

FAULTS = {
    "events": FaultInjector(
        [FaultSpec("duplicate", 0.01), FaultSpec("delay", 0.01, {"max_days": 2})]
    )
}

Rows = list[dict[str, Any]]


def _weights(values: Mapping[Any, float]) -> tuple[list[Any], np.ndarray]:
    keys = list(values)
    w = np.array([values[k] for k in keys], dtype=float)
    return keys, w / w.sum()


@dataclass
class Clickstream:
    """The clickstream scenario for ``desim.simulate_day``."""

    data: dict[str, pl.DataFrame]
    conversion_rate: float = 0.025
    scale: float = 1.0
    name: str = SCENARIO
    keys: Mapping[str, str] = field(
        default_factory=lambda: {"sessions": "session_id", "events": "event_id"}
    )

    @classmethod
    def from_olist(cls, olist: dict[str, pl.DataFrame], offset_days: int, scale: float = 1.0):
        """Build from raw Olist, shifted into simulated time like the store."""
        return cls(shift_frames(olist, timedelta(days=offset_days)), scale=scale)

    def __post_init__(self) -> None:
        if not 0 < self.conversion_rate < 1:
            raise ValueError("conversion_rate must be between 0 and 1")
        if not 0 < self.scale <= 1:
            raise ValueError("scale must be in (0, 1]")
        popularity = self.data["order_items"].group_by("product_id").len().sort("product_id")
        self.products = popularity["product_id"].to_list()
        counts = popularity["len"].to_numpy().astype(float) + 1.0
        self.product_cdf = np.cumsum(counts / counts.sum())

        browse = {k: share for k, (share, _) in CHANNELS.items()}
        buy = {k: share * lift for k, (share, lift) in CHANNELS.items()}
        self.browse_channels, self.browse_channel_p = _weights(browse)
        self.buy_channels, self.buy_channel_p = _weights(buy)
        self.devices, self.device_p = _weights(DEVICES)

        self.orders = (
            self.data["orders"]
            .select("order_id", "customer_id", "order_purchase_timestamp")
            .join(
                self.data["customers"].select("customer_id", "customer_unique_id"),
                on="customer_id",
                how="left",
            )
        )
        self.items = self.data["order_items"].select("order_id", "order_item_id", "product_id")

    def generate(self, day: date, rng: np.random.Generator) -> dict[str, Rows]:
        start = datetime.combine(day, time.min)
        end = start + timedelta(days=1)
        orders = self.orders.filter(
            (pl.col("order_purchase_timestamp") >= start)
            & (pl.col("order_purchase_timestamp") < end)
        ).sort("order_purchase_timestamp", "order_id")
        items = (
            self.items.join(orders.select("order_id"), on="order_id", how="semi")
            .sort("order_id", "order_item_id")
            .group_by("order_id", maintain_order=True)
            .agg(pl.col("product_id").unique(maintain_order=True))
        )
        products_by_order = dict(items.iter_rows())

        sessions: Rows = []
        events: Rows = []
        for order in orders.iter_rows(named=True):
            self._converting(order, products_by_order.get(order["order_id"], []), start, rng,
                             sessions, events)  # fmt: skip

        n_orders = orders.height
        expected = n_orders * (1 / self.conversion_rate - 1) * self.scale
        purchase_times = orders["order_purchase_timestamp"].to_list()
        for _ in range(int(rng.poisson(expected)) if n_orders else 0):
            self._browsing(purchase_times, start, end, rng, sessions, events)

        events.sort(key=lambda e: (e["event_ts"], e["event_id"]))
        return {"sessions": sessions, "events": events}

    def _session(self, rng, channels, channel_p, converting: bool) -> dict[str, Any]:
        source, medium = channels[int(rng.choice(len(channels), p=channel_p))]
        return {
            "session_id": str(deterministic_uuid(rng)),
            "anonymous_id": str(deterministic_uuid(rng)),
            "utm_source": source,
            "utm_medium": medium,
            "device": self.devices[int(rng.choice(len(self.devices), p=self.device_p))],
            "schema_version": 2 if rng.random() < SCHEMA_V2_SHARE else 1,
            "converting": converting,
        }

    def _event(self, rng, session, event_type, ts, page, **extra) -> dict[str, Any]:
        event = {
            "event_id": str(deterministic_uuid(rng)),
            "event_type": event_type,
            "event_ts": ts,
            "session_id": session["session_id"],
            "anonymous_id": session["anonymous_id"],
            "customer_unique_id": None,
            "product_id": None,
            "order_id": None,
            "page": page,
            "device": session["device"],
            "utm_source": session["utm_source"],
            "utm_medium": session["utm_medium"],
            "schema_version": session["schema_version"],
        }
        if session["schema_version"] == 2:
            event["app_version"] = APP_VERSION
        event.update(extra)
        return event

    def _converting(self, order, products, day_start, rng, sessions, events) -> None:
        session = self._session(rng, self.buy_channels, self.buy_channel_p, converting=True)
        bought = order["order_purchase_timestamp"]
        duration = timedelta(seconds=float(np.clip(rng.lognormal(np.log(600), 0.6), 60, 3600)))
        first = max(day_start, bought - duration)
        steps = [("page_view", "/", {})]
        for product_id in products:
            steps.append(("product_view", f"/p/{product_id}", {"product_id": product_id}))
            steps.append(("add_to_cart", f"/p/{product_id}", {"product_id": product_id}))
        steps.append(("checkout_start", "/checkout", {}))
        gap = (bought - first) / len(steps)
        for i, (event_type, page, extra) in enumerate(steps):
            if event_type == "checkout_start":
                extra = {"customer_unique_id": order["customer_unique_id"]}
            events.append(self._event(rng, session, event_type, first + gap * i, page, **extra))
        events.append(
            self._event(
                rng, session, "purchase", bought, "/checkout/done",
                customer_unique_id=order["customer_unique_id"], order_id=order["order_id"],
            )
        )  # fmt: skip
        sessions.append({**session, "order_id": order["order_id"], "started_at": first})

    def _browsing(self, purchase_times, day_start, day_end, rng, sessions, events) -> None:
        session = self._session(rng, self.browse_channels, self.browse_channel_p, converting=False)
        anchor = purchase_times[int(rng.integers(len(purchase_times)))]
        offset = timedelta(seconds=float(rng.normal(0, 5400)))
        ts = min(max(anchor + offset, day_start), day_end - timedelta(minutes=30))
        started = ts
        n_views = min(int(rng.geometric(0.4)), 10)
        page = "/" if rng.random() < 0.5 else "/search"
        session_events = [self._event(rng, session, "page_view", ts, page)]
        viewed = []
        for _ in range(n_views):
            ts += timedelta(seconds=float(np.clip(rng.lognormal(np.log(45), 0.7), 5, 600)))
            pick = int(np.searchsorted(self.product_cdf, rng.random(), side="right"))
            product_id = self.products[min(pick, len(self.products) - 1)]
            viewed.append(product_id)
            session_events.append(
                self._event(rng, session, "product_view", ts, f"/p/{product_id}",
                            product_id=product_id)
            )  # fmt: skip
        carted = rng.random() < 0.10
        checkout = carted and rng.random() < 0.25
        if carted:
            ts += timedelta(seconds=float(rng.uniform(5, 60)))
            session_events.append(
                self._event(rng, session, "add_to_cart", ts, f"/p/{viewed[-1]}",
                            product_id=viewed[-1])
            )  # fmt: skip
        if checkout:
            ts += timedelta(seconds=float(rng.uniform(20, 180)))
            session_events.append(self._event(rng, session, "checkout_start", ts, "/checkout"))
        events.extend(e for e in session_events if e["event_ts"] < day_end)
        sessions.append({**session, "order_id": None, "started_at": started})


def delivered_files(rows: Rows, arrives: date) -> dict[str, Rows]:
    """Group a day's delivered events into files, by arrival hour.

    On-time events land in the hour they happened. Late events land in the
    first hour of the day they arrive, in a file named after the day they
    happened. Keys are ``dt=<day>/hour=<hh>/<name>.json.gz``.
    """
    files: dict[str, Rows] = defaultdict(list)
    for row in rows:
        happened = row["event_ts"]
        if happened.date() == arrives:
            hour = f"{happened.hour:02d}"
            name = f"events-{arrives.isoformat()}-{hour}.json.gz"
        else:
            hour = "00"
            name = f"late-from-{happened.date().isoformat()}.json.gz"
        files[f"dt={arrives.isoformat()}/hour={hour}/{name}"].append(row)
    return files


def gz_lines(rows: Rows) -> bytes:
    """Events sorted and written as gzipped JSON Lines, byte-for-byte reproducible."""
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as gz:
        for row in sorted(rows, key=lambda e: (e["event_ts"], e["event_id"])):
            line = json.dumps(row, default=_json_default, sort_keys=True) + "\n"
            gz.write(line.encode("utf-8"))
    return buffer.getvalue()


class FileSink:
    """Writes delivered events as gzipped JSON Lines in a local folder.

    File names are deterministic and files are written in full, so
    regenerating a day rewrites the same files with the same bytes.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def write(self, entity: str, rows: Rows, arrives: date) -> None:
        if entity != "events" or not rows:
            return  # sessions are truth only; the website emits events
        for key, file_rows in delivered_files(rows, arrives).items():
            path = self.root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_bytes(gz_lines(file_rows))
            tmp.replace(path)


class StoreSink:
    """Writes the same files into the lake's raw landing (a folder or S3).

    ``store`` is opened at the landing root, e.g. ``s3://bucket/raw/clickstream``.
    """

    def __init__(self, store) -> None:
        self.store = store

    def write(self, entity: str, rows: Rows, arrives: date) -> None:
        if entity != "events" or not rows:
            return
        for key, file_rows in delivered_files(rows, arrives).items():
            self.store.put(key, gz_lines(file_rows))


def _json_default(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"cannot write {type(value).__name__} to the clickstream")


def read_events(root: str | Path) -> Rows:
    """Read every delivered event under ``root`` (for tests and checks)."""
    rows: Rows = []
    for path in sorted(Path(root).rglob("*.json.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            rows.extend(json.loads(line) for line in fh if line.strip())
    return rows
