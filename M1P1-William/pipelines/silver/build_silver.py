"""Silver: payload Bronze -> tabel Silver yang bertipe, tervalidasi, dan bebas duplikat.

Per sumber: setiap baris Bronze divalidasi (yang tidak valid masuk silver.rejected_records beserta alasannya),
baris valid di-dedup, lalu disisipkan. Reject dilakukan sebelum dedup, supaya dedup hanya memilih dari versi yang
valid. Tabel induk dibangun sebelum anaknya agar require_reference sudah mengenal kunci yang diterima.
Silver dibangun ulang penuh setiap run. rejected_records tidak dikosongkan, jadi status tinjauannya tetap.
Identitas baris per sumber, dihitung per baris Bronze: rows_in = rows_accepted + rows_rejected + rows_deduplicated.
"""

from __future__ import annotations

import json
import logging
import time
from collections import Counter
from datetime import date
from decimal import Decimal

from pipelines.common import log_phase
from pipelines.silver.rules import Reject, dedupe_latest, non_negative, normalize_status, quarantine, \
    require_reference, to_utc

log = logging.getLogger(__name__)

ENTITY_TABLES = (
    "cities", "sales_channels", "stores", "customers", "customer_profiles", "customer_addresses", "products",
    "product_categories", "promotions", "orders", "order_items", "order_promotions", "inventory_snapshots",
    "campaign_spend", "payment_events", "refund_events", "return_events", "support_events", "web_events", "payments",
)
CHUNK = 500  # baris per statement INSERT


# ---------- Helper nilai: kembalikan nilai bersih atau lempar Reject ----------
def _text(p: dict, field: str) -> str:
    value = p.get(field)
    if value is None or not str(value).strip():
        raise Reject(f"missing_{field}")
    return str(value).strip()


def _money(p: dict, field: str) -> Decimal:
    if p.get(field) is None:
        raise Reject(f"missing_{field}")
    return Decimal(str(non_negative(p[field], field))).quantize(Decimal("0.01"))


def _quantity(p: dict, field: str, *, allow_zero: bool) -> int:
    if p.get(field) is None:
        raise Reject(f"missing_{field}")
    number = non_negative(p[field], field, allow_zero=allow_zero)
    if not number.is_integer():
        raise Reject(f"{field}_not_integer", str(p[field]))
    return int(number)


def _date(p: dict, field: str) -> date:
    value = _text(p, field)
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise Reject("bad_timestamp", f"{field}={value}") from None


def _ts(p: dict, field: str):
    if p.get(field) is None:
        raise Reject(f"missing_{field}")
    return to_utc(p[field])  # semua timestamp sumber punya offset, jadi zona tidak diasumsikan


_status_seen: Counter = Counter()  # (field, nilai raw, kanonik atau None) untuk sumber yang sedang dibaca; ditulis ke log oleh Source.parse


def _status(p: dict, field: str, allowed: tuple[str, ...]) -> str:
    raw = p.get(field)
    try:
        canonical = normalize_status(raw, {a.lower(): a for a in allowed})
    except Reject:
        _status_seen[(field, raw, None)] += 1
        raise Reject("unknown_status", f"{field}={raw}") from None
    _status_seen[(field, raw, canonical)] += 1
    return canonical


def _log_status(source: str) -> None:
    """Satu baris log per field status: nilai kanonik, nilai yang diubah trim/huruf, dan nilai tak dikenal yang ditolak."""
    for field in sorted({f for f, _, _ in _status_seen}):
        seen = [(raw, canon, n) for (f, raw, canon), n in _status_seen.items() if f == field]
        result = Counter()
        for _, canon, n in seen:
            result[canon or "ditolak unknown_status"] += n
        same = sum(n for raw, canon, n in seen if raw == canon)
        changed = [f"{raw!r} -> {canon} {n}" for raw, canon, n in seen if canon and raw != canon]
        unknown = [f"{raw!r} {n}" for raw, canon, n in seen if canon is None]
        log.info("normalisasi %s.%s: %s baris | sudah kanonik %s, diubah (trim/huruf) %s, tidak dikenal %s | hasil %s",
                 source, field, sum(result.values()), same, ", ".join(changed) or "0", ", ".join(unknown) or "0",
                 dict(sorted(result.items())))


# ---------- Alur umum per sumber ----------
class Source:
    """Baris satu sumber Bronze yang menuju satu tabel Silver, beserta hitungan identitasnya."""

    def __init__(self, conn, run_id: str, name: str):
        self.conn, self.run_id, self.name = conn, run_id, name
        self.rows: list[dict] = []
        self._start = time.perf_counter()
        self.stats = {"rows_in": 0, "rows_accepted": 0, "rows_rejected": 0, "rows_deduplicated": 0}

    def parse(self, parser) -> "Source":
        """Validasi setiap baris Bronze sumber ini; baris tidak valid masuk karantina."""
        bronze = self.conn.execute(
            "SELECT source_file_id, line_no, source_record_id, payload::text FROM bronze.raw_records "
            "WHERE source_name = %s ORDER BY source_file_id, line_no", (self.name,)).fetchall()
        _status_seen.clear()
        for file_id, line_no, record_id, payload in bronze:
            self.stats["rows_in"] += 1
            try:
                row = parser(json.loads(payload))
            except Reject as exc:
                self._quarantine(file_id, line_no, record_id, exc)
                continue
            row.update(source_file_id=file_id, line_no=line_no, pipeline_run_id=self.run_id,
                       _record_id=record_id)
            self.rows.append(row)
        _log_status(self.name)
        return self

    def reject_where(self, rule) -> "Source":
        """Putaran kedua atas baris valid untuk aturan yang butuh sumber lain; rule(row) mengembalikan Reject atau None."""
        kept = []
        for row in self.rows:
            exc = rule(row)
            if exc is None:
                kept.append(row)
            else:
                self._quarantine(row["source_file_id"], row["line_no"], row["_record_id"], exc)
        self.rows = kept
        return self

    def save(self, table: str, key, order=lambda r: 0) -> list[dict]:
        """Dedup (order tertinggi; bila seri, line_no pertama) lalu sisipkan. Mengembalikan baris yang diterima."""
        kept, dropped = dedupe_latest(self.rows, key, order)
        self.stats["rows_deduplicated"] += len(dropped)
        self.stats["rows_accepted"] += len(kept)
        _insert(self.conn, table, [{k: v for k, v in r.items() if k != "_record_id"} for r in kept])
        log.info("%s -> silver.%s: %s (%.1f detik)", self.name, table, self.stats, time.perf_counter() - self._start)
        return kept

    def _quarantine(self, file_id, line_no, record_id, exc: Reject) -> None:
        quarantine(self.conn, self.run_id, self.name, file_id, line_no, exc, record_id)
        self.stats["rows_rejected"] += 1


def _insert(conn, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    columns = list(rows[0])
    for start in range(0, len(rows), CHUNK):
        chunk = rows[start:start + CHUNK]
        values = ",".join(["(" + ",".join(["%s"] * len(columns)) + ")"] * len(chunk))
        conn.execute(f"INSERT INTO silver.{table} ({', '.join(columns)}) VALUES {values}",
                     [row[c] for row in chunk for c in columns])


def _mark_active(rows: list[dict], key) -> None:
    """Temporal: is_active = versi dengan valid_from_utc terbaru per kunci."""
    latest: dict = {}
    for row in rows:
        k = key(row)
        if k not in latest or row["valid_from_utc"] > latest[k]:
            latest[k] = row["valid_from_utc"]
    for row in rows:
        row["is_active"] = row["valid_from_utc"] == latest[key(row)]


def _temporal(p: dict) -> dict:
    valid_to = _ts(p, "valid_to_utc") if p.get("valid_to_utc") is not None else None
    valid_from = _ts(p, "valid_from_utc")
    if valid_to is not None and valid_to <= valid_from:
        raise Reject("bad_validity_range", f"{p['valid_from_utc']}..{p['valid_to_utc']}")
    return {"valid_from_utc": valid_from, "valid_to_utc": valid_to}


# ---------- Master ----------
def _build_master(conn, run_id: str) -> tuple[list[dict], dict]:
    """Mengembalikan (statistik per sumber, kunci diterima per entitas) untuk cek referensi tabel anak."""
    keys: dict[str, set] = {}
    done: list[Source] = []

    def src(name):
        s = Source(conn, run_id, name)
        done.append(s)
        return s

    rows = src("city_reference").parse(lambda p: {
        "city_id": _text(p, "city_id"), "city_name": _text(p, "city_name"), "country": _text(p, "country"),
    }).save("cities", key=lambda r: r["city_id"])
    keys["city"] = {r["city_id"] for r in rows}

    rows = src("sales_channels").parse(lambda p: {
        "channel_id": _text(p, "channel_id"), "channel_name": _text(p, "channel_name"),
    }).save("sales_channels", key=lambda r: r["channel_id"])
    keys["channel"] = {r["channel_id"] for r in rows}

    rows = src("stores").parse(lambda p: {
        "store_id": _text(p, "store_id"), "store_name": _text(p, "store_name"),
        "location_type": _status(p, "location_type", ("physical", "non_physical")),
        "city_id": require_reference(_text(p, "city_id"), keys["city"], "city"),
    }).save("stores", key=lambda r: r["store_id"])
    keys["store"] = {r["store_id"] for r in rows}

    segments = ("consumer", "small_business", "enterprise")
    rows = src("customers").parse(lambda p: {
        "customer_id": _text(p, "customer_id"),
        "city_id": require_reference(_text(p, "city_id"), keys["city"], "city"),
        "customer_segment": _status(p, "customer_segment", segments),
        "created_at_utc": _ts(p, "created_at_utc"),
    }).save("customers", key=lambda r: r["customer_id"])
    keys["customer"] = {r["customer_id"] for r in rows}

    profiles = src("customer_profiles").parse(lambda p: {
        "customer_id": require_reference(_text(p, "customer_id"), keys["customer"], "customer"),
        **_temporal(p),
        "city_id": require_reference(_text(p, "city_id"), keys["city"], "city"),
        "customer_segment": _status(p, "customer_segment", segments),
    })
    _mark_active(profiles.rows, key=lambda r: r["customer_id"])
    profiles.save("customer_profiles", key=lambda r: (r["customer_id"], r["valid_from_utc"]))

    addresses = src("customer_addresses").parse(lambda p: {
        "address_id": _text(p, "address_id"),
        "customer_id": require_reference(_text(p, "customer_id"), keys["customer"], "customer"),
        "city_id": require_reference(_text(p, "city_id"), keys["city"], "city"),
        **_temporal(p),
    })
    _mark_active(addresses.rows, key=lambda r: r["customer_id"])
    addresses.save("customer_addresses", key=lambda r: r["address_id"])

    rows = src("products").parse(lambda p: {
        "product_id": _text(p, "product_id"), "sku": _text(p, "sku"), "product_name": _text(p, "product_name"),
        "unit_price": _money(p, "unit_price"),
    }).save("products", key=lambda r: r["product_id"])
    keys["product"] = {r["product_id"] for r in rows}

    categories = src("product_categories").parse(lambda p: {
        "product_id": require_reference(_text(p, "product_id"), keys["product"], "product"),
        **_temporal(p),
        "category_id": _text(p, "category_id"), "category_name": _text(p, "category_name"),
    })
    _mark_active(categories.rows, key=lambda r: r["product_id"])
    categories.save("product_categories", key=lambda r: (r["product_id"], r["valid_from_utc"]))

    def promotion(p):
        row = {
            "promotion_id": _text(p, "promotion_id"), "promotion_code": _text(p, "promotion_code"),
            "promotion_type": _status(p, "promotion_type", ("percentage", "fixed_amount")),
            "discount_rate": (Decimal(str(non_negative(p["discount_rate"], "discount_rate")))
                              if p.get("discount_rate") is not None else None),
            "start_date": _date(p, "start_date"), "end_date": _date(p, "end_date"),
        }
        if row["end_date"] < row["start_date"]:
            raise Reject("bad_validity_range", f"{row['start_date']}..{row['end_date']}")
        return row

    rows = src("promotions").parse(promotion).save("promotions", key=lambda r: r["promotion_id"])
    keys["promotion"] = {r["promotion_id"] for r in rows}

    return done, keys


# ---------- Transaksi ----------
def _build_transactions(conn, run_id: str, keys: dict) -> tuple[list[Source], set, set]:
    """Mengembalikan (sumber, id order diterima, id order ditolak). Baris yang merujuk ke order yang ditolak
    (item, promo, payment, refund, return, web event) ikut ditolak sebagai parent_order_rejected, contoh ORD-000011.
    Baris yang merujuk ke id order yang tidak pernah ada ditolak sebagai order_orphan.
    """
    def order(p):
        channel = require_reference(_text(p, "sales_channel"), keys["channel"], "sales_channel")
        store = p.get("store_id")
        if channel == "STORE" and store not in keys["store"]:
            raise Reject("store_id_mismatch", f"STORE store_id={store}")  # channel fisik wajib punya store yang dikenal
        if channel != "STORE" and store is not None:
            raise Reject("store_id_mismatch", f"{channel} store_id={store}")
        return {
            "order_id": _text(p, "order_id"),
            "customer_id": require_reference(_text(p, "customer_id"), keys["customer"], "customer"),
            "sales_channel": channel, "store_id": store,
            "status": _status(p, "status", ("PLACED", "CONFIRMED", "FULFILLED", "RETURNED", "CANCELLED")),
            "shipping_revenue": _money(p, "shipping_revenue"),
            "ordered_at_utc": _ts(p, "ordered_at_utc"), "updated_at_utc": _ts(p, "updated_at_utc"),
        }

    orders = Source(conn, run_id, "orders").parse(order)
    items = Source(conn, run_id, "order_items").parse(lambda p: {
        "order_item_id": _text(p, "order_item_id"), "order_id": _text(p, "order_id"),
        "product_id": require_reference(_text(p, "product_id"), keys["product"], "product"),
        "quantity": _quantity(p, "quantity", allow_zero=False),
        "unit_price": _money(p, "unit_price"), "item_discount_amount": _money(p, "item_discount_amount"),
    })

    promos = Source(conn, run_id, "order_promotions").parse(lambda p: {
        "order_id": _text(p, "order_id"),
        "promotion_id": require_reference(_text(p, "promotion_id"), keys["promotion"], "promotion"),
        "discount_amount": _money(p, "discount_amount"),
    })

    # Order yang semua itemnya ditolak tidak bisa dinilai, jadi ditolak sebelum dedup.
    with_items = {r["order_id"] for r in items.rows}
    orders.reject_where(lambda r: None if r["order_id"] in with_items
                        else Reject("order_without_valid_items", r["order_id"]))
    # Diskon lebih besar dari nilai order (item - diskon item - promo + ongkir < 0): pembayarannya 0, sehingga
    # net_revenue di Gold akan negatif. Order ditolak beserta anaknya.
    value: dict[str, Decimal] = {}
    for r in {r["order_item_id"]: r for r in items.rows}.values():
        value[r["order_id"]] = value.get(r["order_id"], Decimal(0)) + r["quantity"] * r["unit_price"] - r["item_discount_amount"]
    for r in {(r["order_id"], r["promotion_id"]): r for r in promos.rows}.values():
        if r["order_id"] in value:
            value[r["order_id"]] -= r["discount_amount"]
    orders.reject_where(lambda r: None if value[r["order_id"]] + r["shipping_revenue"] >= 0
                        else Reject("order_value_negative", f"{r['order_id']} value={value[r['order_id']] + r['shipping_revenue']}"))
    accepted = {r["order_id"] for r in orders.save("orders", key=lambda r: r["order_id"],
                                                   order=lambda r: r["updated_at_utc"])}
    raw_ids = {i for (i,) in conn.execute(
        "SELECT DISTINCT payload->>'order_id' FROM bronze.raw_records WHERE source_name = 'orders'").fetchall()}
    rejected = raw_ids - accepted

    def order_ref(row):
        if row["order_id"] in rejected:
            return Reject("parent_order_rejected", row["order_id"])
        if row["order_id"] not in accepted:
            return Reject("order_orphan", row["order_id"])
        return None

    items.reject_where(order_ref).save("order_items", key=lambda r: r["order_item_id"])
    promos.reject_where(order_ref).save("order_promotions", key=lambda r: (r["order_id"], r["promotion_id"]))
    # Ditandai, tidak ditolak: potongan promo tetap ada di pembayaran walaupun tanggal order di luar masa promo.
    conn.execute(
        "UPDATE silver.order_promotions op SET within_validity = "
        "(o.ordered_at_utc AT TIME ZONE 'UTC')::date BETWEEN p.start_date AND p.end_date "
        "FROM silver.orders o, silver.promotions p WHERE o.order_id = op.order_id AND p.promotion_id = op.promotion_id")

    inventory = Source(conn, run_id, "inventory_snapshots").parse(lambda p: {
        "product_id": require_reference(_text(p, "product_id"), keys["product"], "product"),
        "location_id": require_reference(_text(p, "location_id"), keys["store"], "location"),
        "snapshot_date": _date(p, "snapshot_date"),
        "available_quantity": _quantity(p, "available_quantity", allow_zero=True),
        "reserved_quantity": _quantity(p, "reserved_quantity", allow_zero=True),
        "unit_cost": _money(p, "unit_cost"),
    })
    inventory.save("inventory_snapshots", key=lambda r: (r["product_id"], r["location_id"], r["snapshot_date"]))

    spend = Source(conn, run_id, "campaign_spend").parse(lambda p: {
        "spend_date": _date(p, "spend_date"), "campaign_id": _text(p, "campaign_id"),
        "channel": require_reference(_text(p, "channel"), keys["channel"], "channel"),
        "spend_amount": _money(p, "spend_amount"),
    })
    spend.save("campaign_spend", key=lambda r: (r["spend_date"], r["campaign_id"], r["channel"]))

    return [orders, items, promos, inventory, spend], accepted, rejected


# ---------- Event dan status payment ----------
def _event(p: dict, types: tuple[str, ...]) -> tuple[dict, dict]:
    """Kolom event yang umum, ditambah payload bersarang untuk field khusus tiap sumber."""
    inner = p.get("payload")
    if not isinstance(inner, dict):
        raise Reject("missing_payload")
    return {
        "event_id": _text(p, "event_id"), "event_type": _status(p, "event_type", types),
        "occurred_at_utc": _ts(p, "occurred_at_utc"), "ingested_at_utc": _ts(p, "ingested_at_utc"),
    }, inner


def _build_events(conn, run_id: str, keys: dict, accepted: set, rejected: set) -> list[Source]:
    """Lima tabel event (satu baris per event_id; duplikatnya selalu identik) dan silver.payments."""
    def order_ref(row):
        if row["order_id"] in rejected:
            return Reject("parent_order_rejected", row["order_id"])
        return None if row["order_id"] in accepted else Reject("order_orphan", row["order_id"])

    def payment(p):
        row, inner = _event(p, ("PAYMENT_AUTHORIZED", "PAYMENT_CAPTURED", "PAYMENT_FAILED"))
        return {**row, "payment_id": _text(inner, "payment_id"), "order_id": _text(inner, "order_id"),
                "amount": _money(inner, "amount")}

    payments = Source(conn, run_id, "payment_events").parse(payment).reject_where(order_ref)
    captured = {r["order_id"] for r in payments.rows if r["event_type"] == "PAYMENT_CAPTURED"}
    payments.save("payment_events", key=lambda r: r["event_id"])

    def needs_capture(code):
        # Tidak ada uang yang di-capture, jadi refund atau return pada order ini tidak mungkin terjadi (254 order refund, 173 order return).
        return lambda r: order_ref(r) or (None if r["order_id"] in captured else Reject(code, r["order_id"]))

    def refund(p):
        row, inner = _event(p, ("REFUND_ISSUED", "REFUND_COMPLETED"))
        return {**row, "refund_id": _text(inner, "refund_id"), "order_id": _text(inner, "order_id"),
                "amount": _money(inner, "amount")}

    refunds = Source(conn, run_id, "refund_events").parse(refund)
    refunds.reject_where(needs_capture("refund_on_failed_payment")).save("refund_events", key=lambda r: r["event_id"])

    def return_(p):
        row, inner = _event(p, ("RETURN_REQUESTED", "RETURN_RECEIVED", "RETURN_CLOSED"))
        return {**row, "return_id": _text(inner, "return_id"), "order_id": _text(inner, "order_id")}

    returns = Source(conn, run_id, "return_events").parse(return_)
    returns.reject_where(needs_capture("return_on_failed_payment"))
    # Status order adalah snapshot yang tidak diperbarui sekitar sehari setelah order. Return pada order PLACED atau
    # CONFIRMED tetap diterima bila barangnya kembali (RECEIVED atau CLOSED membuktikan barang sudah dikirim). Return
    # yang berhenti di REQUESTED tidak punya bukti itu, jadi dikarantina. Status order tidak pernah diubah.
    unfulfilled = {oid for (oid,) in conn.execute(
        "SELECT order_id FROM silver.orders WHERE status IN ('PLACED', 'CONFIRMED')").fetchall()}
    received = {r["order_id"] for r in returns.rows if r["event_type"] in ("RETURN_RECEIVED", "RETURN_CLOSED")}
    returns.reject_where(lambda r: Reject("return_before_fulfillment", r["order_id"])
                         if r["order_id"] in unfulfilled and r["order_id"] not in received else None)
    returns.save("return_events", key=lambda r: r["event_id"])

    def support(p):
        row, inner = _event(p, ("SUPPORT_TICKET_CREATED", "SUPPORT_TICKET_CLOSED"))
        reason = inner.get("reason")  # hanya dikirim saat CREATED
        return {**row, "ticket_id": _text(inner, "ticket_id"), "order_id": _text(inner, "order_id"),
                "customer_id": require_reference(_text(inner, "customer_id"), keys["customer"], "customer"),
                "reason": None if reason is None else _status(inner, "reason", ("refund", "product", "payment", "delivery"))}

    supports = Source(conn, run_id, "support_events").parse(support)
    supports.reject_where(order_ref).save("support_events", key=lambda r: r["event_id"])

    def web(p):
        row, inner = _event(p, ("PAGE_VIEW", "ADD_TO_CART", "PURCHASE"))
        channel = require_reference(_text(inner, "channel"), keys["channel"], "channel")
        campaign = inner.get("campaign_id")
        if campaign is None and channel != "STORE":
            raise Reject("missing_campaign_id", channel)  # hanya STORE yang boleh tanpa campaign
        return {**row, "session_id": _text(inner, "session_id"), "order_id": _text(inner, "order_id"),
                "customer_id": require_reference(_text(inner, "customer_id"), keys["customer"], "customer"),
                "channel": channel, "campaign_id": campaign}

    webs = Source(conn, run_id, "web_events").parse(web)
    webs.reject_where(order_ref).save("web_events", key=lambda r: r["event_id"])

    # Status payment diturunkan dari event yang diterima: capture terpisah dijumlahkan, status = event terakhir.
    # Lineage menunjuk ke event terakhir. Tidak ikut identitas baris karena tidak punya baris Bronze sendiri.
    last = "ORDER BY occurred_at_utc DESC, line_no DESC"
    with log_phase(log, "payments", "turunan payment_events: jumlah CAPTURED, status = event terakhir"):
        _insert_payments(conn, run_id, last)
    return [payments, refunds, returns, supports, webs]


def _insert_payments(conn, run_id: str, last: str) -> None:
    conn.execute(
        "INSERT INTO silver.payments (payment_id, order_id, authorized_amount, captured_payment_amount, "
        "capture_count, payment_status, last_event_at_utc, source_file_id, line_no, pipeline_run_id) "
        "SELECT payment_id, min(order_id), "
        "max(amount) FILTER (WHERE event_type = 'PAYMENT_AUTHORIZED'), "
        "coalesce(sum(amount) FILTER (WHERE event_type = 'PAYMENT_CAPTURED'), 0), "
        "count(*) FILTER (WHERE event_type = 'PAYMENT_CAPTURED'), "
        f"(array_agg(replace(event_type, 'PAYMENT_', '') {last}))[1], max(occurred_at_utc), "
        f"(array_agg(source_file_id {last}))[1], (array_agg(line_no {last}))[1], %s "
        "FROM silver.payment_events GROUP BY payment_id", (run_id,))
    n = conn.execute("SELECT count(*) FROM silver.payments").fetchone()[0]
    log.info("payment_events -> silver.payments: %s payment", n)


# ---------- Titik masuk (kontrak DAG: run(connection, pipeline_run_id) -> dict) ----------
def run(conn, pipeline_run_id: str) -> dict:
    with log_phase(log, "kosongkan Silver", f"TRUNCATE {len(ENTITY_TABLES)} tabel entitas (rejected_records tetap)"):
        conn.execute("TRUNCATE " + ", ".join(f"silver.{t}" for t in ENTITY_TABLES))
    with log_phase(log, "_build_master", "9 tabel master: cities, channels, stores, customers (+profil, alamat), "
                   "products (+kategori), promotions"):
        sources, keys = _build_master(conn, pipeline_run_id)
    with log_phase(log, "_build_transactions", "orders, order_items, order_promotions, inventory_snapshots, "
                   "campaign_spend; anak dari order yang ditolak ikut ditolak"):
        more, accepted_orders, rejected_orders = _build_transactions(conn, pipeline_run_id, keys)
    sources += more
    with log_phase(log, "_build_events", "payment, refund, return, support, web events + silver.payments"):
        sources += _build_events(conn, pipeline_run_id, keys, accepted_orders, rejected_orders)
    total = {k: sum(s.stats[k] for s in sources) for k in sources[0].stats}
    for s in sources:
        st = s.stats
        assert st["rows_in"] == st["rows_accepted"] + st["rows_rejected"] + st["rows_deduplicated"], (s.name, st)
    log.info("Silver total: %s", total)
    for name, code, n in conn.execute(
            "SELECT source_name, reason_code, count(*) FROM silver.rejected_records WHERE pipeline_run_id = %s "
            "GROUP BY 1, 2 ORDER BY 1, 2", (pipeline_run_id,)).fetchall():
        log.info("reject %s / %s: %s baris -> silver.rejected_records", name, code, n)
    return total


if __name__ == "__main__":  # jalankan manual saat pengembangan: python -m pipelines.silver.build_silver [run_id]
    import sys

    from shared.db import connect

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    connection = connect("local")
    try:
        print(run(connection, sys.argv[1] if len(sys.argv) > 1 else "manual-build-silver"))
        connection.commit()
    finally:
        connection.close()
