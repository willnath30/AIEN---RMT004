"""Check Silver untuk quality_gate: pencatatan reject dan tabel Silver yang diterima.

Tidak ada ambang rasio reject. Yang dijaga adalah setiap baris yang ditolak tercatat bersama alasannya, sehingga
hitungan dari Bronze ke Silver selalu cocok. silver_rejects_recorded (block) membandingkan rows_rejected yang
dilaporkan build_silver dengan baris Bronze di silver.rejected_records untuk run itu. Komposisi per sumber dan
alasan selalu disimpan di `details`.
"""

from __future__ import annotations

import re

from pipelines.common import record_check


def reject_composition(conn, pipeline_run_id: str) -> dict[str, dict]:
    """Per sumber: baris input (Bronze), baris ditolak, rasio, dan jumlah reject per alasan.

    Baris ditolak dihitung sekali per baris Bronze walaupun alasannya lebih dari satu, sama seperti cara
    silver_row_identity menghitung. Jumlah per alasan dihitung per (baris, alasan), jadi totalnya bisa melebihi `rejected`.
    """
    rows_in = dict(conn.execute("SELECT source_name, count(*) FROM bronze.raw_records GROUP BY source_name").fetchall())
    rejected = dict(conn.execute(
        "SELECT source_name, count(*) FROM (SELECT DISTINCT source_name, source_file_id, line_no "
        "FROM silver.rejected_records WHERE pipeline_run_id = %s) r GROUP BY source_name", (pipeline_run_id,)).fetchall())
    reasons: dict[str, dict[str, int]] = {}
    for source, reason, n in conn.execute(
            "SELECT source_name, reason_code, count(*) FROM silver.rejected_records WHERE pipeline_run_id = %s "
            "GROUP BY source_name, reason_code ORDER BY source_name, count(*) DESC", (pipeline_run_id,)).fetchall():
        reasons.setdefault(source, {})[reason] = n
    return {
        source: {"rows_in": total, "rejected": rejected.get(source, 0),
                 "rate": round(rejected.get(source, 0) / total, 4) if total else 0.0,
                 "reasons": reasons.get(source, {})}
        for source, total in sorted(rows_in.items())
    }


def run_silver_reject_checks(conn, pipeline_run_id: str) -> list[tuple[str, str, bool]]:
    """Catat silver_rejects_recorded di ops.quality_check_results; kembalikan [(name, action, passed)]."""
    composition = reject_composition(conn, pipeline_run_id)
    row = conn.execute("SELECT rows_rejected FROM ops.pipeline_step_runs WHERE pipeline_run_id = %s "
                       "AND step = 'build_silver'", (pipeline_run_id,)).fetchone()
    reported = None if row is None else row[0]
    recorded = sum(c["rejected"] for c in composition.values())
    passed = reported == recorded
    record_check(
        conn, pipeline_run_id, "silver_rejects_recorded", "silver", passed, action="block",
        expected=f"{reported} rejected rows reported by build_silver",
        actual=f"{recorded} Bronze rows in silver.rejected_records",
        details={"why": "Every rejected row must be traceable with its reason, so the counts add up from Bronze to Gold.",
                 "composition": composition})
    return [("silver_rejects_recorded", "block", passed)]


# --- Check pada tabel Silver yang diterima: kunci unik, nilai tidak negatif, referensi, lineage ---

# Tabel Silver yang diterima. source = source_name Bronze yang dituju lineage (payments: event payment terakhirnya);
# keys = kunci bisnis setelah dedup; non_negative = (kolom, allow_zero);
# refs = (kolom, tabel induk, kolom induk). Silver tidak memakai foreign key, jadi gate yang membuktikan tidak ada yatim.
# Tabel terdaftar yang tidak ada membuat gate gagal, supaya tidak lulus semu.
_ORDER = ("order_id", "silver.orders", "order_id")
_CUSTOMER = ("customer_id", "silver.customers", "customer_id")
_PRODUCT = ("product_id", "silver.products", "product_id")
_CITY = ("city_id", "silver.cities", "city_id")  # ditolak di build_silver, dibuktikan lagi oleh gate
_CHANNEL = ("channel", "silver.sales_channels", "channel_id")
SILVER_TABLES: dict[str, dict] = {
    "silver.cities": {"source": "city_reference", "keys": ["city_id"]},
    "silver.sales_channels": {"source": "sales_channels", "keys": ["channel_id"]},
    "silver.stores": {"source": "stores", "keys": ["store_id"], "refs": [("city_id", "silver.cities", "city_id")]},
    "silver.customers": {"source": "customers", "keys": ["customer_id"], "refs": [("city_id", "silver.cities", "city_id")]},
    "silver.customer_profiles": {"source": "customer_profiles", "keys": ["customer_id", "valid_from_utc"], "refs": [_CUSTOMER, _CITY]},
    "silver.customer_addresses": {"source": "customer_addresses", "keys": ["address_id"], "refs": [_CUSTOMER, _CITY]},
    "silver.products": {"source": "products", "keys": ["product_id"], "non_negative": [("unit_price", True)]},
    "silver.product_categories": {"source": "product_categories", "keys": ["product_id", "valid_from_utc"], "refs": [_PRODUCT]},
    "silver.promotions": {"source": "promotions", "keys": ["promotion_id"]},
    "silver.orders": {"source": "orders", "keys": ["order_id"], "non_negative": [("shipping_revenue", True)],
                      "refs": [_CUSTOMER, ("sales_channel", "silver.sales_channels", "channel_id"),
                               ("store_id", "silver.stores", "store_id")]},
    "silver.order_items": {"source": "order_items", "keys": ["order_item_id"],
                           "non_negative": [("quantity", False), ("unit_price", True), ("item_discount_amount", True)],
                           "refs": [_ORDER, _PRODUCT]},
    "silver.order_promotions": {"source": "order_promotions", "keys": ["order_id", "promotion_id"], "non_negative": [("discount_amount", True)],
                                "refs": [_ORDER, ("promotion_id", "silver.promotions", "promotion_id")]},
    "silver.inventory_snapshots": {"source": "inventory_snapshots", "keys": ["product_id", "location_id", "snapshot_date"],
                                   "non_negative": [("available_quantity", True), ("reserved_quantity", True)],
                                   "refs": [_PRODUCT, ("location_id", "silver.stores", "store_id")]},
    "silver.campaign_spend": {"source": "campaign_spend", "keys": ["spend_date", "campaign_id", "channel"], "non_negative": [("spend_amount", True)],
                              "refs": [("channel", "silver.sales_channels", "channel_id")]},
    "silver.payment_events": {"source": "payment_events", "keys": ["event_id"], "non_negative": [("amount", True)], "refs": [_ORDER]},
    "silver.refund_events": {"source": "refund_events", "keys": ["event_id"], "non_negative": [("amount", True)], "refs": [_ORDER]},
    "silver.return_events": {"source": "return_events", "keys": ["event_id"], "refs": [_ORDER]},
    "silver.support_events": {"source": "support_events", "keys": ["event_id"], "refs": [_ORDER, _CUSTOMER]},
    "silver.web_events": {"source": "web_events", "keys": ["event_id"], "refs": [_ORDER, _CUSTOMER, _CHANNEL]},
    "silver.payments": {"source": "payment_events", "keys": ["payment_id"], "non_negative": [("captured_payment_amount", True)], "refs": [_ORDER]},
}

# Kolom waktu yang disalin dari field raw bernama sama. Nilai raw memakai Z atau +07:00 walaupun nama field-nya
# *_utc, jadi nilai Silver harus sama dengan teks raw yang dibaca dengan offset-nya sendiri.
# payments.last_event_at_utc diturunkan dari payment_events, jadi tidak didaftar.
_VALID = ["valid_from_utc", "valid_to_utc"]
_EVENT_TIMES = ["occurred_at_utc", "ingested_at_utc"]
TIMESTAMP_COLUMNS: dict[str, list[str]] = {
    "silver.customers": ["created_at_utc"], "silver.customer_profiles": _VALID, "silver.customer_addresses": _VALID,
    "silver.product_categories": _VALID, "silver.orders": ["ordered_at_utc", "updated_at_utc"],
    "silver.payment_events": _EVENT_TIMES, "silver.refund_events": _EVENT_TIMES, "silver.return_events": _EVENT_TIMES,
    "silver.support_events": _EVENT_TIMES, "silver.web_events": _EVENT_TIMES,
}


# Nama tabel dan kolom masuk langsung ke teks SQL, jadi hanya nama sederhana (opsional schema.tabel) yang diterima.
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$")


def _safe(*names: str) -> None:
    for name in names:
        if not _IDENT.match(name):
            raise ValueError(f"unsafe SQL identifier: {name!r}")


def check_unique_keys(conn, pipeline_run_id: str, table: str, key_cols: list[str]) -> bool:
    """Setelah dedup, setiap kunci bisnis hanya muncul sekali di tabel Silver (block)."""
    _safe(table, *key_cols)
    cols = ", ".join(key_cols)
    violations = int(conn.execute(f"SELECT count(*) - count(DISTINCT ({cols})) FROM {table}").fetchone()[0])
    record_check(conn, pipeline_run_id, f"silver_{table.split('.')[-1]}_keys_unique", "silver", violations == 0,
                 expected=f"unique ({cols})", actual=f"{violations} duplicate rows",
                 details={"why": "A key repeated after dedup means Gold would count the same record twice."})
    return violations == 0


def check_non_negative(conn, pipeline_run_id: str, table: str, column: str, allow_zero: bool = True) -> bool:
    """Baris yang diterima tidak boleh bernilai negatif (README: quantity negatif ditolak); nol boleh bila diminta."""
    _safe(table, column)
    bad = "<" if allow_zero else "<="
    violations = int(conn.execute(f"SELECT count(*) FROM {table} WHERE {column} {bad} 0").fetchone()[0])
    record_check(conn, pipeline_run_id, f"silver_{table.split('.')[-1]}_{column}_non_negative", "silver",
                 violations == 0, expected=f"{column} {'>= 0' if allow_zero else '> 0'}",
                 actual=f"{violations} violating rows",
                 details={"why": "The reject rule should have quarantined these rows; this verifies it did."})
    return violations == 0


def check_references(conn, pipeline_run_id: str, table: str, column: str, parent: str, parent_column: str) -> bool:
    """Setiap referensi yang tidak null harus ada di tabel Silver induk (README: validasi referensi)."""
    _safe(table, column, parent, parent_column)
    violations = int(conn.execute(
        f"SELECT count(*) FROM {table} c WHERE c.{column} IS NOT NULL AND NOT EXISTS "
        f"(SELECT 1 FROM {parent} p WHERE p.{parent_column} = c.{column})").fetchone()[0])
    record_check(conn, pipeline_run_id, f"silver_{table.split('.')[-1]}_{column}_ref", "silver", violations == 0,
                 expected=f"every {column} in {parent}", actual=f"{violations} orphan rows",
                 details={"why": "require_reference should have quarantined orphans; this verifies it did."})
    return violations == 0


def check_lineage(conn, pipeline_run_id: str, sources: dict[str, str]) -> bool:
    """(source_file_id, line_no) setiap baris Silver harus menunjuk baris Bronze dari sumber yang benar (README: lineage).

    Satu check untuk semua tabel. details per tabel: file Bronze, jumlah baris, baris hilang, dan baris dari sumber lain.
    """
    tables, missing, wrong = {}, 0, 0
    for table, source in sources.items():
        _safe(table)
        rows, no_bronze, other, files = conn.execute(
            f"SELECT count(*), count(*) FILTER (WHERE b.line_no IS NULL), count(*) FILTER (WHERE b.source_name <> %s), "
            f"string_agg(DISTINCT b.source_file, ', ') FROM {table} s "
            "LEFT JOIN bronze.raw_records b USING (source_file_id, line_no)", (source,)).fetchone()
        tables[table] = {"source": source, "bronze_file": files, "rows": int(rows),
                         "without_bronze_row": int(no_bronze), "wrong_source": int(other)}
        missing, wrong = missing + int(no_bronze), wrong + int(other)
    passed = missing == 0 and wrong == 0
    record_check(conn, pipeline_run_id, "silver_lineage_to_bronze", "silver", passed,
                 expected="0 rows without a Bronze row, 0 rows from another source",
                 actual=f"{missing} rows without a Bronze row, {wrong} rows from another source",
                 details={"why": "Each Silver row must trace back to the exact Bronze record it came from.",
                          "tables": tables})
    return passed


def check_timestamps_utc(conn, pipeline_run_id: str, columns: dict[str, list[str]]) -> bool:
    """Setiap timestamp Silver harus sama dengan teks raw yang dibaca dengan offset-nya, dan tidak boleh ada nilai raw tanpa offset.

    Satu check untuk semua kolom. details per tabel.kolom: jumlah nilai raw ber-Z, ber-offset lain (+07:00), tanpa
    offset, dan jumlah nilai Silver yang berbeda.
    """
    per_column, differ, no_offset, shifted = {}, 0, 0, 0
    for table, cols in columns.items():
        for column in cols:
            _safe(table, column)
            rows, z, other, none, diff = conn.execute(
                f"SELECT count(*), count(*) FILTER (WHERE r.v LIKE '%%Z'), "
                f"count(*) FILTER (WHERE r.v ~ '[+-][0-9][0-9]:[0-9][0-9]$' AND r.v !~ '[+-]00:00$'), "
                f"count(*) FILTER (WHERE r.v IS NULL OR r.v !~ '(Z|[+-][0-9][0-9]:[0-9][0-9])$'), "
                f"count(*) FILTER (WHERE r.v ~ '(Z|[+-][0-9][0-9]:[0-9][0-9])$' "
                f"AND s.{column} IS DISTINCT FROM r.v::timestamptz) "
                f"FROM {table} s JOIN bronze.raw_records b USING (source_file_id, line_no) "
                f"CROSS JOIN LATERAL (SELECT b.payload->>%s AS v) r", (column,)).fetchone()
            per_column[f"{table}.{column}"] = {"rows": int(rows), "raw_z": int(z), "raw_other_offset": int(other),
                                               "raw_without_offset": int(none), "differ": int(diff)}
            differ, no_offset, shifted = differ + int(diff), no_offset + int(none), shifted + int(other)
    passed = differ == 0 and no_offset == 0
    record_check(conn, pipeline_run_id, "silver_timestamps_utc", "silver", passed,
                 expected="0 values differ from raw, 0 raw values without offset",
                 actual=f"{differ} values differ from raw, {no_offset} raw values without offset; "
                        f"{shifted} values converted from a non-UTC offset in {len(per_column)} columns",
                 details={"why": "Raw *_utc fields mix Z and +07:00; dropping the offset would shift times by 7 hours.",
                          "columns": per_column})
    return passed


# Aturan urutan event. Masing-masing mengembalikan (pasangan, pelanggaran). utc = True: aturan akan dilanggar bila
# offset +07:00 dibuang, jadi sekaligus menjadi check UTC. utc = False: jaraknya hitungan hari, aturannya urutan bisnis.
# PAGE_VIEW -> ADD_TO_CART tidak dijadikan aturan: di sumber, cart selalu 2 jam dan view 1 jam sebelum order. Itu pola
# data sintetis, tidak terkait UTC.
EVENT_TABLES = {"payment": "silver.payment_events", "refund": "silver.refund_events", "return": "silver.return_events",
                "support": "silver.support_events", "web": "silver.web_events", "orders": "silver.orders"}
_IN_GROUP = ("SELECT count(*), count(*) FILTER (WHERE b.occurred_at_utc < a.occurred_at_utc) FROM {t} a "
             "JOIN {t} b ON b.{id} = a.{id} AND b.event_type = '{later}' WHERE a.event_type = '{first}'")
_AFTER_CAPTURE = ("SELECT count(*), count(*) FILTER (WHERE b.occurred_at_utc < c.first_capture) FROM {t} b JOIN "
                  "(SELECT order_id, min(occurred_at_utc) AS first_capture FROM {payment} "
                  "WHERE event_type = 'PAYMENT_CAPTURED' GROUP BY order_id) c USING (order_id) WHERE b.event_type = '{later}'")
_AFTER_ORDER = ("SELECT count(*), count(*) FILTER (WHERE e.occurred_at_utc < o.ordered_at_utc) FROM {t} e "
                "JOIN {orders} o USING (order_id)")
_BEFORE_INGEST = "SELECT count(*), count(*) FILTER (WHERE ingested_at_utc < occurred_at_utc) FROM {t}"
EVENT_ORDER_RULES: list[tuple[str, bool, str, dict]] = [
    ("payment_authorized_before_captured", True, _IN_GROUP,
     {"t": "payment", "id": "payment_id", "first": "PAYMENT_AUTHORIZED", "later": "PAYMENT_CAPTURED"}),
    ("payment_authorized_before_failed", True, _IN_GROUP,
     {"t": "payment", "id": "payment_id", "first": "PAYMENT_AUTHORIZED", "later": "PAYMENT_FAILED"}),
    *[(f"{name}_occurred_before_ingested", True, _BEFORE_INGEST, {"t": name})
      for name in ("payment", "refund", "return", "support", "web")],
    ("web_cart_before_purchase", True, _IN_GROUP,
     {"t": "web", "id": "session_id", "first": "ADD_TO_CART", "later": "PURCHASE"}),
    ("web_purchase_at_order_time", True,
     "SELECT count(*), count(*) FILTER (WHERE e.occurred_at_utc <> o.ordered_at_utc) FROM {t} e "
     "JOIN {orders} o USING (order_id) WHERE e.event_type = 'PURCHASE'", {"t": "web"}),
    ("refund_issued_before_completed", False, _IN_GROUP,
     {"t": "refund", "id": "refund_id", "first": "REFUND_ISSUED", "later": "REFUND_COMPLETED"}),
    ("return_requested_before_received", False, _IN_GROUP,
     {"t": "return", "id": "return_id", "first": "RETURN_REQUESTED", "later": "RETURN_RECEIVED"}),
    ("return_received_before_closed", False, _IN_GROUP,
     {"t": "return", "id": "return_id", "first": "RETURN_RECEIVED", "later": "RETURN_CLOSED"}),
    ("support_created_before_closed", False, _IN_GROUP,
     {"t": "support", "id": "ticket_id", "first": "SUPPORT_TICKET_CREATED", "later": "SUPPORT_TICKET_CLOSED"}),
    ("capture_before_refund", False, _AFTER_CAPTURE, {"t": "refund", "later": "REFUND_ISSUED"}),
    ("capture_before_return", False, _AFTER_CAPTURE, {"t": "return", "later": "RETURN_REQUESTED"}),
    *[(f"order_before_{name}", False, _AFTER_ORDER, {"t": name}) for name in ("payment", "refund", "return", "support")],
]


def check_event_order(conn, pipeline_run_id: str, tables: dict[str, str] | None = None) -> bool:
    """Event satu payment, refund, return, tiket, sesi, dan order harus terjadi sesuai urutan bisnis.

    Satu check untuk semua aturan. details per aturan: pasangan, pelanggaran, dan apakah aturannya peka UTC.
    `tables` memetakan nama logis di EVENT_TABLES ke tabel sebenarnya (tes memakai tabel TEMP).
    """
    tables = {**EVENT_TABLES, **(tables or {})}
    _safe(*tables.values())
    rules, violations = {}, 0
    for name, utc, sql, params in EVENT_ORDER_RULES:
        fill = {**tables, **params, "t": tables[params["t"]]}
        pairs, bad = conn.execute(sql.format(**fill)).fetchone()
        rules[name] = {"pairs": int(pairs), "violations": int(bad), "utc_sensitive": utc}
        violations += int(bad)
    record_check(conn, pipeline_run_id, "silver_event_order", "silver", violations == 0,
                 expected="0 events out of business order",
                 actual=f"{violations} events out of business order in {len(rules)} rules "
                        f"({sum(r['pairs'] for r in rules.values())} pairs)",
                 details={"why": "Authorized before captured/failed, occurred before ingested and the other sequences "
                                 "must hold; reading +07:00 as UTC would break the utc_sensitive rules.",
                          "rules": rules})
    return violations == 0


# Kunci dedup yang dibaca dari payload raw, dan field versi untuk sumber yang di-dedup per versi.
# Duplikat dibandingkan tanpa source_row_id karena itu hanya label baris (ORD-000001 punya dua label, isinya sama).
DEDUP_KEYS: dict[str, tuple[list[str], str | None]] = {
    "silver.cities": (["city_id"], None), "silver.sales_channels": (["channel_id"], None),
    "silver.stores": (["store_id"], None), "silver.customers": (["customer_id"], None),
    "silver.customer_profiles": (["customer_id", "valid_from_utc"], None),
    "silver.customer_addresses": (["address_id"], None), "silver.products": (["product_id"], None),
    "silver.product_categories": (["product_id", "valid_from_utc"], None),
    "silver.promotions": (["promotion_id"], None), "silver.orders": (["order_id"], "updated_at_utc"),
    "silver.order_items": (["order_item_id"], None), "silver.order_promotions": (["order_id", "promotion_id"], None),
    "silver.inventory_snapshots": (["product_id", "location_id", "snapshot_date"], None),
    "silver.campaign_spend": (["spend_date", "campaign_id", "channel"], None),
    "silver.payment_events": (["event_id"], None), "silver.refund_events": (["event_id"], None),
    "silver.return_events": (["event_id"], None), "silver.support_events": (["event_id"], None),
    "silver.web_events": (["event_id"], None),
}


def check_dedup_safe(conn, pipeline_run_id: str, keys: dict[str, tuple[list[str], str | None]]) -> bool:
    """Setiap duplikat Bronze yang disisihkan dedup harus berisi sama dengan baris yang disimpan, dan tidak boleh lebih baru.

    Baris yang ditolak bukan duplikat (reject berjalan sebelum dedup), jadi tidak ikut dibandingkan.
    Satu check untuk semua tabel. details per tabel: duplikat, yang isinya lain, dan yang lebih baru.
    """
    tables, differ, newer = {}, 0, 0
    for table, (fields, version) in keys.items():
        _safe(table, *fields, *([version] if version else []))
        same_key = " AND ".join(f"d.payload->>'{f}' = k.payload->>'{f}'" for f in fields)
        is_newer = (f"(d.payload->>'{version}')::timestamptz > (k.payload->>'{version}')::timestamptz"
                    if version else "FALSE")
        dups, other, later = conn.execute(
            f"SELECT count(*), count(*) FILTER (WHERE d.payload - 'source_row_id' <> k.payload - 'source_row_id'), "
            f"count(*) FILTER (WHERE {is_newer}) "
            f"FROM {table} s JOIN bronze.raw_records k USING (source_file_id, line_no) "
            f"JOIN bronze.raw_records d ON d.source_name = k.source_name AND {same_key} "
            "AND (d.source_file_id, d.line_no) <> (k.source_file_id, k.line_no) "
            "WHERE NOT EXISTS (SELECT 1 FROM silver.rejected_records j "
            "WHERE j.source_file_id = d.source_file_id AND j.line_no = d.line_no)").fetchone()
        tables[table] = {"duplicates": int(dups), "other_content": int(other), "newer_version": int(later)}
        differ, newer = differ + int(other), newer + int(later)
    passed = differ == 0 and newer == 0
    record_check(conn, pipeline_run_id, "silver_dedup_safe", "silver", passed,
                 expected="0 dropped duplicates with other content, 0 newer versions dropped",
                 actual=f"{differ} dropped duplicates with other content, {newer} newer versions dropped; "
                        f"{sum(t['duplicates'] for t in tables.values())} duplicates dropped in {len(tables)} tables",
                 details={"why": "Dedup may only remove copies; a duplicate with other content or a newer version "
                                 "would mean data was lost.", "tables": tables})
    return passed


# Konsistensi referensi: anak dan induk harus menyebut hal yang sama. Check yatim tidak bisa melihat ini.
# Setiap aturan mengembalikan (baris, baris yang tidak sesuai). Fakta informatif (campaign tanpa spend, promo dipakai
# di luar masa berlaku) tidak dijadikan aturan di sini.
_ONE_ORDER = "SELECT count(*), count(*) FILTER (WHERE n > 1) FROM (SELECT {id}, count(DISTINCT order_id) AS n FROM {t} GROUP BY 1) x"
REFERENCE_RULES: list[tuple[str, str, dict]] = [
    ("web_customer_matches_order", "SELECT count(*), count(*) FILTER (WHERE e.customer_id <> o.customer_id) "
     "FROM {web} e JOIN {orders} o USING (order_id)", {}),
    ("support_customer_matches_order", "SELECT count(*), count(*) FILTER (WHERE e.customer_id <> o.customer_id) "
     "FROM {support} e JOIN {orders} o USING (order_id)", {}),
    ("web_channel_matches_order", "SELECT count(*), count(*) FILTER (WHERE e.channel <> o.sales_channel) "
     "FROM {web} e JOIN {orders} o USING (order_id)", {}),
    ("payment_id_one_order", _ONE_ORDER, {"id": "payment_id", "t": "payment"}),
    ("refund_id_one_order", _ONE_ORDER, {"id": "refund_id", "t": "refund"}),
    ("return_id_one_order", _ONE_ORDER, {"id": "return_id", "t": "return"}),
    ("ticket_id_one_order", _ONE_ORDER, {"id": "ticket_id", "t": "support"}),
    ("session_id_one_order", _ONE_ORDER, {"id": "session_id", "t": "web"}),
    ("store_id_only_for_store_channel", "SELECT count(*), count(*) FILTER (WHERE (sales_channel = 'STORE') <> "
     "(store_id IS NOT NULL)) FROM {orders}", {}),
    ("item_price_matches_product", "SELECT count(*), count(*) FILTER (WHERE i.unit_price <> p.unit_price) "
     "FROM {items} i JOIN {products} p USING (product_id)", {}),
]
REFERENCE_TABLES = {**EVENT_TABLES, "items": "silver.order_items", "products": "silver.products"}


def check_reference_consistency(conn, pipeline_run_id: str, tables: dict[str, str] | None = None) -> bool:
    """Baris anak harus sesuai dengan induknya: customer dan channel sama dengan order, satu order per payment, refund,
    return, tiket, dan sesi, store hanya untuk order STORE, harga item sama dengan harga produk."""
    tables = {**REFERENCE_TABLES, **(tables or {})}
    _safe(*tables.values())
    rules, bad_total = {}, 0
    for name, sql, params in REFERENCE_RULES:
        fill = {**tables, **params}
        if "t" in params:
            fill["t"] = tables[params["t"]]
        rows, bad = conn.execute(sql.format(**fill)).fetchone()
        rules[name] = {"rows": int(rows), "disagree": int(bad)}
        bad_total += int(bad)
    record_check(conn, pipeline_run_id, "silver_reference_consistency", "silver", bad_total == 0,
                 expected="0 rows that disagree with their parent",
                 actual=f"{bad_total} rows that disagree with their parent in {len(rules)} rules",
                 details={"why": "An orphan check only proves the parent exists; this proves child and parent "
                                 "describe the same customer, channel, order and price.", "rules": rules})
    return bad_total == 0


def check_promotions_within_validity(conn, pipeline_run_id: str, table: str = "silver.order_promotions") -> bool:
    """warn: promo dipakai pada order bertanggal di luar start_date..end_date (penanda within_validity).

    Sengaja tetap di Silver karena potongannya sudah ada di pembayaran yang diotorisasi. Action warn menjaga kasus ini
    tetap terlihat di log. details per promo: pemakaian di dalam masa berlaku, di luar, dan yang tidak ditandai.
    """
    _safe(table)
    rows = conn.execute(
        f"SELECT promotion_id, count(*), count(*) FILTER (WHERE within_validity), "
        f"count(*) FILTER (WHERE NOT within_validity), count(*) FILTER (WHERE within_validity IS NULL), "
        f"coalesce(sum(discount_amount) FILTER (WHERE NOT within_validity), 0) FROM {table} GROUP BY 1 ORDER BY 1").fetchall()
    per_promo = {pid: {"uses": int(n), "inside": int(inside), "outside": int(out), "not_flagged": int(none),
                       "outside_discount": str(amount)} for pid, n, inside, out, none, amount in rows}
    outside = sum(v["outside"] for v in per_promo.values())
    unflagged = sum(v["not_flagged"] for v in per_promo.values())
    total = sum(v["uses"] for v in per_promo.values())
    passed = outside == 0 and unflagged == 0
    record_check(conn, pipeline_run_id, "silver_promotions_within_validity", "silver", passed, action="warn",
                 expected="0 promotion uses outside the promotion dates",
                 actual=f"{outside} of {total} promotion uses outside the promotion dates, {unflagged} not flagged",
                 details={"why": "Kept, not rejected: the discount is part of the authorized payment. The order date is outside the promo dates.",
                          "promotions": per_promo})
    return passed


PAYMENT_TABLES = {"orders": "silver.orders", "items": "silver.order_items", "promos": "silver.order_promotions",
                  "payments": "silver.payment_events"}
# Nilai order = item - diskon item - promo + ongkir. Setiap aturan menghitung order yang melanggarnya.
PAYMENT_RULES = {
    "one_authorization": "coalesce(pe.n_auth, 0) <> 1",
    "authorized_equals_order_value": "pe.auth IS NULL OR abs(pe.auth - (coalesce(it.v, 0) - coalesce(pr.d, 0) + o.shipping_revenue)) > 0.01",
    "captured_equals_authorized": "pe.cap IS NOT NULL AND abs(pe.cap - pe.auth) > 0.01",
    "failed_equals_authorized": "pe.fail IS NOT NULL AND abs(pe.fail - pe.auth) > 0.01",
    "one_outcome_captured_or_failed": "(pe.cap IS NULL) = (pe.fail IS NULL)",
}


def check_payment_matches_order(conn, pipeline_run_id: str, tables: dict[str, str] | None = None) -> bool:
    """block: setiap order dibayar tepat sebesar nilainya: satu AUTHORIZED = nilai, CAPTURED (split dijumlah) atau FAILED = AUTHORIZED.

    Sekaligus membuktikan bahwa item yang ditolak (quantity_negative) tidak ikut, diskon item dan promo lengkap, dan
    tidak ada lagi order bernilai negatif (order_value_negative). details.rules: order yang melanggar tiap aturan.
    """
    t = {**PAYMENT_TABLES, **(tables or {})}
    _safe(*t.values())
    checks = ", ".join(f"count(*) FILTER (WHERE {rule})" for rule in PAYMENT_RULES.values())
    row = conn.execute(
        f"WITH it AS (SELECT order_id, sum(quantity * unit_price - item_discount_amount) v FROM {t['items']} GROUP BY 1), "
        f"pr AS (SELECT order_id, sum(discount_amount) d FROM {t['promos']} GROUP BY 1), "
        f"pe AS (SELECT order_id, count(*) FILTER (WHERE event_type = 'PAYMENT_AUTHORIZED') n_auth, "
        f"sum(amount) FILTER (WHERE event_type = 'PAYMENT_AUTHORIZED') auth, "
        f"sum(amount) FILTER (WHERE event_type = 'PAYMENT_CAPTURED') cap, "
        f"sum(amount) FILTER (WHERE event_type = 'PAYMENT_FAILED') fail FROM {t['payments']} GROUP BY 1) "
        f"SELECT count(*), {checks} FROM {t['orders']} o LEFT JOIN it USING (order_id) LEFT JOIN pr USING (order_id) "
        f"LEFT JOIN pe USING (order_id)").fetchone()
    orders, broken = int(row[0]), dict(zip(PAYMENT_RULES, (int(n) for n in row[1:])))
    total = sum(broken.values())
    record_check(conn, pipeline_run_id, "silver_payment_matches_order", "silver", total == 0,
                 expected="0 orders whose payment differs from items - discounts - promotions + shipping",
                 actual=f"{total} rule violations in {orders} orders over {len(PAYMENT_RULES)} rules",
                 details={"why": "The payment system charged exactly the order value; a gap means a lost or extra row.",
                          "orders": orders, "rules": broken})
    return total == 0


# Identitas event: sumber Bronze -> (tabel Silver, kolom id bisnis, regex yang dibentuk dari order_id).
EVENT_IDENTITY = {
    "payment_events": ("silver.payment_events", "payment_id", "'^PAY-' || order_id || '$'"),
    "refund_events": ("silver.refund_events", "refund_id", "'^REF-' || order_id || '-[0-9]{2}$'"),
    "return_events": ("silver.return_events", "return_id", "'^RETURN-' || order_id || '$'"),
    "support_events": ("silver.support_events", "ticket_id", "'^TICKET-' || order_id || '$'"),
    "web_events": ("silver.web_events", "session_id", "'^SESSION-' || order_id || '$'"),
}


def check_event_identity(conn, pipeline_run_id: str, sources: dict[str, tuple[str, str, str]] | None = None) -> bool:
    """block: setiap event_id Bronze berada tepat di satu tempat, milik satu sumber, dan id bisnisnya berasal dari order-nya.

    Per sumber: missing_event_id (baris Bronze tanpa event_id), shared_with_other_source, lost (tidak ada di Silver
    maupun rejected_records; seperti silver_dedup_safe, seluruh rejected_records dibaca, jadi reject lama muncul
    sebagai twice), twice (ada di Silver dan rejected, atau dua kali di Silver), business_id_not_from_order
    (mis. payment_id bukan PAY-<order_id>). Duplikat identik sudah disatukan oleh dedup (silver_dedup_safe).
    """
    sources = sources or EVENT_IDENTITY
    for table, column, _ in sources.values():
        _safe(table, column)
    names = list(sources)
    silver = " UNION ALL ".join(f"SELECT '{s}' AS source_name, event_id FROM {t}" for s, (t, _, _) in sources.items())
    counts = {s: dict.fromkeys(("bronze_event_ids", "silver", "rejected", "missing_event_id", "shared_with_other_source",
                                "lost", "twice", "business_id_not_from_order"), 0) for s in names}
    rows = conn.execute(
        f"WITH b AS (SELECT source_name, payload->>'event_id' AS event_id FROM bronze.raw_records WHERE source_name = ANY(%s)), "
        f"ids AS (SELECT DISTINCT source_name, event_id FROM b WHERE event_id IS NOT NULL), "
        f"shared AS (SELECT event_id FROM ids GROUP BY 1 HAVING count(*) > 1), "
        f"s AS (SELECT source_name, event_id, count(*) n FROM ({silver}) x GROUP BY 1, 2), "
        f"rj AS (SELECT DISTINCT b2.source_name, b2.payload->>'event_id' AS event_id FROM silver.rejected_records r "
        f"JOIN bronze.raw_records b2 USING (source_file_id, line_no) WHERE b2.source_name = ANY(%s)) "
        f"SELECT ids.source_name, count(*), count(s.event_id), count(rj.event_id), "
        f"(SELECT count(*) FROM b WHERE b.source_name = ids.source_name AND b.event_id IS NULL), "
        f"count(*) FILTER (WHERE ids.event_id IN (SELECT event_id FROM shared)), "
        f"count(*) FILTER (WHERE s.event_id IS NULL AND rj.event_id IS NULL), "
        f"count(*) FILTER (WHERE (s.event_id IS NOT NULL AND rj.event_id IS NOT NULL) OR s.n > 1) "
        f"FROM ids LEFT JOIN s USING (source_name, event_id) LEFT JOIN rj USING (source_name, event_id) GROUP BY 1",
        (names, names)).fetchall()
    for source, *values in rows:
        counts[source].update(zip(("bronze_event_ids", "silver", "rejected", "missing_event_id", "shared_with_other_source",
                                   "lost", "twice"), (int(v) for v in values)))
    for source, (table, column, pattern) in sources.items():
        counts[source]["business_id_not_from_order"] = int(conn.execute(
            f"SELECT count(*) FROM {table} WHERE {column} IS NULL OR {column} !~ ({pattern})").fetchone()[0])
    broken = sum(v for c in counts.values() for k, v in c.items() if k not in ("bronze_event_ids", "silver", "rejected"))
    total = sum(c["bronze_event_ids"] for c in counts.values())
    record_check(conn, pipeline_run_id, "silver_event_identity", "silver", broken == 0,
                 expected="every Bronze event_id in exactly one place (Silver or rejected), one source, business id from its order",
                 actual=f"{broken} identity problems in {total} event_ids "
                        f"({sum(c['silver'] for c in counts.values())} in Silver, {sum(c['rejected'] for c in counts.values())} rejected)",
                 details={"why": "event_id is one global sequence; a lost, doubled or misattributed event changes Gold counts.",
                          "sources": counts})
    return broken == 0


# Versi temporal: tabel -> (kolom kunci, query yang menghasilkan (k, at) untuk setiap pemakaian yang harus menemukan
# satu versi). Interval inklusif: valid_to pukul 23:59:59 dan versi berikutnya mulai 1 detik kemudian.
TEMPORAL_TABLES = {
    "silver.customer_profiles": ("customer_id", "SELECT customer_id, ordered_at_utc FROM silver.orders"),
    "silver.product_categories": ("product_id", "SELECT i.product_id, o.ordered_at_utc FROM silver.order_items i "
                                                "JOIN silver.orders o USING (order_id)"),
}


def check_temporal_versions(conn, pipeline_run_id: str, tables: dict[str, tuple[str, str]] | None = None) -> bool:
    """block: versi per kunci tidak tumpang tindih, tepat satu is_active (valid_from terbaru), dan setiap pemakaian menemukan satu versi.

    Gold mengambil segmen, kota, dan kategori dari versi yang berlaku pada ordered_at (542 order dan 1.041 item jatuh
    di versi lama). Check ini membuktikan join tersebut selalu menghasilkan tepat satu baris.
    """
    tables = tables or TEMPORAL_TABLES
    per_table, broken = {}, 0
    for table, (key, uses) in tables.items():
        _safe(table, key)
        overlap, not_one_active, active_not_latest, keys, versions = conn.execute(
            f"WITH w AS (SELECT {key} k, valid_from_utc f, valid_to_utc u, is_active a, "
            f"lead(valid_from_utc) OVER (PARTITION BY {key} ORDER BY valid_from_utc) nf, "
            f"max(valid_from_utc) OVER (PARTITION BY {key}) mf FROM {table}), "
            f"per_key AS (SELECT k, count(*) FILTER (WHERE a) n_active FROM w GROUP BY 1) "
            f"SELECT (SELECT count(*) FROM w WHERE nf IS NOT NULL AND (u IS NULL OR u >= nf)), "
            f"(SELECT count(*) FROM per_key WHERE n_active <> 1), "
            f"(SELECT count(*) FROM w WHERE a AND f <> mf), (SELECT count(*) FROM per_key), (SELECT count(*) FROM w)").fetchone()
        n_uses, none, many = conn.execute(
            f"WITH u (k, at) AS ({uses}), m AS (SELECT (SELECT count(*) FROM {table} v WHERE v.{key} = u.k "
            f"AND u.at >= v.valid_from_utc AND (v.valid_to_utc IS NULL OR u.at <= v.valid_to_utc)) n FROM u) "
            f"SELECT count(*), count(*) FILTER (WHERE n = 0), count(*) FILTER (WHERE n > 1) FROM m").fetchone()
        stats = {"keys": int(keys), "versions": int(versions), "overlap": int(overlap), "not_one_active": int(not_one_active),
                 "active_not_latest": int(active_not_latest), "uses": int(n_uses), "use_without_version": int(none),
                 "use_with_many_versions": int(many)}
        per_table[table] = stats
        broken += stats["overlap"] + stats["not_one_active"] + stats["active_not_latest"] + stats["use_without_version"] \
            + stats["use_with_many_versions"]
    record_check(conn, pipeline_run_id, "silver_temporal_versions", "silver", broken == 0,
                 expected="0 overlapping versions, one active (latest) version per key, exactly one version at every order time",
                 actual=f"{broken} temporal problems in {len(per_table)} tables",
                 details={"why": "Gold joins customer and category history at ordered_at; the join must return one row.",
                          "tables": per_table})
    return broken == 0


# Data terlambat: tabel -> (waktu bisnis, waktu masuk). Order datang sebagai versi (updated_at_utc).
LATE_TABLES = {**{EVENT_TABLES[n]: ("occurred_at_utc", "ingested_at_utc") for n in ("payment", "refund", "return", "support", "web")},
               "silver.orders": ("ordered_at_utc", "updated_at_utc")}


def check_late_arrival(conn, pipeline_run_id: str, tables: dict[str, tuple[str, str]] | None = None) -> bool:
    """block: setiap baris punya waktu bisnis dan waktu masuk yang terisi, dan waktu masuk tidak mendahului waktu bisnis.

    Baris terlambat diterima dan tetap di waktu bisnisnya (occurred_at/ordered_at). Silver dibangun ulang setiap run,
    jadi baris yang datang terlambat masuk ke tanggal sebenarnya dan Gold menghitung ulang hari itu. details per
    tabel: baris, terlambat (masuk lebih dari 24 jam sesudahnya), masuk di tanggal UTC lain, jeda maksimum.
    Sengaja tumpang tindih dengan silver_event_order untuk jeda negatif: check ini menjadi bukti data terlambat di log.
    """
    tables = tables or LATE_TABLES
    per_table, broken = {}, 0
    for table, (business, arrival) in tables.items():
        _safe(table, business, arrival)
        rows, missing, negative, late, later_date, max_delay = conn.execute(
            f"SELECT count(*), count(*) FILTER (WHERE {business} IS NULL OR {arrival} IS NULL), "
            f"count(*) FILTER (WHERE {arrival} < {business}), "
            f"count(*) FILTER (WHERE {arrival} - {business} > interval '24 hours'), "
            f"count(*) FILTER (WHERE ({arrival} AT TIME ZONE 'UTC')::date > ({business} AT TIME ZONE 'UTC')::date), "
            f"coalesce(extract(epoch FROM max({arrival} - {business})) / 3600, 0) FROM {table}").fetchone()
        per_table[table] = {"rows": int(rows), "missing_time": int(missing), "arrived_before_business_time": int(negative),
                            "late_over_24h": int(late), "arrived_on_later_date": int(later_date),
                            "max_delay_hours": float(max_delay)}
        broken += int(missing) + int(negative)
    late_total = sum(v["late_over_24h"] for v in per_table.values())
    record_check(conn, pipeline_run_id, "silver_late_arrival", "silver", broken == 0,
                 expected="0 rows without business or arrival time, 0 rows arriving before their business time",
                 actual=f"{broken} problems; {late_total} rows arrived more than 24 hours late and kept their business time",
                 details={"why": "Late rows are accepted on their business time; Gold groups by order or occurred date, "
                                 "never by arrival date.", "tables": per_table})
    return broken == 0


# Nilai kanonik per kolom status, sama dengan daftar yang dipakai build_silver (_status) dan CHECK di silver.sql.
# NULL hanya boleh di kolom nullable (support_events.reason pada SUPPORT_TICKET_CLOSED).
_SEGMENTS = ("consumer", "small_business", "enterprise")
STATUS_COLUMNS: dict[str, dict[str, tuple[str, ...]]] = {
    "silver.stores": {"location_type": ("physical", "non_physical")},
    "silver.customers": {"customer_segment": _SEGMENTS},
    "silver.customer_profiles": {"customer_segment": _SEGMENTS},
    "silver.promotions": {"promotion_type": ("percentage", "fixed_amount")},
    "silver.orders": {"status": ("PLACED", "CONFIRMED", "FULFILLED", "RETURNED", "CANCELLED")},
    "silver.payments": {"payment_status": ("AUTHORIZED", "CAPTURED", "FAILED")},
    "silver.payment_events": {"event_type": ("PAYMENT_AUTHORIZED", "PAYMENT_CAPTURED", "PAYMENT_FAILED")},
    "silver.refund_events": {"event_type": ("REFUND_ISSUED", "REFUND_COMPLETED")},
    "silver.return_events": {"event_type": ("RETURN_REQUESTED", "RETURN_RECEIVED", "RETURN_CLOSED")},
    "silver.support_events": {"event_type": ("SUPPORT_TICKET_CREATED", "SUPPORT_TICKET_CLOSED"),
                              "reason": ("refund", "product", "payment", "delivery")},
    "silver.web_events": {"event_type": ("PAGE_VIEW", "ADD_TO_CART", "PURCHASE")},
}


def check_status_canonical(conn, pipeline_run_id: str, columns: dict[str, dict[str, tuple[str, ...]]]) -> bool:
    """Setiap kolom status hanya berisi nilai kanonik (NULL dilaporkan, tidak dianggap gagal).

    details per tabel.kolom: nilai beserta jumlah barisnya, supaya log dan ops menunjukkan isi Silver.
    """
    per_column, unknown_total = {}, 0
    for table, cols in columns.items():
        for column, allowed in cols.items():
            _safe(table, column)
            counts = {("NULL" if v is None else v): int(n) for v, n in conn.execute(
                f"SELECT {column}, count(*) FROM {table} GROUP BY 1 ORDER BY 1").fetchall()}
            unknown = {v: n for v, n in counts.items() if v != "NULL" and v not in allowed}
            per_column[f"{table}.{column}"] = {"values": counts, "unknown": unknown}
            unknown_total += sum(unknown.values())
    record_check(conn, pipeline_run_id, "silver_status_canonical", "silver", unknown_total == 0,
                 expected="0 rows with a non-canonical status",
                 actual=f"{unknown_total} rows with a non-canonical status in {len(per_column)} columns",
                 details={"why": "Statuses are normalized (trim, case) to one spelling; Gold filters on them.",
                          "columns": per_column})
    return unknown_total == 0


def run_silver_entity_checks(conn, pipeline_run_id: str) -> int:
    """Jalankan check yang terdaftar (SILVER_TABLES); kembalikan jumlah check yang dicatat."""
    recorded = 0
    for table, spec in SILVER_TABLES.items():
        if spec.get("keys"):
            check_unique_keys(conn, pipeline_run_id, table, spec["keys"])
            recorded += 1
        for column, allow_zero in spec.get("non_negative", []):
            check_non_negative(conn, pipeline_run_id, table, column, allow_zero)
            recorded += 1
        for column, parent, parent_column in spec.get("refs", []):
            check_references(conn, pipeline_run_id, table, column, parent, parent_column)
            recorded += 1
    sources = {table: spec["source"] for table, spec in SILVER_TABLES.items() if spec.get("source")}
    if sources:
        check_lineage(conn, pipeline_run_id, sources)
        recorded += 1
    timestamps = {t: c for t, c in TIMESTAMP_COLUMNS.items() if t in SILVER_TABLES}
    if timestamps:
        check_timestamps_utc(conn, pipeline_run_id, timestamps)
        recorded += 1
    dedup = {t: k for t, k in DEDUP_KEYS.items() if t in SILVER_TABLES}
    if dedup:
        check_dedup_safe(conn, pipeline_run_id, dedup)
        recorded += 1
    if set(EVENT_TABLES.values()) <= set(SILVER_TABLES):
        check_event_order(conn, pipeline_run_id)
        recorded += 1
    statuses = {t: c for t, c in STATUS_COLUMNS.items() if t in SILVER_TABLES}
    if statuses:
        check_status_canonical(conn, pipeline_run_id, statuses)
        recorded += 1
    if "silver.order_promotions" in SILVER_TABLES:
        check_promotions_within_validity(conn, pipeline_run_id)
        recorded += 1
    if set(REFERENCE_TABLES.values()) <= set(SILVER_TABLES):
        check_reference_consistency(conn, pipeline_run_id)
        recorded += 1
    if set(PAYMENT_TABLES.values()) <= set(SILVER_TABLES):
        check_payment_matches_order(conn, pipeline_run_id)
        recorded += 1
    if set(LATE_TABLES) <= set(SILVER_TABLES):
        check_late_arrival(conn, pipeline_run_id)
        recorded += 1
    if set(TEMPORAL_TABLES) | {"silver.orders", "silver.order_items"} <= set(SILVER_TABLES):
        check_temporal_versions(conn, pipeline_run_id)
        recorded += 1
    if {t for t, _, _ in EVENT_IDENTITY.values()} <= set(SILVER_TABLES):
        check_event_identity(conn, pipeline_run_id)
        recorded += 1
    return recorded
