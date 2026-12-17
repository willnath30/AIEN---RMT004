-- Layer Silver: tabel karantina dan tabel entitas bertipe.
--
-- Konvensi setiap tabel entitas Silver (agar lineage dan check identitas baris berjalan):
--   source_file_id BIGINT, line_no INTEGER   -> baris Bronze yang tepat (PK bronze.raw_records)
--   pipeline_run_id TEXT                     -> run yang menghasilkan baris
--   semua timestamp bertipe TIMESTAMPTZ dan disimpan dalam UTC
-- Jangan memakai karakter persen di file ini: shared.db memakainya untuk memformat parameter.
--
-- Baris yang ditolak dikarantina bersama alasannya; nilainya tidak pernah ditebak atau dibuang.

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.rejected_records (
    source_file_id  BIGINT      NOT NULL,
    line_no         INTEGER     NOT NULL,
    reason_code     TEXT        NOT NULL,
    source_name     TEXT        NOT NULL,
    source_record_id TEXT,
    reason_detail   TEXT,
    review_status   TEXT        NOT NULL DEFAULT 'quarantined'
                    CHECK (review_status IN ('quarantined', 'confirmed_invalid', 'fixed_upstream', 'released')),
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    pipeline_run_id TEXT        NOT NULL,
    rejected_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Satu baris per (baris Bronze, alasan): rerun memperbarui baris itu tanpa menggandakan, dan status tinjauan tetap.
    PRIMARY KEY (source_file_id, line_no, reason_code),
    FOREIGN KEY (source_file_id, line_no) REFERENCES bronze.raw_records (source_file_id, line_no)
);

CREATE INDEX IF NOT EXISTS idx_rejected_records_source_reason
    ON silver.rejected_records (source_name, reason_code);


-- ===================================================================================
-- Tabel entitas, dibangun ulang penuh setiap run oleh build_silver.py. Tidak ada foreign key antar-tabel Silver:
-- referensi dicek di pipeline (require_reference), dan yang gagal masuk silver.rejected_records beserta alasannya
-- (README: validasi referensi secara eksplisit).
-- Uang NUMERIC(12,2) dan tidak pernah negatif; kolom status berisi nilai kanonik yang sudah dinormalisasi.
-- ===================================================================================

-- ---------- Master ----------
CREATE TABLE IF NOT EXISTS silver.cities (
    city_id          TEXT PRIMARY KEY,
    city_name        TEXT NOT NULL,
    country          TEXT NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.sales_channels (
    channel_id       TEXT PRIMARY KEY,
    channel_name     TEXT NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.stores (
    store_id         TEXT PRIMARY KEY,
    store_name       TEXT NOT NULL,
    location_type    TEXT NOT NULL CHECK (location_type IN ('physical', 'non_physical')),
    city_id          TEXT NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.customers (
    customer_id      TEXT PRIMARY KEY,
    city_id          TEXT NOT NULL,
    customer_segment TEXT NOT NULL CHECK (customer_segment IN ('consumer', 'small_business', 'enterprise')),
    created_at_utc   TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

-- Temporal: satu baris per versi; is_active menandai valid_from_utc terbaru per customer.
CREATE TABLE IF NOT EXISTS silver.customer_profiles (
    customer_id      TEXT NOT NULL,
    valid_from_utc   TIMESTAMPTZ NOT NULL,
    valid_to_utc     TIMESTAMPTZ,
    city_id          TEXT NOT NULL,
    customer_segment TEXT NOT NULL CHECK (customer_segment IN ('consumer', 'small_business', 'enterprise')),
    is_active        BOOLEAN NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    PRIMARY KEY (customer_id, valid_from_utc),
    CHECK (valid_to_utc IS NULL OR valid_to_utc > valid_from_utc)
);

CREATE TABLE IF NOT EXISTS silver.customer_addresses (
    address_id       TEXT PRIMARY KEY,
    customer_id      TEXT NOT NULL,
    city_id          TEXT NOT NULL,
    valid_from_utc   TIMESTAMPTZ NOT NULL,
    valid_to_utc     TIMESTAMPTZ,
    is_active        BOOLEAN NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    CHECK (valid_to_utc IS NULL OR valid_to_utc > valid_from_utc)
);

CREATE TABLE IF NOT EXISTS silver.products (
    product_id       TEXT PRIMARY KEY,
    sku              TEXT NOT NULL,
    product_name     TEXT NOT NULL,
    unit_price       NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

-- Temporal: kategori yang berlaku saat transaksi dipilih di Gold dengan valid_from/valid_to.
CREATE TABLE IF NOT EXISTS silver.product_categories (
    product_id       TEXT NOT NULL,
    valid_from_utc   TIMESTAMPTZ NOT NULL,
    valid_to_utc     TIMESTAMPTZ,
    category_id      TEXT NOT NULL,
    category_name    TEXT NOT NULL,
    is_active        BOOLEAN NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    PRIMARY KEY (product_id, valid_from_utc),
    CHECK (valid_to_utc IS NULL OR valid_to_utc > valid_from_utc)
);

CREATE TABLE IF NOT EXISTS silver.promotions (
    promotion_id     TEXT PRIMARY KEY,
    promotion_code   TEXT NOT NULL,
    promotion_type   TEXT NOT NULL CHECK (promotion_type IN ('percentage', 'fixed_amount')),
    discount_rate    NUMERIC(5,4) CHECK (discount_rate >= 0),
    start_date       DATE NOT NULL,
    end_date         DATE NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    CHECK (end_date >= start_date)
);

-- ---------- Transaksi ----------
-- Versi terbaru per order_id (updated_at_utc DESC; bila sama, baris Bronze pertama). status = snapshot dari sumber dan tidak diubah.
CREATE TABLE IF NOT EXISTS silver.orders (
    order_id         TEXT PRIMARY KEY,
    customer_id      TEXT NOT NULL,
    sales_channel    TEXT NOT NULL,
    store_id         TEXT,
    status           TEXT NOT NULL CHECK (status IN ('PLACED', 'CONFIRMED', 'FULFILLED', 'RETURNED', 'CANCELLED')),
    shipping_revenue NUMERIC(12,2) NOT NULL CHECK (shipping_revenue >= 0),
    ordered_at_utc   TIMESTAMPTZ NOT NULL,
    updated_at_utc   TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    -- store_id hanya untuk channel fisik (kode reject store_id_mismatch di build_silver.py).
    CHECK ((sales_channel = 'STORE') = (store_id IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS silver.order_items (
    order_item_id        TEXT PRIMARY KEY,
    order_id             TEXT NOT NULL,
    product_id           TEXT NOT NULL,
    quantity             INTEGER NOT NULL CHECK (quantity > 0),
    unit_price           NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    item_discount_amount NUMERIC(12,2) NOT NULL CHECK (item_discount_amount >= 0),
    source_file_id       BIGINT NOT NULL,
    line_no              BIGINT NOT NULL,
    pipeline_run_id      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_order_items_order ON silver.order_items (order_id);

CREATE TABLE IF NOT EXISTS silver.order_promotions (
    order_id         TEXT NOT NULL,
    promotion_id     TEXT NOT NULL,
    discount_amount  NUMERIC(12,2) NOT NULL CHECK (discount_amount >= 0),
    -- TRUE bila tanggal order (UTC) di dalam start_date..end_date promo. Ditandai, tidak dikarantina:
    -- 71 persen pemakaian promo di luar masa berlaku, tetapi potongannya ada di pembayaran.
    within_validity  BOOLEAN,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    PRIMARY KEY (order_id, promotion_id)
);
ALTER TABLE silver.order_promotions ADD COLUMN IF NOT EXISTS within_validity BOOLEAN;

CREATE TABLE IF NOT EXISTS silver.inventory_snapshots (
    product_id         TEXT NOT NULL,
    location_id        TEXT NOT NULL,
    snapshot_date      DATE NOT NULL,
    available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity  INTEGER NOT NULL CHECK (reserved_quantity >= 0),
    unit_cost          NUMERIC(12,2) NOT NULL CHECK (unit_cost >= 0),
    source_file_id     BIGINT NOT NULL,
    line_no            BIGINT NOT NULL,
    pipeline_run_id    TEXT NOT NULL,
    PRIMARY KEY (product_id, location_id, snapshot_date)
);

CREATE TABLE IF NOT EXISTS silver.campaign_spend (
    spend_date       DATE NOT NULL,
    campaign_id      TEXT NOT NULL,
    channel          TEXT NOT NULL,
    spend_amount     NUMERIC(12,2) NOT NULL CHECK (spend_amount >= 0),
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    PRIMARY KEY (spend_date, campaign_id, channel)
);

-- ---------- Event (satu baris per event_id setelah dedup; waktu bisnis = occurred_at_utc) ----------
CREATE TABLE IF NOT EXISTS silver.payment_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL CHECK (event_type IN ('PAYMENT_AUTHORIZED', 'PAYMENT_CAPTURED', 'PAYMENT_FAILED')),
    payment_id       TEXT NOT NULL,
    order_id         TEXT NOT NULL,
    amount           NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    occurred_at_utc  TIMESTAMPTZ NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_payment_events_order ON silver.payment_events (order_id);

CREATE TABLE IF NOT EXISTS silver.refund_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL CHECK (event_type IN ('REFUND_ISSUED', 'REFUND_COMPLETED')),
    refund_id        TEXT NOT NULL,
    order_id         TEXT NOT NULL,
    amount           NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    occurred_at_utc  TIMESTAMPTZ NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_refund_events_order ON silver.refund_events (order_id);

CREATE TABLE IF NOT EXISTS silver.return_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL CHECK (event_type IN ('RETURN_REQUESTED', 'RETURN_RECEIVED', 'RETURN_CLOSED')),
    return_id        TEXT NOT NULL,
    order_id         TEXT NOT NULL,
    occurred_at_utc  TIMESTAMPTZ NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_return_events_order ON silver.return_events (order_id);

-- reason hanya dikirim pada SUPPORT_TICKET_CREATED (null pada CLOSED sah).
CREATE TABLE IF NOT EXISTS silver.support_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL CHECK (event_type IN ('SUPPORT_TICKET_CREATED', 'SUPPORT_TICKET_CLOSED')),
    ticket_id        TEXT NOT NULL,
    order_id         TEXT NOT NULL,
    customer_id      TEXT NOT NULL,
    reason           TEXT CHECK (reason IN ('refund', 'product', 'payment', 'delivery')),
    occurred_at_utc  TIMESTAMPTZ NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL
);

-- campaign_id null hanya sah untuk STORE (selain itu kode reject missing_campaign_id).
CREATE TABLE IF NOT EXISTS silver.web_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL CHECK (event_type IN ('PAGE_VIEW', 'ADD_TO_CART', 'PURCHASE')),
    session_id       TEXT NOT NULL,
    order_id         TEXT NOT NULL,
    customer_id      TEXT NOT NULL,
    channel          TEXT NOT NULL,
    campaign_id      TEXT,
    occurred_at_utc  TIMESTAMPTZ NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    source_file_id   BIGINT NOT NULL,
    line_no          BIGINT NOT NULL,
    pipeline_run_id  TEXT NOT NULL,
    CHECK (channel = 'STORE' OR campaign_id IS NOT NULL)
);

-- ---------- Status turunan ----------
-- Satu baris per payment_id, dibangun ulang dari silver.payment_events. Capture terpisah dijumlahkan.
-- Lineage menunjuk ke event terakhir payment itu.
CREATE TABLE IF NOT EXISTS silver.payments (
    payment_id              TEXT PRIMARY KEY,
    order_id                TEXT NOT NULL,
    authorized_amount       NUMERIC(12,2) CHECK (authorized_amount >= 0),
    captured_payment_amount NUMERIC(12,2) NOT NULL DEFAULT 0 CHECK (captured_payment_amount >= 0),
    capture_count           INTEGER NOT NULL DEFAULT 0 CHECK (capture_count >= 0),
    payment_status          TEXT NOT NULL CHECK (payment_status IN ('AUTHORIZED', 'CAPTURED', 'FAILED')),
    last_event_at_utc       TIMESTAMPTZ NOT NULL,
    source_file_id          BIGINT NOT NULL,
    line_no                 BIGINT NOT NULL,
    pipeline_run_id         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_payments_order ON silver.payments (order_id);