-- bronze: bukti sumber yang tidak diubah (append-only). Tanpa join, dedup, cast, atau metric.
-- Desain: satu tabel generik `raw_records` dan `source_files` untuk checkpoint dan idempotensi.
-- Alasan: satu tabel generik menampung 19 sumber tanpa skema per file (schema-on-read), sehingga bentuk file yang
-- berubah tidak menggagalkan load, dan tipe baru diterapkan di Silver. Jangan ada tanda persen di file ini (shared.db memformat parameter).
-- Metadata per record: source_file, line_no, ingested_at, pipeline_run_id, dan source_record_id bila sumber punya id.
-- Checkpoint: jumlah record di raw_records harus sama dengan record_count file-nya.

CREATE SCHEMA IF NOT EXISTS bronze;

-- Satu baris per versi file (source_name + checksum). File yang sama (checksum sama) tidak dimuat dua kali.
CREATE TABLE IF NOT EXISTS bronze.source_files (
    source_file_id BIGSERIAL PRIMARY KEY,
    source_name TEXT NOT NULL CHECK (source_name IN (
        'customers', 'customer_profiles', 'customer_addresses', 'products', 'product_categories',
        'stores', 'sales_channels', 'promotions', 'orders', 'order_items', 'order_promotions',
        'payment_events', 'refund_events', 'return_events', 'support_events', 'web_events',
        'inventory_snapshots', 'campaign_spend', 'city_reference')),
    source_file TEXT NOT NULL,
    file_format TEXT NOT NULL CHECK (file_format IN ('json', 'csv')),
    checksum_sha256 TEXT NOT NULL,
    record_count BIGINT NOT NULL,
    pipeline_run_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (source_name, checksum_sha256)
);

-- Satu baris per record sumber, payload asli dalam JSONB. line_no: baris fisik file untuk CSV dan NDJSON,
-- urutan elemen (mulai 1) untuk JSON array.
CREATE TABLE IF NOT EXISTS bronze.raw_records (
    source_file_id BIGINT NOT NULL REFERENCES bronze.source_files (source_file_id),
    line_no BIGINT NOT NULL,
    source_name TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_record_id TEXT,
    payload JSONB NOT NULL,
    pipeline_run_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_file_id, line_no)
);

CREATE INDEX IF NOT EXISTS raw_records_source_record_idx
    ON bronze.raw_records (source_name, source_record_id);

-- Append-only ditegakkan database: UPDATE dan DELETE ditolak. (TRUNCATE tetap bisa untuk reset manual lokal.)
CREATE OR REPLACE FUNCTION bronze.forbid_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'bronze table is append-only';
END
$$;

CREATE OR REPLACE TRIGGER source_files_append_only
    BEFORE UPDATE OR DELETE ON bronze.source_files
    FOR EACH ROW EXECUTE FUNCTION bronze.forbid_change();

CREATE OR REPLACE TRIGGER raw_records_append_only
    BEFORE UPDATE OR DELETE ON bronze.raw_records
    FOR EACH ROW EXECUTE FUNCTION bronze.forbid_change();
