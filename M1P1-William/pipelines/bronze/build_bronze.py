"""Bronze: load 19 file raw  ke bronze.raw_records (payload JSONB) + metadata ingest.

Tidak ada dedup, join, cast, atau metric sesuai panduan README bagian 7. Idempotent lintas run: file dengan
(source_name, checksum) yang sudah ada dilewati; file yang berubah diproses sebagai versi baru (append-only).
Kontrak DAG: run(connection, pipeline_run_id) -> dict statistik. Koneksi dan transaksi dikelola tracked_step.
"""

from __future__ import annotations

import csv
import json
import logging
from collections.abc import Iterator
from pathlib import Path

from pipelines.common import RAW_DIR, RAW_SOURCE_FILES, log_phase, record_check, sha256_file

log = logging.getLogger(__name__)

CHUNK_ROWS = 500  # Load row per 500 rows

# Field id di payload yang disimpan sebagai source_record_id, per sumber.
# source_record_id hanya label untuk menelusuri record lewat id bisnisnya (di-index, tidak unik) dan ikut dicatat
# saat baris ditolak di silver.rejected_records. Kolom ini bukan PK: PK Bronze adalah (source_file_id, line_no),
# karena Bronze menyimpan duplikat dan versi apa adanya. PK Silver ditentukan sendiri per tabel di silver.sql.
# source_row_id. inventory_snapshots dan campaign_spend tidak punya satu kolom id, jadi source_record_id-nya NULL.
SOURCE_ID_KEY: dict[str, str] = {
    "customers": "customer_id",
    "customer_profiles": "source_row_id",
    "customer_addresses": "address_id",
    "products": "product_id",
    "product_categories": "source_row_id",
    "stores": "store_id",
    "sales_channels": "channel_id",
    "promotions": "promotion_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "order_promotions": "source_row_id",
    "payment_events": "event_id",
    "refund_events": "event_id",
    "return_events": "event_id",
    "support_events": "event_id",
    "web_events": "event_id",
    "city_reference": "city_id",
}


def source_name(relative_path: str) -> str:
    return Path(relative_path).stem


def read_records(path: Path) -> Iterator[tuple[int, object]]:
    """Hasilkan (line_no, payload). Nilai tidak diubah; CSV tetap string.

    shortcut: seluruh file JSON dibaca ke memori dan angka lewat float Python (presisi di atas ~15 digit bisa bergeser);
    naikkan ke parser streaming/Decimal bila file besar atau angka sangat presisi.
    """
    if path.suffix == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            if header is None:
                return
            for row in reader:
                if not row:
                    continue  # baris kosong bukan record
                payload: dict = dict(zip(header, row))
                if len(row) > len(header):
                    payload["_extra_fields"] = row[len(header):]  # pertahankan kolom kelebihan, jangan dibuang
                yield reader.line_num, payload
        return

    text = path.read_text(encoding="utf-8-sig")
    try:
        data = json.loads(text)
    except json.JSONDecodeError:  # bukan satu dokumen JSON: anggap NDJSON (satu objek per baris)
        for number, line in enumerate(text.splitlines(), start=1):
            if line.strip():
                yield number, json.loads(line)
        return
    if not isinstance(data, list):
        raise ValueError(f"{path.name}: JSON tingkat atas harus array (atau NDJSON), ditemukan {type(data).__name__}")
    yield from enumerate(data, start=1)


def _insert_chunk(conn, rows: list[tuple]) -> None:
    placeholders = ",".join(["(%s,%s,%s,%s,%s,%s::jsonb,%s)"] * len(rows))
    conn.execute(
        "INSERT INTO bronze.raw_records (source_file_id, line_no, source_name, source_file, source_record_id, "
        f"payload, pipeline_run_id) VALUES {placeholders}",
        [value for row in rows for value in row],
    )


def load_file(conn, raw_dir: Path, relative_path: str, pipeline_run_id: str) -> int | None:
    """Muat satu file. Return jumlah record baru, atau None bila file (checksum sama) sudah ada."""
    name = source_name(relative_path)
    path = raw_dir / relative_path
    checksum = sha256_file(path)
    if conn.execute("SELECT 1 FROM bronze.source_files WHERE source_name = %s AND checksum_sha256 = %s",
                    (name, checksum)).fetchone():
        return None

    records = list(read_records(path))
    # allow_nan=False: NaN dan Infinity tidak valid di JSON. Tahap gagal supaya nilainya tidak berubah tanpa diketahui.
    encoded = [(line_no, json.dumps(payload, ensure_ascii=False, allow_nan=False)) for line_no, payload in records]
    file_id = conn.execute(
        "INSERT INTO bronze.source_files (source_name, source_file, file_format, checksum_sha256, record_count, "
        "pipeline_run_id) VALUES (%s, %s, %s, %s, %s, %s) RETURNING source_file_id",
        (name, relative_path, path.suffix.lstrip("."), checksum, len(encoded), pipeline_run_id),
    ).fetchone()[0]

    id_key = SOURCE_ID_KEY.get(name)
    batch: list[tuple] = []
    for (line_no, payload), (_, raw) in zip(records, encoded):
        record_id = payload.get(id_key) if id_key and isinstance(payload, dict) else None
        batch.append((file_id, line_no, name, relative_path, None if record_id is None else str(record_id),
                      raw, pipeline_run_id))
        if len(batch) >= CHUNK_ROWS:
            _insert_chunk(conn, batch)
            batch = []
    if batch:
        _insert_chunk(conn, batch)

    # Checkpoint: jumlah record di tabel harus sama dengan jumlah record di file.
    loaded = conn.execute("SELECT count(*) FROM bronze.raw_records WHERE source_file_id = %s", (file_id,)).fetchone()[0]
    if loaded != len(encoded):
        raise RuntimeError(f"{relative_path}: {loaded} record termuat, file berisi {len(encoded)}")
    return loaded


def count_source(raw_dir: Path) -> dict[str, dict]:
    """Hitung file dan jumlah record di raw sebelum memuat apa pun.

    Hasilnya menjadi angka acuan: setelah load, Bronze harus memuat jumlah yang persis sama per file.
    shortcut: file dibaca dua kali (hitung, lalu muat); gabungkan bila file raw menjadi sangat besar.
    """
    counts = {}
    for relative_path in RAW_SOURCE_FILES:
        path = raw_dir / relative_path
        rows, columns = 0, set()
        for _, payload in read_records(path):
            rows += 1
            if isinstance(payload, dict):
                columns.update(payload)  # gabungan key level atas dari semua record
        counts[relative_path] = {"checksum": sha256_file(path), "rows": rows, "columns": sorted(columns)}
    return counts


def record_raw_counts(conn, pipeline_run_id: str, raw_dir: Path) -> dict[str, dict]:
    """Hitung file dan record raw, simpan di ops.raw_file_counts (upsert), dan kembalikan hitungannya."""
    counts = count_source(raw_dir)
    for relative_path, c in counts.items():
        conn.execute(
            "INSERT INTO ops.raw_file_counts (pipeline_run_id, source_file, source_name, checksum_sha256, row_count, "
            "column_count, column_names) VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (pipeline_run_id, source_file) DO UPDATE SET "
            "source_name = excluded.source_name, checksum_sha256 = excluded.checksum_sha256, "
            "row_count = excluded.row_count, column_count = excluded.column_count, "
            "column_names = excluded.column_names, counted_at = CURRENT_TIMESTAMP",
            (pipeline_run_id, relative_path, source_name(relative_path), c["checksum"], c["rows"],
             len(c["columns"]), c["columns"]))
    return counts


def read_raw_counts(conn, pipeline_run_id: str) -> dict[str, dict]:
    """Hitungan raw yang dicatat tahap validasi untuk run ini; kosong bila belum ada."""
    return {path: {"checksum": checksum, "rows": rows, "columns": columns or []}
            for path, checksum, rows, columns in conn.execute(
                "SELECT source_file, checksum_sha256, row_count, column_names FROM ops.raw_file_counts "
                "WHERE pipeline_run_id = %s", (pipeline_run_id,)).fetchall()}


def reconcile(conn, pipeline_run_id: str, source: dict[str, dict]) -> bool:
    """Bandingkan hitungan raw (sebelum load) dengan isi Bronze (sesudah load); catat tiga check `block` di ops."""
    per_file, cols = {}, {}
    for relative_path, expected in source.items():
        row = conn.execute(
            "SELECT f.source_file_id, "
            "(SELECT count(*) FROM bronze.raw_records r WHERE r.source_file_id = f.source_file_id), "
            "(SELECT array_agg(DISTINCT k) FROM bronze.raw_records r, "
            "jsonb_object_keys(CASE WHEN jsonb_typeof(r.payload) = 'object' THEN r.payload ELSE '{}'::jsonb END) k "
            "WHERE r.source_file_id = f.source_file_id) "
            "FROM bronze.source_files f WHERE f.source_name = %s AND f.checksum_sha256 = %s",
            (source_name(relative_path), expected["checksum"])).fetchone()
        per_file[relative_path] = {"raw_rows": expected["rows"], "bronze_rows": None if row is None else row[1]}
        cols[relative_path] = {"raw": expected.get("columns", []), "bronze": [] if row is None else sorted(row[2] or [])}
        log.info("%s: raw %s, Bronze %s (bronze.raw_records, source_file_id %s), kolom raw %s, Bronze %s",
                 relative_path, expected["rows"], per_file[relative_path]["bronze_rows"],
                 None if row is None else row[0], len(cols[relative_path]["raw"]), len(cols[relative_path]["bronze"]))
    files_in_bronze = sum(1 for v in per_file.values() if v["bronze_rows"] is not None)
    mismatched = {k: v for k, v in per_file.items() if v["raw_rows"] != v["bronze_rows"]}
    record_check(conn, pipeline_run_id, "bronze_file_count_matches_raw", "bronze", files_in_bronze == len(source),
                 expected=f"{len(source)} files", actual=f"{files_in_bronze} files")
    raw_total = sum(v["raw_rows"] for v in per_file.values())
    bronze_total = sum(v["bronze_rows"] or 0 for v in per_file.values())
    record_check(conn, pipeline_run_id, "bronze_row_count_matches_raw", "bronze", not mismatched,
                 expected=f"{raw_total} rows", actual=f"{bronze_total} rows",
                 details={"per_file": per_file, "mismatched": sorted(mismatched)})
    col_mismatched = {k: v for k, v in cols.items() if set(v["raw"]) != set(v["bronze"])}  # himpunan: urutan tidak dihitung
    record_check(conn, pipeline_run_id, "bronze_column_count_matches_raw", "bronze", not col_mismatched,
                 expected=f"{sum(len(v['raw']) for v in cols.values())} columns",
                 actual=f"{sum(len(v['bronze']) for v in cols.values())} columns",
                 details={"mismatched": col_mismatched})
    return files_in_bronze == len(source) and not mismatched and not col_mismatched


def run(conn, pipeline_run_id: str, raw_dir: Path | None = None) -> dict:
    raw_dir = raw_dir or RAW_DIR
    # 1. hitungan raw sebelum load: diambil dari ops (dicatat tahap validasi); bila belum ada, dihitung dan dicatat sekarang
    source = read_raw_counts(conn, pipeline_run_id)
    if set(source) != set(RAW_SOURCE_FILES):
        source = record_raw_counts(conn, pipeline_run_id, raw_dir)
    log.info("Raw: %s file, %s record", len(source), sum(v["rows"] for v in source.values()))
    loaded_total = already_loaded_rows = skipped_files = 0
    for relative_path in RAW_SOURCE_FILES:  # 2. muat
        with log_phase(log, relative_path, "cek checksum, bila baru muat ke bronze.source_files + bronze.raw_records"):
            loaded = load_file(conn, raw_dir, relative_path, pipeline_run_id)
        if loaded is None:
            skipped_files += 1
            already_loaded_rows += source[relative_path]["rows"]
            log.info("%s: checksum sama, dilewati", relative_path)
        else:
            loaded_total += loaded
            log.info("%s: %s record dimuat", relative_path, loaded)
    log.info("Bronze selesai: %s record baru, %s file dilewati", loaded_total, skipped_files)
    # 3. bandingkan; check `block` yang gagal menghentikan DAG di quality_gate
    with log_phase(log, "rekonsiliasi", "hitungan raw (ops.raw_file_counts) vs isi Bronze per file"):
        ok = reconcile(conn, pipeline_run_id, source)
    if not ok:
        log.error("Hitungan Bronze tidak sama dengan raw; lihat ops.quality_check_results")
    # rows_in = seluruh record raw; file yang checksum-nya sudah ada dihitung sebagai duplikat tersisih
    return {"rows_in": sum(v["rows"] for v in source.values()), "rows_accepted": loaded_total,
            "rows_rejected": 0, "rows_deduplicated": already_loaded_rows}
