"""Aturan Silver yang tidak bergantung pada bentuk data tertentu.

Kode per entitas (pemetaan kolom, referensi, versi temporal) ada di build_silver.py. Setiap aturan mengembalikan
nilai bersih atau melempar `Reject` dengan kode alasan. Pemanggil lalu menulis lokasi baris Bronze dan alasannya
ke silver.rejected_records lewat `quarantine`.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Callable, Hashable, Iterable, Mapping

UTC = timezone.utc


class Reject(ValueError):
    """Record tidak valid. `code` tetap dan disimpan di rejected_records.reason_code."""

    def __init__(self, code: str, detail: str | None = None):
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code
        self.detail = detail


def to_utc(value: object, *, assume_offset_hours: float | None = None) -> datetime:
    """Baca string ISO 8601 (atau datetime) dan kembalikan datetime UTC yang punya zona.

    Timestamp tanpa offset ditolak kecuali `assume_offset_hours` diisi. Menebak zona bisa menggeser tanggal
    bisnis tanpa terlihat, jadi isi parameter ini hanya bila zona sumbernya sudah pasti.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            raise Reject("bad_timestamp", value) from None
    elif value is None or (isinstance(value, str) and not value.strip()):
        raise Reject("missing_timestamp")
    else:
        raise Reject("bad_timestamp", repr(value))  # mis. angka epoch: satuannya tidak diketahui, jadi tidak ditebak
    if parsed.tzinfo is None:
        if assume_offset_hours is None:
            raise Reject("timestamp_without_timezone", str(value))
        parsed = parsed.replace(tzinfo=timezone(timedelta(hours=assume_offset_hours)))
    return parsed.astimezone(UTC)


def normalize_status(value: object, mapping: Mapping[str, str]) -> str:
    """Ubah status raw ke ejaan kanonik (huruf besar/kecil dan spasi tepi diabaikan). Nilai tak dikenal ditolak.

    Kunci `mapping` harus sudah huruf kecil.
    """
    key = str(value).strip().lower() if value is not None else ""
    if key not in mapping:
        raise Reject("unknown_status", str(value))
    return mapping[key]


def non_negative(value: object, field: str, *, allow_zero: bool = True) -> float:
    """Quantity dan nominal harus angka >= 0 (README: quantity negatif ditolak).

    Untuk quantity, nol juga tidak masuk akal: panggil dengan allow_zero=False. Harga 0 tetap boleh.
    """
    if isinstance(value, bool):
        raise Reject(f"{field}_not_numeric", str(value))
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        raise Reject(f"{field}_not_numeric", str(value)) from None
    if number in (float("inf"), float("-inf")) or number != number:
        raise Reject(f"{field}_not_finite", str(value))
    if number < 0 or (number == 0 and not allow_zero):
        raise Reject(f"{field}_negative", str(value))
    return number


def require_reference(value: Hashable | None, known: set, field: str) -> Hashable:
    """Cek referensi ke himpunan kunci yang diterima di tabel Silver induk."""
    if value is None or value not in known:
        raise Reject(f"{field}_orphan", str(value))
    return value


def dedupe_latest(rows: Iterable[dict], key: Callable[[dict], Hashable],
                  order: Callable[[dict], object]) -> tuple[list[dict], list[dict]]:
    """Simpan satu baris per kunci, yaitu yang `order(row)`-nya tertinggi.

    Setiap baris berupa dict yang membawa `line_no` Bronze. Bila `order` sama, baris Bronze yang lebih awal
    (line_no terkecil) dipertahankan: kemunculan pertama dianggap asli, baris identik sesudahnya duplikat.
    Contoh: ORD-000001 menyimpan ORDER-ROW-0000001, bukan ORDER-ROW-DUPLICATE-0001. Hasilnya sama untuk urutan
    input apa pun. return (kept, dropped); len(dropped) = rows_deduplicated.
    """
    best: dict[Hashable, dict] = {}
    dropped: list[dict] = []
    for row in rows:
        k = key(row)
        current = best.get(k)
        if current is None:
            best[k] = row
            continue
        rank_new, rank_old = (order(row), -row["line_no"]), (order(current), -current["line_no"])
        if rank_new > rank_old:
            dropped.append(current)
            best[k] = row
        else:
            dropped.append(row)
    return list(best.values()), dropped


def quarantine(conn, pipeline_run_id: str, source_name: str, source_file_id: int, line_no: int,
               exc: Reject, source_record_id: str | None = None) -> None:
    """Tulis satu penolakan. Rerun memperbarui run id dan detail, tetapi status tinjauan tetap (upsert)."""
    conn.execute(
        "INSERT INTO silver.rejected_records (source_file_id, line_no, reason_code, source_name, "
        "source_record_id, reason_detail, pipeline_run_id) VALUES (%s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (source_file_id, line_no, reason_code) DO UPDATE SET "
        "reason_detail = excluded.reason_detail, pipeline_run_id = excluded.pipeline_run_id, "
        "rejected_at = CURRENT_TIMESTAMP",
        (source_file_id, line_no, exc.code, source_name, source_record_id, exc.detail, pipeline_run_id),
    )
