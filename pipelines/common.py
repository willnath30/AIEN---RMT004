"""Helper bersama DAG dan layer: koneksi lokal dan pencatatan status ke schema `ops`.

Satu baris per run dan satu baris per tahap. Rerun memperbarui baris yang sama lewat ON CONFLICT.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from contextlib import contextmanager
from pathlib import Path

from shared.db import apply_sql_file, connect

log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = PROJECT_ROOT / "database" / "schemas"
RAW_DIR = Path(os.getenv("RAW_DATA_DIR", PROJECT_ROOT / "data" / "raw"))


# 19 file data (README bagian 6). manifest.json tidak dimuat ke Bronze.
RAW_SOURCE_FILES = [
    "operational/customers.json", "operational/customer_profiles.json", "operational/customer_addresses.json",
    "operational/products.json", "operational/product_categories.json", "operational/stores.json",
    "operational/sales_channels.json", "operational/promotions.json", "operational/orders.json",
    "operational/order_items.json", "operational/order_promotions.json",
    "events/payment_events.json", "events/refund_events.json", "events/return_events.json",
    "events/support_events.json", "events/web_events.json",
    "inventory/inventory_snapshots.csv",
    "reference/campaign_spend.csv", "reference/city_reference.json",
]


class QualityGateFailed(RuntimeError):
    """Quality gate menolak data; DAG tidak boleh melanjutkan ke Gold."""


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@contextmanager
def log_phase(logger, name: str, what: str):
    """Tulis ke log task Airflow: bagian apa yang mulai, apa yang dikerjakan, dan berapa detik."""
    logger.info("[mulai] %s: %s", name, what)
    start = time.perf_counter()
    try:
        yield
    except Exception:
        logger.error("[gagal] %s setelah %.1f detik", name, time.perf_counter() - start)
        raise
    logger.info("[selesai] %s: %.1f detik", name, time.perf_counter() - start)


@contextmanager
def tracked_step(pipeline_run_id: str, step: str, *, attempt: int = 1, last: bool = False):
    """Catat satu tahap ke ops. Yield (connection, stats).

    Isi stats['rows_in'|'rows_accepted'|'rows_rejected'|'rows_deduplicated'] dan stats['status'] ('skipped' bila tahap belum diimplementasi).
    Sukses -> commit semua pekerjaan tahap + status. Gagal -> rollback pekerjaan, catat error, raise ulang.
    `last=True` menutup run pada transaksi yang sama: `succeeded`, atau `incomplete` bila ada tahap `skipped`.
    """
    conn = connect("local")
    try:
        apply_sql_file(conn, SCHEMA_DIR / "ops.sql")  # idempotent; ops harus ada sebelum bisa mencatat
        conn.execute(
            "INSERT INTO ops.pipeline_runs (pipeline_run_id, status) VALUES (%s, 'running') "
            "ON CONFLICT (pipeline_run_id) DO UPDATE SET status = 'running', finished_at = NULL, error_message = NULL",
            (pipeline_run_id,),
        )
        conn.execute(
            "INSERT INTO ops.pipeline_step_runs (pipeline_run_id, step, status, attempt) VALUES (%s, %s, 'running', %s) "
            "ON CONFLICT (pipeline_run_id, step) DO UPDATE SET status = 'running', attempt = excluded.attempt, "
            "started_at = CURRENT_TIMESTAMP, finished_at = NULL, error_message = NULL, "
            "rows_in = NULL, rows_accepted = NULL, rows_rejected = NULL, rows_deduplicated = NULL",
            (pipeline_run_id, step, attempt),
        )
        conn.commit()
        stats: dict = {}
        start = time.perf_counter()
        try:
            yield conn, stats
            conn.execute(
                "UPDATE ops.pipeline_step_runs SET status = %s, finished_at = CURRENT_TIMESTAMP, "
                "rows_in = %s, rows_accepted = %s, rows_rejected = %s, rows_deduplicated = %s "
                "WHERE pipeline_run_id = %s AND step = %s",
                (stats.get("status", "succeeded"), stats.get("rows_in"), stats.get("rows_accepted"),
                 stats.get("rows_rejected"), stats.get("rows_deduplicated"), pipeline_run_id, step),
            )
            if last:
                # Semua tahap lolos tetapi ada yang skipped: run belum lengkap, jadi incomplete.
                conn.execute(
                    "UPDATE ops.pipeline_runs SET finished_at = CURRENT_TIMESTAMP, status = CASE WHEN EXISTS "
                    "(SELECT 1 FROM ops.pipeline_step_runs WHERE pipeline_run_id = %s AND status = 'skipped') "
                    "THEN 'incomplete' ELSE 'succeeded' END WHERE pipeline_run_id = %s",
                    (pipeline_run_id, pipeline_run_id))
            conn.commit()
            log.info("[tahap %s] %s dalam %.1f detik | rows_in %s, accepted %s, rejected %s, deduplicated %s "
                     "-> ops.pipeline_step_runs", step, stats.get("status", "succeeded"),
                     time.perf_counter() - start, stats.get("rows_in"), stats.get("rows_accepted"),
                     stats.get("rows_rejected"), stats.get("rows_deduplicated"))
        except Exception as exc:
            conn.rollback()
            message = f"{type(exc).__name__}: {exc}"[:2000]
            conn.execute(
                "UPDATE ops.pipeline_step_runs SET status = 'failed', finished_at = CURRENT_TIMESTAMP, "
                "error_message = %s WHERE pipeline_run_id = %s AND step = %s", (message, pipeline_run_id, step))
            conn.execute(
                "UPDATE ops.pipeline_runs SET status = 'failed', finished_at = CURRENT_TIMESTAMP, "
                "error_message = %s WHERE pipeline_run_id = %s", (f"[{step}] {message}", pipeline_run_id))
            conn.commit()
            raise
    finally:
        conn.close()


def record_check(conn, pipeline_run_id: str, check_name: str, layer: str, passed: bool, *,
                 action: str = "block", expected: str | None = None, actual: str | None = None,
                 details: dict | None = None) -> None:
    """Catat satu hasil check (upsert). `action` = tindakan bila gagal: warn | quarantine | block."""
    conn.execute(
        "INSERT INTO ops.quality_check_results (pipeline_run_id, check_name, layer, passed, action, expected, actual, "
        "details) VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb) "
        "ON CONFLICT (pipeline_run_id, check_name) DO UPDATE SET layer = excluded.layer, passed = excluded.passed, "
        "action = excluded.action, expected = excluded.expected, actual = excluded.actual, details = excluded.details, "
        "checked_at = CURRENT_TIMESTAMP",
        (pipeline_run_id, check_name, layer, passed, action, expected, actual,
         None if details is None else json.dumps(details)),
    )


def check_row_identity(conn, pipeline_run_id: str, layer: str, stats: dict) -> bool:
    """rows_in = rows_accepted + rows_rejected + rows_deduplicated. Setiap record input harus tercatat di salah satunya."""
    rows_in, accepted = stats["rows_in"], stats["rows_accepted"]
    rejected, deduplicated = stats.get("rows_rejected", 0), stats.get("rows_deduplicated", 0)
    total = accepted + rejected + deduplicated
    passed = rows_in == total
    record_check(conn, pipeline_run_id, f"{layer}_row_identity", layer, passed, expected=str(rows_in),
                 actual=f"{accepted}+{rejected}+{deduplicated}={total}")
    return passed
