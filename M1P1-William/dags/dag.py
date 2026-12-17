"""Entrypoint pipeline P1M1: raw files -> Bronze -> Silver -> quality gate -> Gold, dicatat di schema `ops`.

DAG dijalankan manual. `pipeline_run_id` = Airflow `run_id`, jadi retry atau clear satu tahap memakai id yang sama
(upsert di ops), sedangkan run baru mendapat id baru. Karena itu Bronze melewati file yang sudah pernah dimuat.

Kontrak layer: modul `pipelines.<layer>.build_<layer>` menyediakan `run(connection, pipeline_run_id) -> dict | None`
yang boleh berisi rows_in, rows_accepted, dan rows_rejected. Bila modulnya belum ada, tahap dicatat `skipped`.
"""

from __future__ import annotations

import importlib
import json
import logging
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from pipelines.bronze.build_bronze import record_raw_counts
from pipelines.common import (
    log_phase,
    RAW_DIR,
    RAW_SOURCE_FILES,
    SCHEMA_DIR,
    QualityGateFailed,
    check_row_identity,
    tracked_step,
)
from pipelines.gold.gold_validation import run_gold_checks, run_reconciliation
from pipelines.silver.silver_validation import run_silver_entity_checks, run_silver_reject_checks

log = logging.getLogger(__name__)

GOLD_TABLES = ["order_360", "customer_daily", "product_daily", "channel_campaign_daily", "executive_kpis_daily"]



def _skipped(conn, run_id: str, step: str) -> bool:
    """True bila tahap itu belum diimplementasi (dicatat skipped) di run ini."""
    row = conn.execute("SELECT status FROM ops.pipeline_step_runs WHERE pipeline_run_id = %s AND step = %s",
                       (run_id, step)).fetchone()
    return row is None or row[0] == "skipped"


def _tracked(step: str, context, **kwargs):
    return tracked_step(context["run_id"], step, attempt=context["ti"].try_number, **kwargs)


def validate_manifest(**context):
    """Pastikan 19 file data ada dan terbaca, lalu catat jumlah file dan record-nya ke ops.

`manifest.json` tidak dibaca. Nama tahap mengikuti README ("validate manifest dan raw files").
"""
    try:
        with _tracked("validate_manifest", context) as (conn, stats):
            missing = [f for f in RAW_SOURCE_FILES if not (RAW_DIR / f).is_file()]
            if missing:
                raise FileNotFoundError(f"{len(missing)} file raw hilang: {missing}")
            counts = record_raw_counts(conn, context["run_id"], RAW_DIR)  # file + record raw, dicatat di ops sebelum Bronze
            log.info("Raw: %s file, %s record (dicatat di ops.raw_file_counts)", len(counts),
                     sum(c["rows"] for c in counts.values()))
            for path, c in counts.items():
                log.info("%s [%s]: %s record, %s kolom, sha256 %s -> ops.raw_file_counts",
                         path, path.rsplit(".", 1)[-1], c["rows"], len(c["columns"]), c["checksum"][:12])
            stats.update(rows_in=len(RAW_SOURCE_FILES), rows_accepted=len(RAW_SOURCE_FILES), rows_rejected=0)
    except (FileNotFoundError, ValueError) as exc:  # ValueError termasuk JSON raw yang rusak
        # File hilang atau rusak tidak akan pulih dengan retry, jadi tahap langsung gagal.
        raise AirflowFailException(str(exc)) from exc


def init_schemas(**context):
    with _tracked("init_schemas", context) as (conn, stats):
        applied = 0
        for schema in ("ops", "bronze", "silver", "gold"):
            path = SCHEMA_DIR / f"{schema}.sql"
            if path.is_file():
                conn.execute(path.read_text(encoding="utf-8"))
                applied += 1
            else:
                log.warning("%s belum ada; hanya membuat schema kosong", path.name)
                conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        for schema, n in conn.execute(
                "SELECT table_schema, count(*) FROM information_schema.tables "
                "WHERE table_schema IN ('ops', 'bronze', 'silver', 'gold') GROUP BY 1 ORDER BY 1").fetchall():
            log.info("schema %s: %s tabel", schema, n)
        stats.update(rows_in=4, rows_accepted=applied, rows_rejected=4 - applied)


def _run_layer(step: str, module: str, layer: str | None, context, *, fail_once: bool = False):
    """Jalankan modul layer. `layer` bukan None -> hitungan wajib ada dan identitas baris dicek (bronze, silver)."""
    with _tracked(step, context) as (conn, stats):
        if fail_once and context["ti"].try_number == 1:  # param fail_once: memperagakan retry
            raise ConnectionError("Simulasi gangguan sementara sebelum load Bronze dimulai")
        try:
            module_obj = importlib.import_module(module)
        except ModuleNotFoundError as exc:
            if exc.name not in (module, module.rpartition(".")[0]):
                raise
            log.warning("%s belum ada; tahap %s dicatat skipped", module, step)
            stats["status"] = "skipped"
            return
        stats.update(module_obj.run(conn, context["run_id"]) or {})
        if layer:
            missing = [k for k in ("rows_in", "rows_accepted") if k not in stats]
            if missing:
                raise ValueError(f"{module}.run harus mengembalikan {missing} (jumlah input dan hasil wajib dicatat)")
            stats.setdefault("rows_rejected", 0)
            stats.setdefault("rows_deduplicated", 0)
            if not check_row_identity(conn, context["run_id"], layer, stats):
                log.warning("identitas baris %s tidak cocok; gate akan memutuskan", layer)


def load_bronze(**context):
    _run_layer("load_bronze", "pipelines.bronze.build_bronze", "bronze", context, fail_once=context["params"]["fail_once"])


def build_silver(**context):
    _run_layer("build_silver", "pipelines.silver.build_silver", "silver", context)


def build_gold(**context):
    _run_layer("build_gold", "pipelines.gold.build_gold", None, context)


def quality_gate(**context):
    """Hanya check gagal ber-action `block` yang menghentikan DAG; `warn`/`quarantine` dicatat dan dilanjutkan."""
    try:
        with _tracked("quality_gate", context) as (conn, stats):
            if not _skipped(conn, context["run_id"], "build_silver"):
                with log_phase(log, "check reject Silver", "rows_rejected build_silver vs silver.rejected_records"):
                    run_silver_reject_checks(conn, context["run_id"])  # komposisi reject per sumber dan alasan
                with log_phase(log, "check tabel Silver", "kunci unik, tidak negatif, referensi, lineage ke Bronze"):
                    run_silver_entity_checks(conn, context["run_id"])  # kunci, nilai, referensi, dan aturan bisnis Silver
                conn.commit()  # hasil check disimpan dulu supaya tidak ikut hilang bila gate gagal dan tahap di-rollback
            rows = conn.execute(
                "SELECT check_name, passed, action, expected, actual FROM ops.quality_check_results "
                "WHERE pipeline_run_id = %s ORDER BY layer, check_name", (context["run_id"],)).fetchall()
            for name, passed, action, expected, actual in rows:
                log.info("%s %s (%s): expected %s, actual %s",
                         "LULUS" if passed else "GAGAL", name, action, expected, actual)
            failed = [(name, action) for name, passed, action, _, _ in rows if not passed]
            blocking = [name for name, action in failed if action == "block"]
            stats.update(rows_in=len(rows), rows_accepted=len(rows) - len(failed), rows_rejected=len(failed))
            for name, action in failed:
                if action != "block":
                    log.warning("check %s gagal (action=%s), DAG dilanjutkan", name, action)
            if blocking:
                raise QualityGateFailed(f"{len(blocking)} check memblokir gagal: {blocking}")
            if not _skipped(conn, context["run_id"], "build_silver") and "silver_row_identity" not in {r[0] for r in rows}:
                raise QualityGateFailed("Silver sudah dibangun tetapi tidak ada satu pun check identitas baris tercatat")
    except QualityGateFailed as exc:
        raise AirflowFailException(str(exc)) from exc  # data salah tidak diperbaiki retry


def validate_gold(**context):
    with _tracked("validate_gold", context, last=True) as (conn, stats):
        counts = {}
        for table in GOLD_TABLES:
            counts[table] = conn.execute(f"SELECT count(*) FROM gold.{table}").fetchone()[0]
        log.info("baris Gold: %s", counts)
        if _skipped(conn, context["run_id"], "build_gold"):
            return  # tidak ada Gold untuk diperiksa; run akan berstatus incomplete
        recon = run_reconciliation(conn, context["run_id"])
        log.info("Rekonsiliasi Gold dengan Silver\n%-24s | %18s | %18s | %10s | %s", "Check", "Expected Silver",
                 "Expected Gold", "Different", "Status")
        for name, silver, gold, different, passed in recon:
            log.info("%-24s | %18s | %18s | %10s | %s", name, silver, gold, different, passed)
        results = run_gold_checks(conn, context["run_id"])
        for name, action, passed, violations in results:
            if passed:
                log.info("LULUS %s (%s): 0 pelanggaran", name, action)
            else:
                log.warning("check Gold %s gagal (action=%s, %s pelanggaran)", name, action, violations)
        blocking = [f"gold_recon_{name}" for name, *_, passed in recon if not passed]
        blocking += [name for name, action, passed, _ in results if not passed and action == "block"]
        failed = blocking + [name for name, action, passed, _ in results if not passed and action != "block"]
        total = len(recon) + len(results)
        stats.update(rows_in=total, rows_accepted=total - len(failed), rows_rejected=len(failed))
        if blocking:
            conn.commit()  # hasil check disimpan dulu supaya tidak ikut hilang saat tracked_step me-rollback tahap
            raise AirflowFailException(f"{len(blocking)} check Gold memblokir gagal: {blocking}")


with DAG(
    "p1m1_omnichannel_retail",
    description="Raw -> Bronze -> Silver -> Gold (PostgreSQL lokal) dengan quality gate dan metadata di ops",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),  # zona ini hanya untuk jadwal dan tampilan Airflow; timestamp data diubah ke UTC di Silver
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"fail_once": Param(False, type="boolean")},
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
    tags=["AIEN", "P1M1"],
) as dag:
    t_manifest = PythonOperator(task_id="validate_manifest", python_callable=validate_manifest)
    t_schemas = PythonOperator(task_id="init_schemas", python_callable=init_schemas)
    t_bronze = PythonOperator(task_id="load_bronze", python_callable=load_bronze)
    t_silver = PythonOperator(task_id="build_silver", python_callable=build_silver)
    t_gate = PythonOperator(task_id="quality_gate", python_callable=quality_gate, retries=0)
    t_gold = PythonOperator(task_id="build_gold", python_callable=build_gold)
    t_validate = PythonOperator(task_id="validate_gold", python_callable=validate_gold)

    t_manifest >> t_schemas >> t_bronze >> t_silver >> t_gate >> t_gold >> t_validate
