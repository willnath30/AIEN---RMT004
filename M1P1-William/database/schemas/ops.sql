-- ops: log pipeline (run, tahap, hasil quality check, hitungan raw). Dipakai DAG `dags/dag.py` (README bagian 8).
-- Idempotent: aman dijalankan ulang.

CREATE SCHEMA IF NOT EXISTS ops;

-- Satu baris per eksekusi pipeline. `pipeline_run_id` dikirim DAG ke semua layer.
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    pipeline_run_id TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'incomplete', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    error_message TEXT
);

-- Satu baris per (run, tahap). Rerun tahap yang sama = upsert.
-- Identitas baris: rows_in = rows_accepted + rows_rejected + rows_deduplicated.
CREATE TABLE IF NOT EXISTS ops.pipeline_step_runs (
    pipeline_run_id TEXT NOT NULL REFERENCES ops.pipeline_runs (pipeline_run_id),
    step TEXT NOT NULL CHECK (step IN (
        'validate_manifest', 'init_schemas', 'load_bronze', 'build_silver',
        'quality_gate', 'build_gold', 'validate_gold')),
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'skipped')),
    attempt INTEGER NOT NULL DEFAULT 1,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    rows_in BIGINT,
    rows_accepted BIGINT,
    rows_rejected BIGINT,
    rows_deduplicated BIGINT,
    error_message TEXT,
    PRIMARY KEY (pipeline_run_id, step)
);

-- Hasil tiap quality check / rekonsiliasi. Hanya action `block` yang menghentikan DAG.
CREATE TABLE IF NOT EXISTS ops.quality_check_results (
    pipeline_run_id TEXT NOT NULL REFERENCES ops.pipeline_runs (pipeline_run_id),
    check_name TEXT NOT NULL,
    layer TEXT NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
    passed BOOLEAN NOT NULL,
    action TEXT NOT NULL DEFAULT 'block' CHECK (action IN ('warn', 'quarantine', 'block')),
    expected TEXT,
    actual TEXT,
    details JSONB,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (pipeline_run_id, check_name)
);

-- Hitungan file, record, dan kolom raw, diambil sebelum Bronze dimuat.
-- Bronze dibandingkan terhadap angka ini. Satu baris per (run, file); rerun = upsert.
CREATE TABLE IF NOT EXISTS ops.raw_file_counts (
    pipeline_run_id TEXT NOT NULL REFERENCES ops.pipeline_runs (pipeline_run_id),
    source_file TEXT NOT NULL,
    source_name TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    row_count BIGINT NOT NULL,
    column_count INTEGER,
    column_names TEXT[],
    counted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (pipeline_run_id, source_file)
);

CREATE INDEX IF NOT EXISTS quality_check_results_failed_idx
    ON ops.quality_check_results (pipeline_run_id) WHERE NOT passed;
