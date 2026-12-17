# Milestone 1: Omnichannel Retail Data Pipeline

Pipeline data untuk perusahaan retail omnichannel (WEB, MOBILE_APP, MARKETPLACE, STORE). Data mentah berupa 19 file
JSON dan CSV diolah menjadi lima tabel Gold. Tabel Gold ini dibaca oleh NL-to-SQL engine untuk menjawab pertanyaan
bisnis dalam bahasa alami.

Alurnya: raw files -> Bronze -> Silver -> quality gate -> Gold. Semuanya berjalan di PostgreSQL lokal dan
diorkestrasi Airflow. Status, jumlah baris, dan hasil check setiap tahap dicatat di schema `ops`.

## Isi folder

| Path | Isi |
|---|---|
| `dags/dag.py` | DAG Airflow `p1m1_omnichannel_retail`, entrypoint pipeline |
| `database/schemas/ops.sql` | Metadata run, status tahap, hasil check, hitungan file raw |
| `database/schemas/bronze.sql` | Payload asli (JSONB) beserta nama file, nomor baris, checksum, dan run |
| `database/schemas/silver.sql` | Tabel bertipe dan ter-normalisasi, ditambah `silver.rejected_records` |
| `pipelines/bronze/` | Load file raw ke Bronze, append-only. File yang sudah dimuat tidak dimuat ulang |
| `pipelines/silver/` | Normalisasi, deduplikasi, aturan reject, dan check Silver |
| `pipelines/gold/` | Build lima tabel Gold, check Gold, dan rekonsiliasi Silver vs Gold |
| `pipelines/common.py` | Helper bersama DAG: pencatatan tahap ke `ops` dan daftar file raw |
| `shared/db.py` | Koneksi PostgreSQL yang dipakai pipeline dan engine |
| `engine/` | NL-to-SQL engine (API FastAPI dan benchmark) yang membaca Gold |
| `evidence/` | Screenshot run Airflow dan hasil 25 pertanyaan ke engine |

Schema Gold memakai kontrak `database/schemas/gold.sql` dari starter project dan tidak diubah.

## Alur DAG

```text
validate_manifest -> init_schemas -> load_bronze -> build_silver -> quality_gate -> build_gold -> validate_gold
```

| Tahap | Yang dilakukan |
|---|---|
| `validate_manifest` | Memastikan 19 file raw ada dan terbaca. Jumlah record dan checksum tiap file dicatat ke `ops` |
| `init_schemas` | Menjalankan `ops.sql`, `bronze.sql`, `silver.sql`, `gold.sql`. Aman dijalankan ulang |
| `load_bronze` | Memuat setiap baris raw apa adanya. Baris rusak dan duplikat tetap disimpan |
| `build_silver` | Membangun ulang Silver dari Bronze: waktu ke UTC, status dinormalisasi, dedup per kunci, cek referensi, versi temporal. Baris yang ditolak masuk `silver.rejected_records` dengan alasannya |
| `quality_gate` | Check Bronze dan Silver. Satu check `block` yang gagal menghentikan DAG sebelum Gold |
| `build_gold` | Membangun ulang `order_360`, `customer_daily`, `product_daily`, `channel_campaign_daily`, `executive_kpis_daily` |
| `validate_gold` | Rekonsiliasi Silver vs Gold (jumlah order, gross, diskon, ongkir, captured, refund, net, unit, spend, tiket, return) dan check business rule Gold |

`pipeline_run_id` sama dengan `run_id` Airflow dan dibawa ke setiap layer. DAG bisa dijalankan ulang tanpa
menggandakan data.

## Keputusan transformasi utama

- Semua timestamp disimpan dalam UTC. Tanggal bisnis Gold juga memakai UTC.
- Duplikat dibuang di Silver dengan kunci deterministik. Baris yang tidak valid ditolak beserta alasannya, tidak dihapus diam-diam.
- Return yang masih berstatus REQUESTED pada order yang belum dikirim ditolak sebagai `return_before_fulfillment`.
- Promo yang dipakai di luar masa berlakunya tetap dihitung, karena potongannya sudah tercermin di pembayaran. Baris ini ditandai `within_validity = false` dan dilaporkan oleh check `warn`.
- Revenue dihitung dari uang yang benar-benar masuk. Order tanpa payment captured tetap dihitung sebagai order, tetapi nilai uang dan unitnya 0.
- Refund dibukukan ke tanggal order. Kategori produk dan profil customer memakai versi yang berlaku saat order dibuat.
- Stockout dihitung per produk: total stok semua lokasi pada tanggal itu sama dengan 0.

## Cara menjalankan

### 1. Siapkan starter project

Folder ini berisi kode submission saja. Jalankan di dalam starter project milestone, yang menyediakan:

- `data/raw/` berisi 19 file data (lihat struktur di README starter project)
- `database/schemas/gold.sql`
- `ui/`, `pyproject.toml`, dan `.env.example`

Salin isi folder ini ke root starter project, timpa file dengan nama yang sama.

### 2. Siapkan PostgreSQL dan Airflow

Pipeline butuh PostgreSQL 16 dan Airflow 2.10.5 (Python 3.11). Image Airflow perlu paket tambahan:

```text
psycopg2-binary==2.9.10
pg8000>=1.31,<2
python-dotenv>=1.0,<2
```

Container Airflow perlu:

- root starter project di-mount ke `/opt/project`
- `AIRFLOW__CORE__DAGS_FOLDER=/opt/project/dags`
- `PYTHONPATH=/opt/project`
- `RAW_DATA_DIR=/opt/project/data/raw`
- `ANALYTICS_DB_TARGET=local`, ditambah `LOCAL_DATABASE_URL` (atau `LOCAL_POSTGRES_HOST`, `_PORT`, `_DB`, `_USER`,
  `_PASSWORD`) yang menunjuk ke PostgreSQL di atas

Isi kredensial database hanya di `.env` atau environment lokal. Jangan di-commit.

### 3. Jalankan DAG

1. Buka UI Airflow, lalu aktifkan DAG `p1m1_omnichannel_retail` (DAG dibuat dalam keadaan pause).
2. Klik Trigger DAG. Bisa juga lewat CLI di container Airflow:

   ```bash
   airflow dags unpause p1m1_omnichannel_retail
   airflow dags trigger p1m1_omnichannel_retail
   ```

3. Tunggu ketujuh task berstatus `success`. Contohnya ada di `evidence/airflow_run.png`.
4. Cek hasil di PostgreSQL:

   ```sql
   SELECT * FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1;
   SELECT count(*) FROM gold.order_360;  -- 9.990 order
   ```

Pada run terakhir hasilnya: check Bronze 4/4 lulus, Silver 70 block lulus dan 1 warn (promo di luar masa berlaku),
Gold 45/45 lulus, total 31.188 baris Gold.

### 4. Jalankan NL-to-SQL engine (mode mock)

Di `.env` lokal, isi `ANALYTICS_DB_TARGET=local`, `NL2SQL_PROVIDER=mock`, dan `LOCAL_DATABASE_URL` yang menunjuk ke
PostgreSQL lokal. Lalu jalankan dari root starter project:

```powershell
uv sync
uv run python -m uvicorn engine.api.main:app --port 8000
```

Di terminal kedua:

```powershell
uv run python -m streamlit run ui/app.py --server.port 8501
```

Buka `http://localhost:8501`. Untuk menjalankan 25 pertanyaan benchmark sekaligus:

```powershell
uv run python -m engine.benchmarks.run_benchmark
```

Jawaban engine untuk 25 pertanyaan ada di `evidence/sample_engine_queries.md`.
