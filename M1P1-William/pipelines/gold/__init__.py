"""Layer Gold. Aturan tanggal bisnis yang dipakai bersama oleh build_gold.py dan gold_validation.py."""

# Tanggal bisnis = tanggal UTC, sesuai README. Dalam UTC, order mencakup tepat 90 hari, sama dengan rentang
# campaign_spend.spend_date dan inventory_snapshots.snapshot_date. Untuk zona lain, cukup ubah baris ini.
BUSINESS_TZ = "UTC"


def business_date(column: str) -> str:
    """Ekspresi SQL: DATE bisnis dari kolom TIMESTAMPTZ. Zona ditulis eksplisit, tidak bergantung pada TimeZone sesi."""
    return f"(({column}) AT TIME ZONE '{BUSINESS_TZ}')::date"
