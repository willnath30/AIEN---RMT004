"""Gold layer: full refresh dari Silver dalam satu transaksi (dipanggil DAG lewat run)."""
from pipelines.gold import business_date
import logging

log = logging.getLogger(__name__)

GOLD_TABLES = ("executive_kpis_daily", "channel_campaign_daily", "product_daily", "customer_daily", "order_360")

# order_360: agregat per order dulu (satu baris per order_id di setiap CTE), baru di-join, supaya nilai tidak berlipat.
# Revenue dihitung dari uang yang benar-benar masuk: order tanpa capture tetap satu baris, tetapi semua kolom uangnya 0.
# Unit, item, dan promo tetap dihitung sebagai pesanan. return_status = tahap return terakhir atau NONE; status order
# disalin dari Silver tanpa diubah.
ORDER_360_SQL = f"""
INSERT INTO gold.order_360 (
    order_id, customer_id, order_date, sales_channel, store_id,
    gross_merchandise_value, discount_amount, shipping_revenue, captured_payment_amount, refunded_amount, net_revenue,
    item_count, unit_quantity, order_status, payment_status, return_status, promotion_count, first_order_flag,
    pipeline_run_id)
WITH i AS (SELECT order_id, sum(quantity * unit_price) AS gmv, sum(item_discount_amount) AS item_disc,
                  count(*) AS item_count, sum(quantity) AS units
           FROM silver.order_items GROUP BY order_id),
     pr AS (SELECT order_id, sum(discount_amount) AS promo_disc, count(*) AS promotion_count
            FROM silver.order_promotions GROUP BY order_id),
     rf AS (SELECT order_id, sum(amount) AS refunded
            FROM silver.refund_events WHERE event_type = 'REFUND_COMPLETED' GROUP BY order_id),
     rt AS (SELECT order_id, CASE WHEN bool_or(event_type = 'RETURN_CLOSED') THEN 'CLOSED'
                                  WHEN bool_or(event_type = 'RETURN_RECEIVED') THEN 'RECEIVED'
                                  ELSE 'REQUESTED' END AS stage
            FROM silver.return_events GROUP BY order_id),
     f AS (SELECT order_id,
                  row_number() OVER (PARTITION BY customer_id ORDER BY ordered_at_utc, order_id) = 1 AS first_order
           FROM silver.orders),
     v AS (SELECT o.order_id, o.customer_id, {business_date("o.ordered_at_utc")} AS order_date,
                  o.sales_channel, o.store_id, o.status, o.shipping_revenue,
                  p.captured_payment_amount, p.payment_status,
                  p.captured_payment_amount > 0 AS paid,
                  coalesce(i.gmv, 0) AS gmv,
                  coalesce(i.item_disc, 0) + coalesce(pr.promo_disc, 0) AS discount,
                  coalesce(rf.refunded, 0) AS refunded,
                  coalesce(i.item_count, 0) AS item_count, coalesce(i.units, 0) AS units,
                  coalesce(pr.promotion_count, 0) AS promotion_count,
                  coalesce(rt.stage, 'NONE') AS return_status, f.first_order
           FROM silver.orders o
           JOIN silver.payments p USING (order_id)
           JOIN f USING (order_id)
           LEFT JOIN i USING (order_id)
           LEFT JOIN pr USING (order_id)
           LEFT JOIN rf USING (order_id)
           LEFT JOIN rt USING (order_id))
SELECT order_id, customer_id, order_date, sales_channel, store_id,
       CASE WHEN paid THEN gmv ELSE 0 END,
       CASE WHEN paid THEN discount ELSE 0 END,
       CASE WHEN paid THEN shipping_revenue ELSE 0 END,
       captured_payment_amount,
       CASE WHEN paid THEN refunded ELSE 0 END,
       CASE WHEN paid THEN gmv - discount + shipping_revenue - refunded ELSE 0 END,
       item_count, units, status, payment_status, return_status, promotion_count, first_order,
       %s
FROM v
"""

# customer_daily: dijumlah dari order_360, ditambah hari yang hanya berisi tiket support.
# Unit hanya dari order yang dibayar. new = tanggal order pertama, repeat = punya order di tanggal sebelumnya,
# active_channel = channel dengan net terbesar hari itu. Baris tanpa order tidak punya flag dan channel.
CUSTOMER_DAILY_SQL = f"""
INSERT INTO gold.customer_daily (
    customer_id, metric_date, order_count, unit_quantity, gross_revenue, net_revenue, refund_amount, return_count,
    support_contacts, active_channel, new_customer_flag, repeat_customer_flag, pipeline_run_id)
WITH o AS (SELECT customer_id, order_date AS metric_date, count(*) AS order_count,
                  coalesce(sum(unit_quantity) FILTER (WHERE captured_payment_amount > 0), 0) AS units,
                  sum(gross_merchandise_value) AS gross, sum(net_revenue) AS net, sum(refunded_amount) AS refund,
                  count(*) FILTER (WHERE return_status <> 'NONE') AS returns
           FROM gold.order_360 GROUP BY customer_id, order_date),
     t AS (SELECT customer_id, {business_date("occurred_at_utc")} AS metric_date, count(*) AS contacts
           FROM silver.support_events WHERE event_type = 'SUPPORT_TICKET_CREATED'
           GROUP BY 1, 2),
     ch AS (SELECT g.customer_id, g.order_date AS metric_date, g.sales_channel, sum(g.net_revenue) AS net,
                   min(s.ordered_at_utc) AS first_at, min(g.order_id) AS first_id
            FROM gold.order_360 g JOIN silver.orders s USING (order_id)
            GROUP BY g.customer_id, g.order_date, g.sales_channel),
     pick AS (SELECT DISTINCT ON (customer_id, metric_date) customer_id, metric_date, sales_channel
              FROM ch ORDER BY customer_id, metric_date, net DESC, first_at, first_id),
     fd AS (SELECT customer_id, order_date AS first_date FROM gold.order_360 WHERE first_order_flag),
     k AS (SELECT customer_id, metric_date FROM o UNION SELECT customer_id, metric_date FROM t)
SELECT k.customer_id, k.metric_date,
       coalesce(o.order_count, 0), coalesce(o.units, 0), coalesce(o.gross, 0), coalesce(o.net, 0),
       coalesce(o.refund, 0), coalesce(o.returns, 0), coalesce(t.contacts, 0),
       pick.sales_channel,
       coalesce(o.order_count, 0) > 0 AND k.metric_date = fd.first_date,
       coalesce(o.order_count, 0) > 0 AND k.metric_date > fd.first_date,
       %s
FROM k
LEFT JOIN o USING (customer_id, metric_date)
LEFT JOIN t USING (customer_id, metric_date)
LEFT JOIN pick USING (customer_id, metric_date)
LEFT JOIN fd USING (customer_id)
"""

# product_daily: net order dibagi ke item menurut bobot qty x harga - diskon item, dibulatkan
# ke sen dengan sisa ke item terbesar, sehingga total per tanggal = order_360 dan tidak ada item negatif (setara dengan
# alokasi promo, ongkir, refund dengan bobot yang sama). Unit dan gross hanya dari order yang dibayar. refunded_units =
# unit order yang di-refund penuh. Stok dihitung per produk karena pertanyaan bisnis membaca agregat harian: inventory = jumlah lokasi
# yang punya snapshot hari itu (4 bila satu lokasi tidak ada di raw); stockout TRUE bila jumlah itu 0, NULL tanpa snapshot.
# Kategori = versi yang berlaku pada metric_date.
PRODUCT_DAILY_SQL = """
INSERT INTO gold.product_daily (
    product_id, metric_date, active_category, units_sold, order_count, gross_revenue, net_revenue, refunded_units,
    available_inventory, reserved_inventory, stockout_flag, promotion_count, pipeline_run_id)
WITH li AS (
    SELECT i.order_id, i.product_id, g.order_date AS metric_date, i.quantity,
           g.captured_payment_amount > 0 AS paid,
           g.refunded_amount > 0 AND g.net_revenue <= 0 AS full_refund,
           i.quantity * i.unit_price AS gross, g.net_revenue AS order_net,
           i.quantity * i.unit_price - i.item_discount_amount AS basis,
           sum(i.quantity * i.unit_price - i.item_discount_amount) OVER (PARTITION BY i.order_id) AS basis_total,
           row_number() OVER (PARTITION BY i.order_id
                              ORDER BY i.quantity * i.unit_price - i.item_discount_amount DESC, i.order_item_id) AS rk
    FROM silver.order_items i JOIN gold.order_360 g USING (order_id)),
 al AS (SELECT li.*, coalesce(round(order_net * basis / nullif(basis_total, 0), 2), 0) AS a_net FROM li),
 it AS (SELECT al.*,
               a_net + CASE WHEN rk = 1 THEN order_net - sum(a_net) OVER (PARTITION BY order_id) ELSE 0 END AS net
        FROM al),
 s AS (SELECT product_id, metric_date, count(DISTINCT order_id) AS order_count,
              sum(CASE WHEN paid THEN quantity ELSE 0 END) AS units,
              sum(CASE WHEN paid THEN gross ELSE 0 END) AS gross, sum(net) AS net,
              sum(CASE WHEN full_refund THEN quantity ELSE 0 END) AS refunded_units
       FROM it GROUP BY product_id, metric_date),
 pc AS (SELECT p.product_id, p.metric_date, sum(g.promotion_count) AS promotion_count
        FROM (SELECT DISTINCT order_id, product_id, metric_date FROM li) p JOIN gold.order_360 g USING (order_id)
        GROUP BY p.product_id, p.metric_date),
 inv AS (SELECT product_id, snapshot_date AS metric_date, sum(available_quantity) AS avail,
                sum(reserved_quantity) AS res
         FROM silver.inventory_snapshots GROUP BY product_id, snapshot_date),
 k AS (SELECT product_id, metric_date FROM s UNION SELECT product_id, metric_date FROM inv)
SELECT k.product_id, k.metric_date, c.category_name,
       coalesce(s.units, 0), coalesce(s.order_count, 0), coalesce(s.gross, 0), coalesce(s.net, 0),
       coalesce(s.refunded_units, 0),
       inv.avail,
       inv.res,
       inv.avail = 0,
       coalesce(pc.promotion_count, 0),
       %s
FROM k
LEFT JOIN s USING (product_id, metric_date)
LEFT JOIN pc USING (product_id, metric_date)
LEFT JOIN inv USING (product_id, metric_date)
LEFT JOIN silver.product_categories c
       ON c.product_id = k.product_id
      AND k.metric_date BETWEEN (c.valid_from_utc AT TIME ZONE 'UTC')::date
                            AND coalesce((c.valid_to_utc AT TIME ZONE 'UTC')::date, 'infinity')
"""

# channel_campaign_daily: campaign order diambil dari web_events.campaign_id (satu sesi per order), dan baris memakai
# channel order. Order tanpa campaign (STORE) tidak masuk. Uang diambil dari order_360 (order tanpa capture bernilai 0).
# FULL JOIN dengan spend: baris order tanpa spend punya roas NULL, baris spend tanpa order punya conversion 0.
CHANNEL_CAMPAIGN_DAILY_SQL = """
INSERT INTO gold.channel_campaign_daily (
    metric_date, sales_channel, campaign_id, campaign_spend, attributed_orders, attributed_customers,
    gross_revenue, net_revenue, refunds, roas, conversion_rate, pipeline_run_id)
WITH att AS (SELECT DISTINCT order_id, campaign_id FROM silver.web_events WHERE campaign_id IS NOT NULL),
 o AS (SELECT g.order_date AS metric_date, g.sales_channel, a.campaign_id, count(*) AS orders,
              count(DISTINCT g.customer_id) AS customers, sum(g.gross_merchandise_value) AS gross,
              sum(g.net_revenue) AS net, sum(g.refunded_amount) AS refunds
       FROM gold.order_360 g JOIN att a USING (order_id)
       GROUP BY g.order_date, g.sales_channel, a.campaign_id),
 se AS (SELECT g.order_date AS metric_date, g.sales_channel, w.campaign_id,
               count(DISTINCT w.session_id) AS sessions,
               count(DISTINCT w.session_id) FILTER (WHERE w.event_type = 'PURCHASE') AS purchased
        FROM gold.order_360 g JOIN silver.web_events w USING (order_id)
        WHERE w.campaign_id IS NOT NULL
        GROUP BY g.order_date, g.sales_channel, w.campaign_id),
 sp AS (SELECT spend_date AS metric_date, channel AS sales_channel, campaign_id, sum(spend_amount) AS spend
        FROM silver.campaign_spend GROUP BY 1, 2, 3)
SELECT metric_date, sales_channel, campaign_id,
       coalesce(sp.spend, 0), coalesce(o.orders, 0), coalesce(o.customers, 0),
       coalesce(o.gross, 0), coalesce(o.net, 0), coalesce(o.refunds, 0),
       coalesce(o.net, 0) / nullif(sp.spend, 0),
       coalesce(se.purchased::numeric / nullif(se.sessions, 0), 0),
       %s
FROM o
FULL JOIN sp USING (metric_date, sales_channel, campaign_id)
LEFT JOIN se USING (metric_date, sales_channel, campaign_id)
"""

# executive_kpis_daily: satu baris per tanggal order, dijumlah dari tabel Gold lain supaya angkanya sama.
# refund_rate = order refund / order dibayar (README); return_rate = order dengan return / semua order; repeat dan
# stockout dari customer_daily dan product_daily; support rate per tanggal order; freshness = waktu masuk terbaru
# data yang dibukukan ke tanggal itu.
EXECUTIVE_KPIS_DAILY_SQL = f"""
INSERT INTO gold.executive_kpis_daily (
    metric_date, total_orders, gross_revenue, net_revenue, average_order_value, refund_rate, return_rate,
    repeat_customer_rate, stockout_rate, active_customers, support_contact_rate, data_freshness_utc, pipeline_run_id)
WITH o AS (SELECT order_date AS metric_date, count(*) AS orders, sum(gross_merchandise_value) AS gross,
                  sum(net_revenue) AS net,
                  count(*) FILTER (WHERE refunded_amount > 0) AS refunded,
                  count(*) FILTER (WHERE captured_payment_amount > 0) AS captured,
                  count(*) FILTER (WHERE return_status <> 'NONE') AS returned,
                  count(*) FILTER (WHERE order_id IN (SELECT order_id FROM silver.support_events
                                                      WHERE event_type = 'SUPPORT_TICKET_CREATED')) AS ticketed
           FROM gold.order_360 GROUP BY order_date),
 c AS (SELECT metric_date, count(*) AS active,
              avg(CASE WHEN repeat_customer_flag THEN 1.0 ELSE 0 END) AS repeat_rate
       FROM gold.customer_daily WHERE order_count > 0 GROUP BY metric_date),
 p AS (SELECT metric_date, avg(CASE WHEN stockout_flag THEN 1.0 ELSE 0 END) AS stockout_rate
       FROM gold.product_daily WHERE stockout_flag IS NOT NULL GROUP BY metric_date),
 od AS (SELECT order_id, {business_date("ordered_at_utc")} AS d FROM silver.orders),
 ev AS (SELECT order_id, NULL::timestamptz AS occurred, updated_at_utc AS arrived FROM silver.orders
        UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.payment_events
        UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.refund_events
        UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.return_events
        UNION ALL SELECT order_id, occurred_at_utc, ingested_at_utc FROM silver.support_events
        UNION ALL SELECT order_id, occurred_at_utc, ingested_at_utc FROM silver.web_events),
 f AS (SELECT coalesce({business_date("ev.occurred")}, od.d) AS metric_date, max(ev.arrived) AS fresh
       FROM ev JOIN od USING (order_id) GROUP BY 1)
SELECT o.metric_date, o.orders, o.gross, o.net,
       o.net / o.orders,
       coalesce(o.refunded::numeric / nullif(o.captured, 0), 0),
       o.returned::numeric / o.orders,
       coalesce(c.repeat_rate, 0),
       coalesce(p.stockout_rate, 0),
       coalesce(c.active, 0),
       o.ticketed::numeric / o.orders,
       f.fresh,
       %s
FROM o
LEFT JOIN c USING (metric_date)
LEFT JOIN p USING (metric_date)
LEFT JOIN f USING (metric_date)
"""

# Join antar-tabel Gold untuk log: (join, jumlah kunci di sumber Gold, baris hasil yang terisi dari join itu).
# Kunci = baris terisi berarti tidak ada kunci yang hilang atau berlipat; sisa baris datang dari sumber Silver lain.
GOLD_JOINS = {
    "customer_daily": [
        ("gold.order_360 ON (customer_id, metric_date)",
         "SELECT count(*) FROM (SELECT DISTINCT customer_id, order_date FROM gold.order_360) k",
         "SELECT count(*) FROM gold.customer_daily WHERE order_count > 0")],
    "product_daily": [
        ("gold.order_360 USING (order_id) via silver.order_items ON (product_id, metric_date)",
         "SELECT count(*) FROM (SELECT DISTINCT i.product_id, g.order_date FROM silver.order_items i "
         "JOIN gold.order_360 g USING (order_id)) k",
         "SELECT count(*) FROM gold.product_daily WHERE order_count > 0")],
    "channel_campaign_daily": [
        ("gold.order_360 USING (order_id) via silver.web_events ON (metric_date, sales_channel, campaign_id)",
         "SELECT count(*) FROM (SELECT DISTINCT g.order_date, g.sales_channel, w.campaign_id FROM gold.order_360 g "
         "JOIN silver.web_events w USING (order_id) WHERE w.campaign_id IS NOT NULL) k",
         "SELECT count(*) FROM gold.channel_campaign_daily WHERE attributed_orders > 0")],
    "executive_kpis_daily": [
        ("gold.order_360 ON metric_date",
         "SELECT count(DISTINCT order_date) FROM gold.order_360",
         "SELECT count(*) FROM gold.executive_kpis_daily"),
        ("gold.customer_daily ON metric_date",
         "SELECT count(DISTINCT metric_date) FROM gold.customer_daily WHERE order_count > 0",
         "SELECT count(*) FROM gold.executive_kpis_daily e WHERE EXISTS (SELECT 1 FROM gold.customer_daily c "
         "WHERE c.metric_date = e.metric_date AND c.order_count > 0)"),
        ("gold.product_daily ON metric_date",
         "SELECT count(DISTINCT metric_date) FROM gold.product_daily WHERE stockout_flag IS NOT NULL",
         "SELECT count(*) FROM gold.executive_kpis_daily e WHERE EXISTS (SELECT 1 FROM gold.product_daily p "
         "WHERE p.metric_date = e.metric_date AND p.stockout_flag IS NOT NULL)")],
}


def _count(src: str) -> str:
    return f"SELECT count(*) FROM {src}"


_CREATED = "silver.support_events WHERE event_type = 'SUPPORT_TICKET_CREATED'"
_ITEMS = "silver.order_items i JOIN gold.order_360 g USING (order_id)"
_ATT = ("gold.order_360 g JOIN (SELECT DISTINCT order_id, campaign_id FROM silver.web_events "
        "WHERE campaign_id IS NOT NULL) a USING (order_id)")

# Perubahan grain untuk log: (sumber, query jumlah baris sumber, query jumlah grup, GROUP BY, [kolom = agregasi]).
# Teks kolom harus mengikuti SQL di atas; jumlah baris dan grup dihitung saat run.
GOLD_GRAIN = {
    "order_360": [
        ("silver.order_items", _count("silver.order_items"),
         _count("(SELECT DISTINCT order_id FROM silver.order_items) k"), "order_id",
         ["gross_merchandise_value = sum(quantity * unit_price), 0 bila tanpa capture",
          "discount_amount (bagian item) = sum(item_discount_amount)",
          "item_count = count(*)", "unit_quantity = sum(quantity)"]),
        ("silver.order_promotions", _count("silver.order_promotions"),
         _count("(SELECT DISTINCT order_id FROM silver.order_promotions) k"), "order_id",
         ["discount_amount (bagian promo) = sum(discount_amount)", "promotion_count = count(*)"]),
        ("silver.refund_events REFUND_COMPLETED", _count("silver.refund_events WHERE event_type = 'REFUND_COMPLETED'"),
         "SELECT count(DISTINCT order_id) FROM silver.refund_events WHERE event_type = 'REFUND_COMPLETED'", "order_id",
         ["refunded_amount = sum(amount), 0 bila tanpa capture"]),
        ("silver.return_events", _count("silver.return_events"),
         "SELECT count(DISTINCT order_id) FROM silver.return_events", "order_id",
         ["return_status = tahap terakhir (CLOSED > RECEIVED > REQUESTED), NONE bila tanpa event"]),
        ("silver.orders + silver.payments (1:1)", _count("silver.orders"), _count("silver.payments"), "order_id",
         ["shipping_revenue, captured_payment_amount, payment_status, order_status disalin",
          "net_revenue = gross - discount + shipping - refund"]),
    ],
    "customer_daily": [
        ("gold.order_360", _count("gold.order_360"),
         _count("(SELECT DISTINCT customer_id, order_date FROM gold.order_360) k"), "customer_id, order_date",
         ["order_count = count(*)", "unit_quantity = sum(unit_quantity) order captured",
          "gross_revenue = sum(gross_merchandise_value)", "net_revenue = sum(net_revenue)",
          "refund_amount = sum(refunded_amount)", "return_count = count(*) return_status <> NONE",
          "active_channel = channel dengan sum(net_revenue) terbesar"]),
        ("silver.support_events SUPPORT_TICKET_CREATED", _count(_CREATED),
         f"SELECT count(*) FROM (SELECT DISTINCT customer_id, {business_date('occurred_at_utc')} "
         f"FROM {_CREATED}) k", "customer_id, tanggal kejadian",
         ["support_contacts = count(*)"]),
    ],
    "product_daily": [
        ("silver.order_items JOIN gold.order_360", _count(_ITEMS),
         _count(f"(SELECT DISTINCT i.product_id, g.order_date FROM {_ITEMS}) k"), "product_id, order_date",
         ["units_sold = sum(quantity) order captured", "order_count = count(DISTINCT order_id)",
          "gross_revenue = sum(quantity * unit_price) order captured",
          "net_revenue = sum(net order dialokasikan ke item)",
          "refunded_units = sum(quantity) order refund penuh", "promotion_count = sum(order_360.promotion_count)"]),
        ("silver.inventory_snapshots", _count("silver.inventory_snapshots"),
         _count("(SELECT DISTINCT product_id, snapshot_date FROM silver.inventory_snapshots) k"),
         "product_id, snapshot_date",
         ["available_inventory = sum(available_quantity) lokasi yang ada",
          "reserved_inventory = sum(reserved_quantity) lokasi yang ada",
          "stockout_flag = sum(available_quantity) = 0 (per produk)"]),
    ],
    "channel_campaign_daily": [
        ("gold.order_360 JOIN campaign web_events", _count(_ATT),
         _count(f"(SELECT DISTINCT g.order_date, g.sales_channel, a.campaign_id FROM {_ATT}) k"),
         "order_date, sales_channel, campaign_id",
         ["attributed_orders = count(*)", "attributed_customers = count(DISTINCT customer_id)",
          "gross_revenue = sum(gross_merchandise_value)", "net_revenue = sum(net_revenue)",
          "refunds = sum(refunded_amount)", "conversion_rate = sesi PURCHASE / sesi"]),
        ("silver.campaign_spend", _count("silver.campaign_spend"),
         _count("(SELECT DISTINCT spend_date, channel, campaign_id FROM silver.campaign_spend) k"),
         "spend_date, channel, campaign_id",
         ["campaign_spend = sum(spend_amount)", "roas = net_revenue / campaign_spend, NULL bila spend 0"]),
    ],
    "executive_kpis_daily": [
        ("gold.order_360", _count("gold.order_360"), "SELECT count(DISTINCT order_date) FROM gold.order_360",
         "order_date",
         ["total_orders = count(*)", "gross_revenue = sum(gross_merchandise_value)",
          "net_revenue = sum(net_revenue)", "average_order_value = net_revenue / total_orders",
          "refund_rate = count(refunded_amount > 0) / count(captured_payment_amount > 0)",
          "return_rate = count(return_status <> NONE) / count(*)",
          "support_contact_rate = count(order bertiket) / count(*)"]),
        ("gold.customer_daily order_count > 0", _count("gold.customer_daily WHERE order_count > 0"),
         "SELECT count(DISTINCT metric_date) FROM gold.customer_daily WHERE order_count > 0", "metric_date",
         ["active_customers = count(*)", "repeat_customer_rate = avg(repeat_customer_flag)"]),
        ("gold.product_daily stockout_flag NOT NULL", _count("gold.product_daily WHERE stockout_flag IS NOT NULL"),
         "SELECT count(DISTINCT metric_date) FROM gold.product_daily WHERE stockout_flag IS NOT NULL", "metric_date",
         ["stockout_rate = avg(stockout_flag)"]),
    ],
}


def run(connection, pipeline_run_id: str) -> dict:
    for table in GOLD_TABLES:
        connection.execute(f"DELETE FROM gold.{table}")
    for sql in (ORDER_360_SQL, CUSTOMER_DAILY_SQL, PRODUCT_DAILY_SQL, CHANNEL_CAMPAIGN_DAILY_SQL,
                EXECUTIVE_KPIS_DAILY_SQL):
        connection.execute(sql, (pipeline_run_id,))
    return {"rows_accepted": _log_tables(connection)}


def _log_tables(connection) -> int:
    """Log baris, kolom, join antar-Gold, dan perubahan grain per tabel, urut build; kembalikan total baris."""
    rows = 0
    for t in reversed(GOLD_TABLES):
        n = connection.execute(f"SELECT count(*) FROM gold.{t}").fetchone()[0]
        cols = connection.execute(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'gold' AND table_name = %s",
            (t,)).fetchone()[0]
        log.info("gold.%s: %s baris, %s kolom", t, n, cols)
        for join, key_sql, hit_sql in GOLD_JOINS.get(t, ()):
            keys = connection.execute(key_sql).fetchone()[0]
            hits = connection.execute(hit_sql).fetchone()[0]
            log.info("  join %s: kunci %s, baris terisi %s (%s), baris lain %s", join, keys, hits,
                     "cocok" if keys == hits else "BEDA", n - hits)
        for source, rows_sql, groups_sql, group_by, columns in GOLD_GRAIN[t]:
            src_rows = connection.execute(rows_sql).fetchone()[0]
            groups = connection.execute(groups_sql).fetchone()[0]
            log.info("  %s: %s baris -> %s grup, GROUP BY %s", source, src_rows, groups, group_by)
            for column in columns:
                log.info("    %s", column)
        rows += n
    return rows