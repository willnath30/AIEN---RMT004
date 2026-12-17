"""Check kualitas dan rekonsiliasi tabel Gold, dipanggil tahap validate_gold di DAG.

Ada dua bagian. RECONCILIATION membandingkan total Silver (hanya baris yang diterima) dengan total Gold: satu baris
per check berisi nilai Silver, nilai Gold, dan selisihnya. GOLD_CHECKS berisi aturan bisnis; setiap check adalah satu
query SQL yang mengembalikan jumlah pelanggaran, dan nol berarti lulus. Nilai negatif dan tabel kosong tidak dicek di
sini karena Silver sudah menolaknya sebelum Gold dibangun.

Toleransi perbandingan uang satu sen: kolomnya NUMERIC(14, 2), dan jumlah dari nilai yang dibulatkan bisa berbeda sebesar itu.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from pipelines.common import record_check
from pipelines.gold import BUSINESS_TZ, business_date

TOL = "0.01"
_ORDER_DATES = f"SELECT {business_date('ordered_at_utc')} FROM silver.orders"


@dataclass(frozen=True)
class GoldCheck:
    name: str
    action: str       # block | warn
    why: str          # alasan action ini, disimpan di samping check
    sql: str          # mengembalikan satu angka: jumlah pelanggaran


def _pk(table: str, cols: str) -> GoldCheck:
    return GoldCheck(f"gold_{table}_pk_unique", "block",
                     "Duplicate grain rows multiply every metric downstream (fact multiplication).",
                     f"SELECT count(*) - count(DISTINCT ({cols})) FROM gold.{table}")


GOLD_CHECKS: list[GoldCheck] = [
    # Grain: satu baris per primary key di kelima tabel.
    _pk("order_360", "order_id"),
    _pk("customer_daily", "customer_id, metric_date"),
    _pk("product_daily", "product_id, metric_date"),
    _pk("channel_campaign_daily", "metric_date, sales_channel, campaign_id"),
    _pk("executive_kpis_daily", "metric_date"),

    # Hitungan uang per order.
    GoldCheck("gold_order_net_revenue_formula", "block",
              "README: net_revenue = GMV - discount + shipping - refunded.",
              f"SELECT count(*) FROM gold.order_360 WHERE abs(net_revenue - "
              f"(gross_merchandise_value - discount_amount + shipping_revenue - refunded_amount)) > {TOL}"),
    GoldCheck("gold_order_refund_within_order_value", "block",
              "A refund above the order value would be hidden by clamping; it is a data problem to surface.",
              f"SELECT count(*) FROM gold.order_360 WHERE refunded_amount > "
              f"gross_merchandise_value - discount_amount + shipping_revenue + {TOL}"),
    GoldCheck("gold_order_refund_within_captured", "block",
              "Money cannot be refunded beyond what was captured.",
              f"SELECT count(*) FROM gold.order_360 WHERE refunded_amount > captured_payment_amount + {TOL}"),

    # KPI executive sama dengan grain order per tanggal (tanggal yang hilang di salah satu sisi dihitung pelanggaran).
    # Baris executive hanya ada di tanggal order: 20 hari sesudah order terakhir hanya berisi event support, yang tetap
    # ada di customer_daily. Baris bernilai nol di hari itu akan terbaca seolah penjualan berhenti.
    GoldCheck("gold_executive_matches_order_360", "block",
              "Executive totals must equal the order grain and exist exactly on order dates; a gap means a join "
              "multiplied or dropped orders, an extra date means a day without orders got a zero KPI row.",
              f"""SELECT count(*) FROM (
                    SELECT metric_date, total_orders, gross_revenue, net_revenue FROM gold.executive_kpis_daily) e
                  FULL JOIN (
                    SELECT order_date AS metric_date, count(*) AS orders, sum(gross_merchandise_value) AS gmv,
                           sum(net_revenue) AS net FROM gold.order_360 GROUP BY order_date) o USING (metric_date)
                  WHERE e.metric_date IS NULL OR o.metric_date IS NULL
                     OR e.total_orders <> o.orders
                     OR abs(e.gross_revenue - o.gmv) > {TOL}
                     OR abs(e.net_revenue - o.net) > {TOL}"""),

    # refund_rate (README) = order dengan refund selesai / order dengan payment captured.
    GoldCheck("gold_executive_refund_rate_matches_order_360", "block",
              "README: refund_rate divides refunded orders by captured orders; counting failed orders in the "
              "denominator lowers the rate from 0.1979 to 0.1739.",
              """SELECT count(*) FROM gold.executive_kpis_daily e
                  LEFT JOIN (
                    SELECT order_date AS metric_date,
                           coalesce(count(*) FILTER (WHERE refunded_amount > 0)::numeric
                                    / nullif(count(*) FILTER (WHERE captured_payment_amount > 0), 0), 0) AS rate
                    FROM gold.order_360 GROUP BY order_date) o USING (metric_date)
                  WHERE abs(e.refund_rate - coalesce(o.rate, 0)) > 0.0001"""),

    # Resolved order = setiap baris order_360 (grain katalog "one resolved order"). Pembilang dibaca dari
    # silver.return_events, tidak dari return_status, supaya tetap berbasis event.
    GoldCheck("gold_executive_return_rate_matches_order_360", "block",
              "README: return_rate divides orders with a return event by resolved orders (all order_360 rows); "
              "counting only final statuses drops 608 PLACED/CONFIRMED orders whose goods came back.",
              """SELECT count(*) FROM gold.executive_kpis_daily e
                  LEFT JOIN (
                    SELECT g.order_date AS metric_date,
                           avg(CASE WHEN EXISTS (SELECT 1 FROM silver.return_events r WHERE r.order_id = g.order_id)
                                    THEN 1 ELSE 0 END) AS rate
                    FROM gold.order_360 g GROUP BY g.order_date) o USING (metric_date)
                  WHERE abs(e.return_rate - coalesce(o.rate, 0)) > 0.0001"""),

    # Promo, ongkir, dan refund hanya ada per order. Ketiganya dialokasikan ke item sebanding dengan qty x harga -
    # diskon item, sehingga total product-day sama dengan grain order per tanggal.
    GoldCheck("gold_product_daily_matches_order_360", "block",
              "README net_revenue formula applied at product level with full allocation: product-day gross and net "
              "must add up to order_360 per date.",
              f"""SELECT count(*) FROM (
                    SELECT metric_date, sum(gross_revenue) AS gross, sum(net_revenue) AS net
                    FROM gold.product_daily GROUP BY metric_date) p
                  FULL JOIN (
                    SELECT order_date AS metric_date, sum(gross_merchandise_value) AS gross, sum(net_revenue) AS net
                    FROM gold.order_360 GROUP BY order_date) o USING (metric_date)
                  WHERE abs(coalesce(p.gross, 0) - coalesce(o.gross, 0)) > {TOL}
                     OR abs(coalesce(p.net, 0) - coalesce(o.net, 0)) > {TOL}"""),

    # Revenue = uang yang benar-benar masuk. Order tanpa payment captured (1.215 order CANCELLED, semuanya
    # PAYMENT_FAILED) tetap punya baris, tetapi semua kolom uangnya 0, jadi rumus net README tetap berlaku per baris.
    # Order captured punya GMV = nilai item dari Silver. Unit order yang tidak dibayar tidak dihitung sebagai unit terjual.
    GoldCheck("gold_order_value_only_when_captured", "block",
              "Orders without captured payment have GMV, discount, shipping, refund and net 0; captured orders have "
              "GMV = sum(quantity x unit_price) in silver.order_items; product_daily.units_sold per date = units of "
              "captured orders.",
              f"""SELECT (SELECT count(*) FROM gold.order_360
                          WHERE captured_payment_amount = 0
                            AND (gross_merchandise_value <> 0 OR discount_amount <> 0 OR shipping_revenue <> 0
                                 OR refunded_amount <> 0 OR net_revenue <> 0))
                       + (SELECT count(*) FROM gold.order_360 g
                          LEFT JOIN (SELECT order_id, sum(quantity * unit_price) AS gmv
                                     FROM silver.order_items GROUP BY order_id) i USING (order_id)
                          WHERE g.captured_payment_amount > 0
                            AND abs(g.gross_merchandise_value - coalesce(i.gmv, 0)) > {TOL})
                       + (SELECT count(*) FROM (
                            SELECT metric_date, sum(units_sold) AS u FROM gold.product_daily GROUP BY metric_date) p
                          FULL JOIN (
                            SELECT order_date AS metric_date, sum(unit_quantity) AS u
                            FROM gold.order_360 WHERE captured_payment_amount > 0 GROUP BY order_date) o
                          USING (metric_date)
                          WHERE coalesce(p.u, 0) <> coalesce(o.u, 0))"""),

    # Refund tidak membawa produk atau quantity, dan refund sebagian bernilai 20/35/50% dari seluruh order, tidak terkait
    # return. Hanya refund penuh yang membuktikan unit mana yang di-refund, jadi refunded_units menghitung unit order
    # yang di-refund penuh; refund sebagian = 0.
    GoldCheck("gold_product_daily_refunded_units_full_refund", "block",
              "refunded_units has no source per item; it is defined as the units of fully refunded orders, "
              "so per date it must equal those orders' units and never exceed units_sold.",
              """SELECT (SELECT count(*) FROM gold.product_daily WHERE refunded_units > units_sold)
                      + (SELECT count(*) FROM (
                           SELECT metric_date, sum(refunded_units) AS u FROM gold.product_daily GROUP BY metric_date) p
                         FULL JOIN (
                           SELECT order_date AS metric_date, sum(unit_quantity) AS u FROM gold.order_360
                           WHERE refunded_amount > 0 AND net_revenue <= 0 GROUP BY order_date) o USING (metric_date)
                         WHERE coalesce(p.u, 0) <> coalesce(o.u, 0))"""),

    # customer_daily sama dengan grain order per customer dan tanggal (sekaligus menutup total).
    # unit_quantity hanya menghitung unit order captured, sama dengan product_daily.units_sold; order_count tetap
    # menghitung semua order. return_count = order dengan return event.
    GoldCheck("gold_customer_daily_matches_order_360", "block",
              "Customer-day orders, captured units, revenue, refunds and returns must add up to the order grain.",
              f"""SELECT count(*) FROM gold.customer_daily c
                  FULL JOIN (
                    SELECT customer_id, order_date AS metric_date, count(*) AS orders,
                           coalesce(sum(unit_quantity) FILTER (WHERE captured_payment_amount > 0), 0) AS units,
                           sum(gross_merchandise_value) AS gross, sum(net_revenue) AS net,
                           sum(refunded_amount) AS refund, count(*) FILTER (WHERE return_status <> 'NONE') AS returns
                    FROM gold.order_360 GROUP BY customer_id, order_date) o USING (customer_id, metric_date)
                  WHERE coalesce(c.order_count, 0) <> coalesce(o.orders, 0)
                     OR coalesce(c.unit_quantity, 0) <> coalesce(o.units, 0)
                     OR abs(coalesce(c.gross_revenue, 0) - coalesce(o.gross, 0)) > {TOL}
                     OR abs(coalesce(c.net_revenue, 0) - coalesce(o.net, 0)) > {TOL}
                     OR abs(coalesce(c.refund_amount, 0) - coalesce(o.refund, 0)) > {TOL}
                     OR coalesce(c.return_count, 0) <> coalesce(o.returns, 0)"""),

    # Flag menggambarkan aktivitas belanja hari itu. Pada baris dengan order, customer adalah new (tanggal order pertama)
    # atau repeat (punya order di tanggal sebelumnya), tidak pernah keduanya. Baris yang hanya berisi support tidak
    # keduanya dan tidak punya channel. first_order_flag menandai order paling awal tiap customer (ordered_at, lalu order_id).
    GoldCheck("gold_customer_daily_new_repeat_flags", "block",
              "new = date of the customer's first order, repeat = an order on an earlier date, both FALSE and "
              "active_channel NULL on support-only rows; first_order_flag on exactly the earliest order.",
              """WITH firsts AS (
                    SELECT DISTINCT ON (g.customer_id) g.customer_id, g.order_id, g.order_date
                    FROM gold.order_360 g JOIN silver.orders s USING (order_id)
                    ORDER BY g.customer_id, s.ordered_at_utc, g.order_id)
                  SELECT (SELECT count(*) FROM gold.customer_daily c LEFT JOIN firsts f USING (customer_id)
                          WHERE (c.order_count > 0 AND (c.new_customer_flag IS DISTINCT FROM (c.metric_date = f.order_date)
                                 OR c.repeat_customer_flag IS DISTINCT FROM (c.metric_date > f.order_date)))
                             OR (c.order_count = 0 AND (c.new_customer_flag OR c.repeat_customer_flag
                                 OR c.active_channel IS NOT NULL)))
                       + (SELECT count(*) FROM gold.order_360 g LEFT JOIN firsts f USING (order_id)
                          WHERE g.first_order_flag <> (f.order_id IS NOT NULL))"""),

    # Bila dalam sehari ada order di beberapa channel, active_channel = channel dengan net revenue order_360 terbesar;
    # bila seri, channel order pertama hari itu (ordered_at, lalu order_id).
    GoldCheck("gold_customer_daily_active_channel", "block",
              "active_channel on a day with orders must be the channel with the largest net revenue, ties broken "
              "by the first order; it follows order_360 net, where uncaptured orders are 0.",
              """WITH ch AS (
                    SELECT g.customer_id, g.order_date AS metric_date, g.sales_channel, sum(g.net_revenue) AS net,
                           min(s.ordered_at_utc) AS first_at, min(g.order_id) AS first_id
                    FROM gold.order_360 g JOIN silver.orders s USING (order_id)
                    GROUP BY g.customer_id, g.order_date, g.sales_channel),
                  pick AS (
                    SELECT DISTINCT ON (customer_id, metric_date) customer_id, metric_date, sales_channel
                    FROM ch ORDER BY customer_id, metric_date, net DESC, first_at, first_id)
                  SELECT count(*) FROM gold.customer_daily c LEFT JOIN pick p USING (customer_id, metric_date)
                  WHERE c.order_count > 0 AND c.active_channel IS DISTINCT FROM p.sales_channel"""),

    # repeat_customer_rate executive dihitung atas customer-day yang punya order.
    GoldCheck("gold_executive_repeat_rate_matches_customer_daily", "block",
              "repeat_customer_rate per date = share of customer-days with orders that are repeat (0 without any).",
              """SELECT count(*) FROM gold.executive_kpis_daily e
                  LEFT JOIN (
                    SELECT metric_date, avg(CASE WHEN repeat_customer_flag THEN 1 ELSE 0 END) AS rate
                    FROM gold.customer_daily WHERE order_count > 0 GROUP BY metric_date) c USING (metric_date)
                  WHERE abs(e.repeat_customer_rate - coalesce(c.rate, 0)) > 0.0001"""),

    # Stockout dihitung per produk karena pertanyaan bisnis membaca agregat harian. Inventory dijumlah dari lokasi yang
    # melapor hari itu (lokasi yang tidak ada di raw tidak ikut); flag TRUE bila jumlah itu nol.
    # Cakupan dibatasi pada tanggal yang ada di product_daily, supaya build sebagian tetap tertangkap.
    GoldCheck("gold_product_daily_inventory_matches_snapshots", "block",
              "available/reserved inventory = sum over the locations that reported; stockout_flag = that sum is "
              "zero (per product), NULL without a snapshot; every snapshot product-day has a product_daily row.",
              """WITH s AS (SELECT product_id, snapshot_date AS metric_date,
                               sum(available_quantity) AS avail, sum(reserved_quantity) AS res
                        FROM silver.inventory_snapshots GROUP BY product_id, snapshot_date)
                  SELECT (SELECT count(*) FROM gold.product_daily p LEFT JOIN s USING (product_id, metric_date)
                          WHERE p.available_inventory IS DISTINCT FROM s.avail
                             OR p.reserved_inventory IS DISTINCT FROM s.res
                             OR p.stockout_flag IS DISTINCT FROM (s.avail = 0))
                       + (SELECT count(*) FROM s
                          WHERE s.metric_date IN (SELECT metric_date FROM gold.product_daily)
                            AND NOT EXISTS (SELECT 1 FROM gold.product_daily p
                                            WHERE p.product_id = s.product_id AND p.metric_date = s.metric_date))"""),

    # stockout_rate executive = porsi flag TRUE di antara flag yang terisi (0 bila tidak ada).
    GoldCheck("gold_executive_stockout_rate_matches_product_daily", "block",
              "stockout_rate per date = average of non-NULL product_daily.stockout_flag (0 when none is known).",
              """SELECT count(*) FROM gold.executive_kpis_daily e
                  LEFT JOIN (
                    SELECT metric_date, avg(CASE WHEN stockout_flag THEN 1 ELSE 0 END) AS rate
                    FROM gold.product_daily WHERE stockout_flag IS NOT NULL GROUP BY metric_date) p USING (metric_date)
                  WHERE abs(e.stockout_rate - coalesce(p.rate, 0)) > 0.0001"""),

    # Support: satu kontak = satu tiket dibuat (penutupan tiket adalah tindakan agen).
    # customer_daily.support_contacts = tiket dibuat pada customer-day itu (tanggal event). Setiap tiket dibuat punya
    # baris customer-day, dan baris tanpa order wajib berisi kontak (hari yang hanya berisi penutupan tidak punya baris).
    # Dibatasi pada customer yang ada di Gold, supaya build sebagian dinilai dari customer-nya sendiri.
    GoldCheck("gold_customer_daily_support_contacts", "block",
              "support_contacts per customer-day must equal tickets created that day, and a row without orders must "
              "carry a contact; counting closures or keeping empty rows would inflate support counts and the support-only rows.",
              f"""WITH t AS (SELECT customer_id, {business_date('occurred_at_utc')} AS metric_date, count(*) AS n
                             FROM silver.support_events WHERE event_type = 'SUPPORT_TICKET_CREATED'
                               AND customer_id IN (SELECT customer_id FROM gold.customer_daily) GROUP BY 1, 2)
                  SELECT (SELECT count(*) FROM gold.customer_daily c FULL JOIN t USING (customer_id, metric_date)
                          WHERE c.customer_id IS NULL OR c.support_contacts <> coalesce(t.n, 0))
                       + (SELECT count(*) FROM gold.customer_daily WHERE order_count = 0 AND support_contacts = 0)"""),
    # support_contact_rate = order pada tanggal itu yang punya tiket support / order tanggal itu (kohort per tanggal
    # order, sama seperti refund_rate dan return_rate), jadi tiket yang dibuat setelah hari order terakhir tetap terhitung.
    GoldCheck("gold_executive_support_contact_rate_matches_order_360", "block",
              "support_contact_rate per date = orders with a support ticket / orders on that order date.",
              """SELECT count(*) FROM gold.executive_kpis_daily e
                  LEFT JOIN (
                    SELECT g.order_date AS metric_date, avg(CASE WHEN t.order_id IS NULL THEN 0 ELSE 1 END) AS rate
                    FROM gold.order_360 g LEFT JOIN (
                      SELECT DISTINCT order_id FROM silver.support_events WHERE event_type = 'SUPPORT_TICKET_CREATED') t
                      USING (order_id)
                    GROUP BY g.order_date) r USING (metric_date)
                  WHERE abs(e.support_contact_rate - coalesce(r.rate, 0)) > 0.0001"""),

    # Status: order_status = silver.orders.status (snapshot, tidak pernah ditulis ulang); payment_status dan
    # captured_payment_amount = silver.payments; return_status = tahap return terakhir dari silver.return_events
    # (REQUESTED, RECEIVED, CLOSED) atau NONE, sehingga return_status <> 'NONE' tepat sama dengan pembilang
    # return_rate. Order RETURNED tanpa return event tetap NONE.
    GoldCheck("gold_order_statuses_match_silver", "block",
              "order_status, payment_status, captured amount and return_status must come from Silver; a status from "
              "another source would split counts and break the return_rate numerator.",
              f"""WITH r AS (SELECT order_id, CASE WHEN bool_or(event_type = 'RETURN_CLOSED') THEN 'CLOSED'
                                                 WHEN bool_or(event_type = 'RETURN_RECEIVED') THEN 'RECEIVED'
                                                 ELSE 'REQUESTED' END AS stage
                             FROM silver.return_events GROUP BY order_id),
                       p AS (SELECT order_id, max(payment_status) AS status, sum(captured_payment_amount) AS captured,
                                    count(*) AS n
                             FROM silver.payments GROUP BY order_id)
                  SELECT count(*) FROM gold.order_360 g
                    LEFT JOIN silver.orders o USING (order_id) LEFT JOIN p USING (order_id) LEFT JOIN r USING (order_id)
                  WHERE g.order_status IS DISTINCT FROM o.status
                     OR p.n IS DISTINCT FROM 1 OR g.payment_status IS DISTINCT FROM p.status
                     OR abs(g.captured_payment_amount - p.captured) > {TOL}
                     OR g.return_status <> coalesce(r.stage, 'NONE')"""),

    # data_freshness_utc = waktu masuk terbaru dari data yang dibukukan Gold ke tanggal itu: uang order
    # (orders.updated_at_utc, ingested_at_utc payment/refund/return) ke tanggal order, support dan web ke tanggal event.
    # Nilai ini menunjukkan kapan angka hari itu terakhir berubah; return bisa datang sampai 12 hari kemudian.
    GoldCheck("gold_executive_freshness_matches_sources", "block",
              "data_freshness_utc per date must equal the latest arrival time of the orders and events booked to that "
              "date; the build time or the event date alone would not show when the day's numbers became final.",
              f"""WITH od AS (SELECT order_id, {business_date('ordered_at_utc')} AS d FROM silver.orders),
                  ev AS (
                    SELECT order_id, NULL::timestamptz AS occurred, updated_at_utc AS arrived FROM silver.orders
                    UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.payment_events
                    UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.refund_events
                    UNION ALL SELECT order_id, NULL, ingested_at_utc FROM silver.return_events
                    UNION ALL SELECT order_id, occurred_at_utc, ingested_at_utc FROM silver.support_events
                    UNION ALL SELECT order_id, occurred_at_utc, ingested_at_utc FROM silver.web_events),
                  f AS (SELECT coalesce({business_date('ev.occurred')}, od.d) AS metric_date, max(ev.arrived) AS fresh
                        FROM ev JOIN od USING (order_id) GROUP BY 1)
                  SELECT count(*) FROM gold.executive_kpis_daily e LEFT JOIN f USING (metric_date)
                  WHERE e.data_freshness_utc IS DISTINCT FROM f.fresh"""),

    # Tanggal bisnis = tanggal dari timestamp UTC Silver dalam BUSINESS_TZ. Tanggal dari zona lain akan memindahkan
    # order (order_360) atau membuat hari yang tidak ada di sumber (baris product/campaign).
    # customer_daily tidak dicek: tiket support memang bisa melewati hari order terakhir. executive_kpis_daily dijaga
    # pada tanggal order oleh gold_executive_matches_order_360.
    GoldCheck("gold_business_date_utc", "block",
              f"order_date must equal the {BUSINESS_TZ} date of silver.orders.ordered_at_utc; a shifted zone moves "
              "about 29 percent of orders to another day and breaks joins to spend_date and snapshot_date.",
              f"""SELECT (SELECT count(*) FROM gold.order_360 g LEFT JOIN silver.orders o USING (order_id)
                          WHERE o.order_id IS NULL OR g.order_date <> {business_date('o.ordered_at_utc')})
                       + (SELECT count(*) FROM gold.product_daily WHERE metric_date NOT IN (
                            {_ORDER_DATES} UNION SELECT snapshot_date FROM silver.inventory_snapshots))
                       + (SELECT count(*) FROM gold.channel_campaign_daily WHERE metric_date NOT IN (
                            {_ORDER_DATES} UNION SELECT spend_date FROM silver.campaign_spend))"""),

    # Satu-satunya sumber campaign adalah silver.web_events.campaign_id (satu sesi per order, satu campaign per sesi).
    # Baris memakai channel order sendiri, jadi campaign yang spend-nya di satu channel tetap memiliki order-nya di
    # channel lain (roas NULL di sana). Setiap kombinasi order dan setiap baris spend harus muncul tepat sekali.
    # Dibandingkan hanya pada tanggal yang ada di Gold, supaya build sebagian tetap tertangkap.
    GoldCheck("gold_campaign_attribution_matches_sources", "block",
              "Per (date, channel, campaign): orders, customers, gross, net, refunds = order_360 orders whose web "
              "session carries that campaign; campaign_spend = silver.campaign_spend; no missing or extra rows.",
              f"""WITH att AS (SELECT DISTINCT order_id, campaign_id FROM silver.web_events WHERE campaign_id IS NOT NULL),
                  o AS (SELECT g.order_date AS metric_date, g.sales_channel, a.campaign_id, count(*) AS n,
                               count(DISTINCT g.customer_id) AS cust, sum(g.gross_merchandise_value) AS gross,
                               sum(g.net_revenue) AS net, sum(g.refunded_amount) AS refunds
                        FROM gold.order_360 g JOIN att a USING (order_id)
                        GROUP BY g.order_date, g.sales_channel, a.campaign_id),
                  sp AS (SELECT spend_date AS metric_date, channel AS sales_channel, campaign_id, spend_amount
                         FROM silver.campaign_spend),
                  e AS (SELECT * FROM o FULL JOIN sp USING (metric_date, sales_channel, campaign_id)
                        WHERE metric_date IN (SELECT order_date FROM gold.order_360
                                              UNION SELECT metric_date FROM gold.channel_campaign_daily))
                  SELECT count(*) FROM e FULL JOIN gold.channel_campaign_daily c
                         USING (metric_date, sales_channel, campaign_id)
                  WHERE c.pipeline_run_id IS NULL
                     OR e.metric_date IS NULL AND e.sales_channel IS NULL
                     OR c.attributed_orders <> coalesce(e.n, 0) OR c.attributed_customers <> coalesce(e.cust, 0)
                     OR abs(c.campaign_spend - coalesce(e.spend_amount, 0)) > {TOL}
                     OR abs(c.gross_revenue - coalesce(e.gross, 0)) > {TOL}
                     OR abs(c.net_revenue - coalesce(e.net, 0)) > {TOL}
                     OR abs(c.refunds - coalesce(e.refunds, 0)) > {TOL}"""),

    # roas = net / spend, NULL bila tanpa spend (kolom nullable di kontrak). conversion_rate = sesi dengan PURCHASE /
    # sesi dari order di baris itu (tanggal sesi = tanggal order-nya); 0 bila baris tanpa sesi (hanya spend). Sumber
    # tidak punya sesi tanpa pembelian, jadi nilainya 1 di setiap baris yang punya sesi.
    GoldCheck("gold_campaign_roas_and_conversion", "block",
              "roas = net_revenue / campaign_spend (NULL when spend is 0); conversion_rate = purchase sessions / "
              "sessions of the attributed orders, 0 without sessions.",
              """WITH s AS (SELECT g.order_date AS metric_date, g.sales_channel, w.campaign_id,
                               count(DISTINCT w.session_id) AS sessions,
                               count(DISTINCT w.session_id) FILTER (WHERE w.event_type = 'PURCHASE') AS purchased
                        FROM gold.order_360 g JOIN silver.web_events w USING (order_id)
                        WHERE w.campaign_id IS NOT NULL
                        GROUP BY g.order_date, g.sales_channel, w.campaign_id)
                  SELECT count(*) FROM gold.channel_campaign_daily c
                  LEFT JOIN s USING (metric_date, sales_channel, campaign_id)
                  WHERE (c.campaign_spend > 0) IS DISTINCT FROM (c.roas IS NOT NULL)
                     OR abs(c.roas - c.net_revenue / NULLIF(c.campaign_spend, 0)) > 0.0001
                     OR c.conversion_rate IS NULL
                     OR abs(c.conversion_rate - coalesce(s.purchased::numeric / NULLIF(s.sessions, 0), 0)) > 0.0001"""),

    # Atribusi campaign tidak boleh menciptakan revenue.
    GoldCheck("gold_campaign_net_revenue_within_orders", "block",
              "Attributed revenue above total order revenue means an order was attributed more than once.",
              f"SELECT CASE WHEN coalesce((SELECT sum(net_revenue) FROM gold.channel_campaign_daily), 0) > "
              f"coalesce((SELECT sum(net_revenue) FROM gold.order_360), 0) + {TOL} THEN 1 ELSE 0 END"),
    # Gold vs Silver (rubrik README: revenue mismatch, refund mismatch, dan gross per produk-hari).
    GoldCheck("gold_order_refund_matches_silver", "block",
              "refunded_amount per order must equal completed refunds in silver.refund_events, and every refunded "
              "order must exist in order_360; Gold-only checks cannot see a refund lost or doubled by a join.",
              f"""SELECT (SELECT count(*) FROM gold.order_360 g
                          LEFT JOIN (SELECT order_id, sum(amount) AS r FROM silver.refund_events
                                     WHERE event_type = 'REFUND_COMPLETED' GROUP BY order_id) s USING (order_id)
                          WHERE abs(g.refunded_amount - coalesce(s.r, 0)) > {TOL})
                       + (SELECT count(*) FROM silver.refund_events
                          WHERE event_type = 'REFUND_COMPLETED'
                            AND order_id NOT IN (SELECT order_id FROM gold.order_360))"""),

    GoldCheck("gold_order_revenue_matches_silver", "block",
              "For captured orders, discount = item discounts + promotions and shipping = silver.orders; net plus "
              "refund must equal the captured payment, the money that actually came in.",
              f"""SELECT count(*) FROM gold.order_360 g
                  JOIN silver.orders o USING (order_id)
                  LEFT JOIN (SELECT order_id, sum(item_discount_amount) AS d
                             FROM silver.order_items GROUP BY order_id) i USING (order_id)
                  LEFT JOIN (SELECT order_id, sum(discount_amount) AS d
                             FROM silver.order_promotions GROUP BY order_id) pr USING (order_id)
                  WHERE g.captured_payment_amount > 0
                    AND (abs(g.discount_amount - coalesce(i.d, 0) - coalesce(pr.d, 0)) > {TOL}
                      OR abs(g.shipping_revenue - o.shipping_revenue) > {TOL}
                      OR abs(g.net_revenue + g.refunded_amount - g.captured_payment_amount) > {TOL})"""),

    GoldCheck("gold_product_daily_matches_silver_items", "block",
              "Rule 6: units_sold and gross_revenue per product-day must equal silver.order_items of captured orders "
              "on that order date; date totals alone would miss units or revenue moved between products.",
              f"""SELECT count(*) FROM gold.product_daily p
                  FULL JOIN (SELECT i.product_id, {business_date('o.ordered_at_utc')} AS metric_date,
                                    sum(i.quantity) AS units, sum(i.quantity * i.unit_price) AS gross
                             FROM silver.order_items i
                             JOIN silver.orders o USING (order_id)
                             JOIN silver.payments s USING (order_id)
                             WHERE s.captured_payment_amount > 0
                             GROUP BY 1, 2) s USING (product_id, metric_date)
                  WHERE coalesce(p.units_sold, 0) <> coalesce(s.units, 0)
                     OR abs(coalesce(p.gross_revenue, 0) - coalesce(s.gross, 0)) > {TOL}"""),
]




# Rekonsiliasi agregat Silver vs Gold (hanya baris Silver yang diterima; reject tidak dihitung).
# Setiap entri: (check, query Silver, query Gold); keduanya mengembalikan satu angka dan selisihnya paling besar TOL.
_PAID = "SELECT order_id FROM silver.payments WHERE captured_payment_amount > 0"
_ITEMS_PAID = f"FROM silver.order_items WHERE order_id IN ({_PAID})"
_SILVER_NET = (f"(SELECT coalesce(sum(quantity * unit_price - item_discount_amount), 0) {_ITEMS_PAID})"
               f" - (SELECT coalesce(sum(discount_amount), 0) FROM silver.order_promotions WHERE order_id IN ({_PAID}))"
               f" + (SELECT coalesce(sum(shipping_revenue), 0) FROM silver.orders WHERE order_id IN ({_PAID}))"
               " - (SELECT coalesce(sum(amount), 0) FROM silver.refund_events WHERE event_type = 'REFUND_COMPLETED')")
RECONCILIATION: list[tuple[str, str, str]] = [
    ("total_orders", "SELECT count(DISTINCT order_id) FROM silver.orders",
     "SELECT count(*) FROM gold.order_360"),
    ("valid_distinct_orders",
     "SELECT count(DISTINCT r.payload->>'order_id') FROM bronze.raw_records r WHERE r.source_name = 'orders' AND NOT EXISTS ("
     "SELECT 1 FROM silver.rejected_records x WHERE x.source_file_id = r.source_file_id AND x.line_no = r.line_no)",
     "SELECT count(DISTINCT order_id) FROM gold.order_360"),
    ("customers", "SELECT count(DISTINCT customer_id) FROM silver.orders",
     "SELECT count(DISTINCT customer_id) FROM gold.order_360"),
    ("gross", f"SELECT coalesce(sum(quantity * unit_price), 0) {_ITEMS_PAID}",
     "SELECT coalesce(sum(gross_merchandise_value), 0) FROM gold.order_360"),
    ("valid_discount", f"SELECT (SELECT coalesce(sum(item_discount_amount), 0) {_ITEMS_PAID})"
     f" + (SELECT coalesce(sum(discount_amount), 0) FROM silver.order_promotions WHERE order_id IN ({_PAID}))",
     "SELECT coalesce(sum(discount_amount), 0) FROM gold.order_360"),
    ("shipping", f"SELECT coalesce(sum(shipping_revenue), 0) FROM silver.orders WHERE order_id IN ({_PAID})",
     "SELECT coalesce(sum(shipping_revenue), 0) FROM gold.order_360"),
    ("captured_payment", "SELECT coalesce(sum(captured_payment_amount), 0) FROM silver.payments",
     "SELECT coalesce(sum(captured_payment_amount), 0) FROM gold.order_360"),
    ("refund", "SELECT coalesce(sum(amount), 0) FROM silver.refund_events WHERE event_type = 'REFUND_COMPLETED'",
     "SELECT coalesce(sum(refunded_amount), 0) FROM gold.order_360"),
    ("net_revenue", f"SELECT {_SILVER_NET}", "SELECT coalesce(sum(net_revenue), 0) FROM gold.order_360"),
    ("net_revenue_executive", f"SELECT {_SILVER_NET}",
     "SELECT coalesce(sum(net_revenue), 0) FROM gold.executive_kpis_daily"),
    ("units_sold", f"SELECT coalesce(sum(quantity), 0) {_ITEMS_PAID}",
     "SELECT coalesce(sum(units_sold), 0) FROM gold.product_daily"),
    ("campaign_spend", "SELECT coalesce(sum(spend_amount), 0) FROM silver.campaign_spend",
     "SELECT coalesce(sum(campaign_spend), 0) FROM gold.channel_campaign_daily"),
    ("support_tickets", "SELECT count(DISTINCT ticket_id) FROM silver.support_events",
     "SELECT coalesce(sum(support_contacts), 0) FROM gold.customer_daily"),
    ("return_orders", "SELECT count(DISTINCT order_id) FROM silver.return_events",
     "SELECT count(*) FROM gold.order_360 WHERE return_status <> 'NONE'"),
]


def run_reconciliation(conn, pipeline_run_id: str) -> list[tuple[str, object, object, object, bool]]:
    """Bandingkan setiap total Silver dengan total Gold, catat di ops, kembalikan (check, silver, gold, different, status)."""
    rows = []
    for name, silver_sql, gold_sql in RECONCILIATION:
        silver = conn.execute(silver_sql).fetchone()[0]
        gold = conn.execute(gold_sql).fetchone()[0]
        different = gold - silver
        status = abs(different) <= Decimal(TOL)
        record_check(conn, pipeline_run_id, f"gold_recon_{name}", "gold", status, action="block",
                     expected=str(silver), actual=str(gold),
                     details={"silver": str(silver), "gold": str(gold), "different": str(different)})
        rows.append((name, silver, gold, different, status))
    return rows


def run_gold_checks(conn, pipeline_run_id: str) -> list[tuple[str, str, bool, int]]:
    """Jalankan semua check, catat masing-masing di ops.quality_check_results, kembalikan (name, action, passed, violations)."""
    results = []
    for check in GOLD_CHECKS:
        violations = int(conn.execute(check.sql).fetchone()[0] or 0)
        passed = violations == 0
        record_check(conn, pipeline_run_id, check.name, "gold", passed, action=check.action,
                     expected="0 violations", actual=f"{violations} violations", details={"why": check.why})
        results.append((check.name, check.action, passed, violations))
    return results
