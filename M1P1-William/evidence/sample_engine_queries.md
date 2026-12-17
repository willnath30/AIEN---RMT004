# Sample engine queries

### Q01. What is total net revenue by sales channel?

Jawaban engine: "Net revenue is aggregated at the order grain by sales channel. Returned 4 row(s)."

```sql
SELECT sales_channel, SUM(net_revenue) AS net_revenue FROM gold.order_360 GROUP BY sales_channel ORDER BY net_revenue DESC
```

| sales_channel | net_revenue |
|---|---|
| WEB | 3,012,398.86 |
| STORE | 2,953,476.30 |
| MOBILE_APP | 2,940,228.79 |
| MARKETPLACE | 2,879,826.04 |

### Q02. Which channels had the highest refund rate?

Jawaban engine: "Refund rate is orders with a completed refund divided by orders with captured payment. Returned 4 row(s)."

```sql
SELECT sales_channel, COUNT(*) FILTER (WHERE refunded_amount > 0)::NUMERIC / NULLIF(COUNT(*) FILTER (WHERE captured_payment_amount > 0), 0) AS refund_rate FROM gold.order_360 GROUP BY sales_channel ORDER BY refund_rate DESC NULLS LAST
```

| sales_channel | refund_rate |
|---|---|
| MOBILE_APP | 0.2036 |
| WEB | 0.2012 |
| MARKETPLACE | 0.1959 |
| STORE | 0.1911 |

### Q03. How many orders were placed each day?

Jawaban engine: "Orders are counted from the one-row-per-order Gold table. Returned 90 row(s)."

```sql
SELECT order_date, COUNT(*) AS total_orders FROM gold.order_360 GROUP BY order_date ORDER BY order_date
```

| order_date | total_orders |
|---|---|
| 2026-06-22 | 124 |
| 2026-06-23 | 106 |
| 2026-06-24 | 109 |
| 2026-06-25 | 96 |
| 2026-06-26 | 105 |

### Q04. What is the average order value by channel?

Jawaban engine: "Average order value uses net revenue per resolved order. Returned 4 row(s)."

```sql
SELECT sales_channel, AVG(net_revenue) AS average_order_value FROM gold.order_360 GROUP BY sales_channel ORDER BY average_order_value DESC
```

| sales_channel | average_order_value |
|---|---|
| WEB | 1,202.55 |
| MOBILE_APP | 1,180.81 |
| STORE | 1,174.34 |
| MARKETPLACE | 1,161.22 |

### Q05. Which products had stockouts?

Jawaban engine: "Stockouts are product-day rows with zero available inventory. The query returned no rows."

```sql
SELECT product_id, metric_date FROM gold.product_daily WHERE stockout_flag IS TRUE ORDER BY metric_date, product_id
```

Tidak ada baris.

### Q06. Which product categories generated the most revenue?

Jawaban engine: "Product revenue is aggregated from product-day facts. Returned 6 row(s)."

```sql
SELECT active_category, SUM(net_revenue) AS net_revenue FROM gold.product_daily GROUP BY active_category ORDER BY net_revenue DESC
```

| active_category | net_revenue |
|---|---|
| fashion | 2,540,175.36 |
| electronics | 2,452,131.98 |
| sports | 2,349,924.20 |
| home | 1,780,433.44 |
| grocery | 1,663,260.81 |

### Q07. How many customers were active each day?

Jawaban engine: "Active customers are customers with at least one order on the date. Returned 90 row(s)."

```sql
SELECT metric_date, COUNT(DISTINCT customer_id) AS active_customers FROM gold.customer_daily WHERE order_count > 0 GROUP BY metric_date ORDER BY metric_date
```

| metric_date | active_customers |
|---|---|
| 2026-06-22 | 121 |
| 2026-06-23 | 101 |
| 2026-06-24 | 107 |
| 2026-06-25 | 94 |
| 2026-06-26 | 103 |

### Q08. What is the repeat customer rate by day?

Jawaban engine: "Repeat rate is calculated over active customer-day rows. Returned 90 row(s)."

```sql
SELECT metric_date, AVG(CASE WHEN repeat_customer_flag THEN 1.0 ELSE 0.0 END) AS repeat_customer_rate FROM gold.customer_daily WHERE order_count > 0 GROUP BY metric_date ORDER BY metric_date
```

| metric_date | repeat_customer_rate |
|---|---|
| 2026-06-22 | 0 |
| 2026-06-23 | 0.0396 |
| 2026-06-24 | 0.1121 |
| 2026-06-25 | 0.1277 |
| 2026-06-26 | 0.165 |

### Q09. Which campaigns had the best roas?

Jawaban engine: "ROAS is attributed net revenue divided by campaign spend; campaigns without spend are excluded from the ranking. Returned 10 row(s)."

```sql
SELECT campaign_id, SUM(net_revenue) / NULLIF(SUM(campaign_spend), 0) AS roas FROM gold.channel_campaign_daily GROUP BY campaign_id HAVING SUM(campaign_spend) > 0 ORDER BY roas DESC
```

| campaign_id | roas |
|---|---|
| CMP-04 | 41.55 |
| CMP-05 | 40.20 |
| CMP-09 | 39.99 |
| CMP-02 | 39.84 |
| CMP-01 | 38.78 |

### Q10. Which channel and campaign combination drove the most orders?

Jawaban engine: "Orders are grouped at the channel-campaign-day grain before aggregation. Returned 30 row(s)."

```sql
SELECT sales_channel, campaign_id, SUM(attributed_orders) AS orders FROM gold.channel_campaign_daily GROUP BY sales_channel, campaign_id ORDER BY orders DESC
```

| sales_channel | campaign_id | orders |
|---|---|---|
| MARKETPLACE | CMP-05 | 273 |
| MOBILE_APP | CMP-08 | 269 |
| WEB | CMP-04 | 267 |
| MOBILE_APP | CMP-01 | 266 |
| MARKETPLACE | CMP-10 | 260 |

### Q11. What was the daily net revenue?

Jawaban engine: "The executive KPI table provides the daily net revenue metric. Returned 90 row(s)."

```sql
SELECT metric_date, net_revenue FROM gold.executive_kpis_daily ORDER BY metric_date
```

| metric_date | net_revenue |
|---|---|
| 2026-06-22 | 128,123.10 |
| 2026-06-23 | 130,250.76 |
| 2026-06-24 | 111,411.26 |
| 2026-06-25 | 118,934.27 |
| 2026-06-26 | 116,775.24 |

### Q12. What was the daily refund rate?

Jawaban engine: "The executive KPI table provides the daily refund rate metric. Returned 90 row(s)."

```sql
SELECT metric_date, refund_rate FROM gold.executive_kpis_daily ORDER BY metric_date
```

| metric_date | refund_rate |
|---|---|
| 2026-06-22 | 0.1909 |
| 2026-06-23 | 0.2644 |
| 2026-06-24 | 0.2447 |
| 2026-06-25 | 0.2151 |
| 2026-06-26 | 0.2222 |

### Q13. What was the daily return rate?

Jawaban engine: "The executive KPI table provides the daily return rate metric. Returned 90 row(s)."

```sql
SELECT metric_date, return_rate FROM gold.executive_kpis_daily ORDER BY metric_date
```

| metric_date | return_rate |
|---|---|
| 2026-06-22 | 0.1048 |
| 2026-06-23 | 0.1038 |
| 2026-06-24 | 0.1101 |
| 2026-06-25 | 0.0938 |
| 2026-06-26 | 0.0952 |

### Q14. What was the daily stockout rate?

Jawaban engine: "The executive KPI table provides the daily stockout rate metric. Returned 90 row(s)."

```sql
SELECT metric_date, stockout_rate FROM gold.executive_kpis_daily ORDER BY metric_date
```

| metric_date | stockout_rate |
|---|---|
| 2026-06-22 | 0 |
| 2026-06-23 | 0 |
| 2026-06-24 | 0 |
| 2026-06-25 | 0 |
| 2026-06-26 | 0 |

### Q15. Which orders were fully refunded?

Jawaban engine: "Fully refunded orders have a completed refund equal to their captured payment. Returned 100 row(s)."

```sql
SELECT order_id, captured_payment_amount, refunded_amount FROM gold.order_360 WHERE captured_payment_amount > 0 AND refunded_amount = captured_payment_amount ORDER BY order_id
```

| order_id | captured_payment_amount | refunded_amount |
|---|---|---|
| ORD-000018 | 1,063.59 | 1,063.59 |
| ORD-000058 | 3,203.06 | 3,203.06 |
| ORD-000077 | 4,028.54 | 4,028.54 |
| ORD-000085 | 880.66 | 880.66 |
| ORD-000091 | 3,095.43 | 3,095.43 |

### Q16. Which customers generated the most net revenue?

Jawaban engine: "Customer revenue is aggregated from customer-day facts. Returned 100 row(s)."

```sql
SELECT customer_id, SUM(net_revenue) AS net_revenue FROM gold.customer_daily GROUP BY customer_id ORDER BY net_revenue DESC
```

| customer_id | net_revenue |
|---|---|
| CUST-02347 | 17,629.15 |
| CUST-00829 | 17,362.03 |
| CUST-00953 | 16,844.45 |
| CUST-00744 | 16,725.84 |
| CUST-02245 | 16,605.36 |

### Q17. Which customers contacted customer support the most?

Jawaban engine: "Support contacts are linked to customer-day facts. Returned 100 row(s)."

```sql
SELECT customer_id, SUM(support_contacts) AS support_contacts FROM gold.customer_daily WHERE support_contacts > 0 GROUP BY customer_id ORDER BY support_contacts DESC
```

| customer_id | support_contacts |
|---|---|
| CUST-01421 | 5 |
| CUST-01476 | 5 |
| CUST-00615 | 4 |
| CUST-02483 | 4 |
| CUST-00694 | 4 |

### Q18. Which categories had the highest refunded units?

Jawaban engine: "Refunded units are the units of fully refunded orders, summed per product category. Returned 6 row(s)."

```sql
SELECT active_category, SUM(refunded_units) AS refunded_units FROM gold.product_daily GROUP BY active_category ORDER BY refunded_units DESC
```

| active_category | refunded_units |
|---|---|
| sports | 629 |
| fashion | 625 |
| electronics | 593 |
| home | 395 |
| grocery | 380 |

### Q19. How much campaign spend was recorded?

Jawaban engine: "Campaign spend is summed after channel-campaign-day deduplication. Returned 10 row(s)."

```sql
SELECT campaign_id, SUM(campaign_spend) AS campaign_spend FROM gold.channel_campaign_daily GROUP BY campaign_id ORDER BY campaign_id
```

| campaign_id | campaign_spend |
|---|---|
| CMP-01 | 22,511.56 |
| CMP-02 | 21,681.63 |
| CMP-03 | 24,327.65 |
| CMP-04 | 22,321.34 |
| CMP-05 | 22,623.13 |

### Q20. Which days had the most orders?

Jawaban engine: "Daily order volume comes from executive KPI facts. Returned 90 row(s)."

```sql
SELECT metric_date, total_orders FROM gold.executive_kpis_daily ORDER BY total_orders DESC, metric_date
```

| metric_date | total_orders |
|---|---|
| 2026-07-18 | 136 |
| 2026-07-23 | 134 |
| 2026-09-11 | 132 |
| 2026-08-27 | 130 |
| 2026-09-15 | 130 |

### Q21. What are the top products by units sold?

Jawaban engine: "Product units are summed from product-day facts. Returned 80 row(s)."

```sql
SELECT product_id, SUM(units_sold) AS units_sold FROM gold.product_daily GROUP BY product_id ORDER BY units_sold DESC
```

| product_id | units_sold |
|---|---|
| PROD-00056 | 789 |
| PROD-00014 | 786 |
| PROD-00024 | 771 |
| PROD-00008 | 757 |
| PROD-00001 | 749 |

### Q22. What is the captured payment total by day?

Jawaban engine: "Captured payment totals are deduplicated at the order grain. Returned 90 row(s)."

```sql
SELECT order_date, SUM(captured_payment_amount) AS captured_payment_amount FROM gold.order_360 GROUP BY order_date ORDER BY order_date
```

| order_date | captured_payment_amount |
|---|---|
| 2026-06-22 | 144,097.72 |
| 2026-06-23 | 147,277.41 |
| 2026-06-24 | 124,202.36 |
| 2026-06-25 | 133,183.80 |
| 2026-06-26 | 131,742.14 |

### Q23. What is the refund total by day?

Jawaban engine: "Refund totals are deduplicated at the order grain. Returned 90 row(s)."

```sql
SELECT order_date, SUM(refunded_amount) AS refunded_amount FROM gold.order_360 GROUP BY order_date ORDER BY order_date
```

| order_date | refunded_amount |
|---|---|
| 2026-06-22 | 15,974.62 |
| 2026-06-23 | 17,026.65 |
| 2026-06-24 | 12,791.10 |
| 2026-06-25 | 14,249.53 |
| 2026-06-26 | 14,966.90 |

### Q24. Which channels have the most repeat customers?

Jawaban engine: "Repeat customers are grouped by their active channel on each customer-day. Returned 4 row(s)."

```sql
SELECT active_channel, COUNT(DISTINCT customer_id) AS repeat_customers FROM gold.customer_daily WHERE repeat_customer_flag GROUP BY active_channel ORDER BY repeat_customers DESC
```

| active_channel | repeat_customers |
|---|---|
| STORE | 1306 |
| MARKETPLACE | 1285 |
| WEB | 1284 |
| MOBILE_APP | 1259 |

### Q25. When was the data last refreshed?

Jawaban engine: "Freshness is read from the executive KPI contract. Returned 1 row(s)."

```sql
SELECT MAX(data_freshness_utc) AS last_refresh_utc FROM gold.executive_kpis_daily
```

| last_refresh_utc |
|---|
| 2026-10-01T17:09:00+00:00 |
