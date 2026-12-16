# Data Dictionary — E-Commerce PySpark Analytics

This document describes every source column across `customers`, `products`, and `orders` (CSV/JSON), the unified `rejected_records` audit table, derived columns in `enriched_orders`, and key analytical output tables.

---

## 1. Source Dataset: `customers`

| Column | Data Type | Nullable (Raw) | Description | Validation & Cleaning Rules |
|---|---|---|---|---|
| `customer_id` | `STRING` | Yes (anomalies) | Unique customer identifier (`CUST-00001`). | Must be non-null/non-blank; deduplicated by `customer_id`. |
| `customer_name` | `STRING` | Yes | Synthetic full name of the customer. | Trimmed; missing/blank imputed as `"Unknown Customer"`. |
| `email` | `STRING` | Yes | Synthetic contact email (`@synthmail.test`). | Trimmed; missing/blank filled with `"unknown@example.invalid"`. |
| `age` | `INT` | Yes | Customer age in years. | If non-null, must satisfy `13 <= age <= 100` (otherwise rejected); null imputed to `30`. |
| `gender` | `STRING` | Yes | Customer gender (`Female`, `Male`, `Non-Binary`). | Missing/blank filled with `"Unspecified"`. |
| `city` | `STRING` | Yes | City of residence. | Missing/blank filled with `"Unknown"`. |
| `state` | `STRING` | Yes | State/union territory of residence. | Missing/blank filled with `"Unknown"`. |
| `region` | `STRING` | Yes | Macro geographic region (`North`, `South`, `East`, `West`, `Central`). | Missing/blank filled with `"Unknown"`; standardized to Title Case (`initcap`). |
| `signup_date` | `STRING` → `DATE` | Yes | Date customer registered on platform (`yyyy-MM-dd`). | Parsed strictly as `yyyy-MM-dd`; invalid, missing, or future dates rejected. |

---

## 2. Source Dataset: `products`

| Column | Data Type | Nullable (Raw) | Description | Validation & Cleaning Rules |
|---|---|---|---|---|
| `product_id` | `STRING` | Yes (anomalies) | Unique product SKU identifier (`PROD-0001`). | Must be non-null/non-blank; deduplicated by `product_id`. |
| `product_name` | `STRING` | Yes | Display name of the product. | Trimmed; missing/blank rejected. |
| `category` | `STRING` | Yes | Top-level product category. | Standardized via `CATEGORY_STANDARDIZATION_MAP` (`"elec."` / `"ELECTRONICS"` → `"Electronics"`, `"home & kitchen"` → `"Home & Kitchen"`, etc.); fallback `initcap` or `"Uncategorized"`. |
| `subcategory` | `STRING` | Yes | Secondary product classification. | Trimmed; missing/blank filled with `"General"`. |
| `unit_price` | `DOUBLE` | Yes | Selling price per unit. | Must be strictly `> 0`; null or `<= 0` rejected; rounded to 2 decimals. |
| `cost_price` | `DOUBLE` | Yes | Procurement cost per unit. | Must satisfy `0 <= cost_price <= unit_price`; invalid rows rejected; rounded to 2 decimals. |
| `stock_quantity` | `INT` | Yes | Current warehouse inventory count. | Must be non-null and `>= 0`; used for Inventory Intelligence alerts. |
| `supplier` | `STRING` | Yes | Primary vendor/supplier name. | Trimmed; missing/blank filled with `"Unknown Supplier"`. |

---

## 3. Source Dataset: `orders`

| Column | Data Type | Nullable (Raw) | Description | Validation & Cleaning Rules |
|---|---|---|---|---|
| `order_id` | `STRING` | Yes (anomalies) | Unique order identifier (`ORD-000001`). | Must be non-null/non-blank; duplicate `order_id` rows rejected. |
| `customer_id` | `STRING` | Yes | Foreign key referencing `cleaned_customers.customer_id`. | Must be non-null and exist in `cleaned_customers` (FK check). |
| `product_id` | `STRING` | Yes | Foreign key referencing `cleaned_products.product_id`. | Must be non-null and exist in `cleaned_products` (FK check). |
| `order_date` | `STRING` → `DATE` | Yes | Transaction date (`yyyy-MM-dd`). | Strictly parsed as `yyyy-MM-dd`; must satisfy `2020-01-01 <= order_date <= current_date`. |
| `quantity` | `INT` | Yes | Number of units ordered. | Must be non-null and strictly `> 0`. |
| `discount_pct` | `DOUBLE` | Yes | Discount percentage applied (`0.0` to `80.0`). | Null filled with `0.0`; values `< 0.0` or `> 80.0` rejected. |
| `payment_method` | `STRING` | Yes | Payment channel (`UPI`, `Credit Card`, `Debit Card`, `Net Banking`, `Wallet`, `Cash on Delivery`). | Missing/blank filled with `"Unknown"`. |
| `order_status` | `STRING` | Yes | Lifecycle state (`Completed`, `Shipped`, `Processing`, `Cancelled`, `Returned`). | Standardized to Title Case; missing/blank filled with `"Processing"`. |
| `shipping_status` | `STRING` | Yes | Fulfillment state (`Delivered`, `In Transit`, `Pending`, `Cancelled`, `Returned`). | Standardized to Title Case; missing/blank filled with `"Pending"`. |

---

## 4. Rejected Audit Trail (`rejected_records`)

| Column | Data Type | Nullable | Description |
|---|---|---|---|
| `dataset` | `STRING` | No | Source dataset name (`customers`, `products`, or `orders`). |
| `record_id` | `STRING` | Yes | Primary identifier of the rejected record (`"NULL_ID"` when missing). |
| `rejection_reason` | `STRING` | No | Explicit rule that failed (e.g., `Duplicate order_id`, `Unknown product_id (FK violation)`, `Invalid or non-positive quantity`). |
| `raw_payload` | `STRING` | Yes | Full original row serialized as a JSON string for root-cause auditing. |

---

## 5. Derived & Analytical Columns (`enriched_orders`)

| Column | Type | Formula / Logic | Business Meaning |
|---|---|---|---|
| `gross_revenue` | `DOUBLE` | `ROUND(unit_price * quantity, 2)` | Total list value before discounts. |
| `discount_amount` | `DOUBLE` | `ROUND(gross_revenue * (discount_pct / 100.0), 2)` | Monetary discount granted on the line item. |
| `net_revenue` | `DOUBLE` | `ROUND(gross_revenue - discount_amount, 2)` | Net revenue after discount. |
| `total_cost` | `DOUBLE` | `ROUND(cost_price * quantity, 2)` | Cost of goods sold (COGS). |
| `profit` | `DOUBLE` | `ROUND(net_revenue - total_cost, 2)` | Net gross margin profit (`net_revenue - total_cost`). |
| `profit_margin` | `DOUBLE` | `ROUND(CASE WHEN net_revenue > 0 THEN (profit / net_revenue) * 100 ELSE 0 END, 2)` | Percentage profit margin on net revenue. |
| `order_month` | `STRING` | `DATE_FORMAT(order_date, 'yyyy-MM')` | Year-month bucket (`YYYY-MM`) for time-series aggregation. |
| `order_year` | `INT` | `YEAR(order_date)` | Calendar year (`2024`, `2025`, etc.). |
| `is_realized` | `BOOLEAN` | `order_status NOT IN ('Cancelled', 'Returned')` | Distinguishes realized revenue orders from cancelled/returned orders. |

---

## 6. Key Analytical Output Columns

| Table | Derived Columns | Logic |
|---|---|---|
| `monthly_growth` | `running_cumulative_revenue`, `prev_month_revenue`, `mom_revenue_change`, `mom_growth_pct` | Cumulative `SUM()` and `LAG(..., 1)` over `order_month`. |
| `product_rankings` | `category_dense_rank`, `overall_revenue_rank`, `profit_margin_pct` | `DENSE_RANK()` partitioned by `category` and `RANK()` overall by `net_revenue DESC`. |
| `customer_rankings` | `region_rank`, `total_spend`, `total_orders`, `avg_order_value` | `RANK()` partitioned by `region` ordered by `total_spend DESC`. |
| `customer_segments` | `customer_segment` | `High Value` (`total_spend >= 1500` OR `total_orders >= 8`), `Regular` (`total_spend >= 400` OR `total_orders >= 3`), else `Occasional`. |
| `latest_customer_orders` | `order_id`, `order_date`, `net_revenue`, `order_status` | Most recent order per `customer_id` via `ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_date DESC, order_id DESC) = 1`. |
| `inventory_alerts` | `units_sold_historical`, `stock_alert_status`, `needs_reorder` | `Out of Stock` (`<= 0`), `Critical Low Stock` (`1–5`), `Low Stock` (`6–15`), `Healthy` (`> 15`). |
