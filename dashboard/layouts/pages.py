"""Page builders for all 8 sections of the E-Commerce PySpark BI Dashboard."""

from __future__ import annotations

from typing import Any, Dict

import dash_bootstrap_components as dbc
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from dash import dash_table, dcc, html


def _kpi_card(title: str, value: str, accent: str = "#2563eb") -> dbc.Col:
    return dbc.Col(
        dbc.Card(
            dbc.CardBody([
                html.Div(title, className="kpi-title"),
                html.Div(value, className="kpi-value"),
            ]),
            className="kpi-card h-100",
            style={"borderLeftColor": accent},
        ),
        xs=12, sm=6, md=4, lg=2,
        className="mb-3",
    )


def _chart_card(title: str, figure: go.Figure, md: int = 6) -> dbc.Col:
    figure.update_layout(
        template="plotly_white",
        margin=dict(l=24, r=24, t=36, b=24),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    return dbc.Col(
        dbc.Card(
            [
                dbc.CardHeader(html.Strong(title), className="bg-white border-0 pt-3 pb-0"),
                dbc.CardBody(dcc.Graph(figure=figure, config={"displayModeBar": False})),
            ],
            className="chart-card h-100",
        ),
        xs=12, md=md,
        className="mb-4",
    )


def _table_card(title: str, df: pd.DataFrame, max_rows: int = 15, md: int = 12) -> dbc.Col:
    display_df = df.head(max_rows).copy()
    return dbc.Col(
        dbc.Card(
            [
                dbc.CardHeader(html.Strong(title), className="bg-white border-0 pt-3 pb-1"),
                dbc.CardBody(
                    dash_table.DataTable(
                        data=display_df.to_dict("records"),
                        columns=[{"name": c.replace("_", " ").title(), "id": c} for c in display_df.columns],
                        page_size=min(10, max_rows),
                        sort_action="native",
                        style_table={"overflowX": "auto"},
                        style_header={
                            "backgroundColor": "#eff6ff",
                            "color": "#1e3a8a",
                            "fontWeight": "600",
                            "border": "1px solid #e2e8f0",
                        },
                        style_cell={
                            "textAlign": "left",
                            "padding": "8px 10px",
                            "fontSize": "13px",
                            "border": "1px solid #f1f5f9",
                        },
                    )
                ),
            ],
            className="chart-card",
        ),
        xs=12, md=md,
        className="mb-4",
    )


def _empty_state(message: str) -> html.Div:
    return dbc.Alert(message, color="warning", className="mt-3")


def render_pipeline_not_ready() -> html.Div:
    """Clear instructional banner when pipeline outputs are missing."""
    return dbc.Alert(
        [
            html.H4("Pipeline Outputs Not Found", className="alert-heading"),
            html.P(
                "The PySpark analytics pipeline has not been executed yet, so analytical "
                "Parquet/CSV datasets and quality reports are not available."
            ),
            html.Hr(),
            html.P("Run these commands in the project root terminal:", className="mb-1 fw-bold"),
            html.Pre("python generate_data.py\npython main.py", className="bg-dark text-light p-3 rounded"),
            html.P("After the pipeline finishes, click 'Refresh Analytics' above.", className="mb-0"),
        ],
        color="info",
        className="mt-3 shadow-sm",
    )


def build_overview_page(filtered_df: pd.DataFrame) -> html.Div:
    if filtered_df.empty:
        return _empty_state("No orders match the current filters.")

    realized = filtered_df[filtered_df["is_realized"] == True]  # noqa: E712
    total_rev = float(realized["net_revenue"].sum())
    total_profit = float(realized["profit"].sum())
    total_orders = int(filtered_df["order_id"].nunique())
    total_customers = int(filtered_df["customer_id"].nunique())
    aov = float(realized["net_revenue"].mean()) if not realized.empty else 0.0
    margin = (total_profit / total_rev * 100.0) if total_rev > 0 else 0.0

    kpis = dbc.Row([
        _kpi_card("Net Revenue", f"${total_rev:,.2f}", "#2563eb"),
        _kpi_card("Total Profit", f"${total_profit:,.2f}", "#16a34a"),
        _kpi_card("Total Orders", f"{total_orders:,}", "#7c3aed"),
        _kpi_card("Customers", f"{total_customers:,}", "#0891b2"),
        _kpi_card("Avg Order Value", f"${aov:,.2f}", "#ea580c"),
        _kpi_card("Profit Margin", f"{margin:.2f}%", "#db2777"),
    ])

    monthly = realized.groupby("order_month", as_index=False)["net_revenue"].sum().sort_values("order_month")
    fig_monthly = px.line(monthly, x="order_month", y="net_revenue", markers=True, labels={"order_month": "Month", "net_revenue": "Net Revenue ($)"})

    cat_df = realized.groupby("category", as_index=False)["net_revenue"].sum().sort_values("net_revenue", ascending=False)
    fig_cat = px.bar(cat_df, x="category", y="net_revenue", color="category", labels={"category": "Category", "net_revenue": "Net Revenue ($)"})
    fig_cat.update_layout(showlegend=False)

    reg_df = realized.groupby("region", as_index=False)["net_revenue"].sum().sort_values("net_revenue", ascending=False)
    fig_reg = px.bar(reg_df, x="region", y="net_revenue", color="region", labels={"region": "Region", "net_revenue": "Net Revenue ($)"})
    fig_reg.update_layout(showlegend=False)

    top10 = (
        realized.groupby("product_name", as_index=False)["net_revenue"]
        .sum()
        .sort_values("net_revenue", ascending=False)
        .head(10)
    )
    fig_top10 = px.bar(top10, x="net_revenue", y="product_name", orientation="h", labels={"net_revenue": "Net Revenue ($)", "product_name": "Product"})
    fig_top10.update_layout(yaxis=dict(autorange="reversed"))

    status_df = filtered_df.groupby("order_status", as_index=False)["order_id"].nunique().rename(columns={"order_id": "orders"})
    fig_status = px.pie(status_df, names="order_status", values="orders", hole=0.45)

    return html.Div([
        kpis,
        dbc.Row([
            _chart_card("Monthly Revenue Trend", fig_monthly, md=8),
            _chart_card("Order Status Distribution", fig_status, md=4),
        ]),
        dbc.Row([
            _chart_card("Category Revenue", fig_cat, md=6),
            _chart_card("Regional Revenue", fig_reg, md=6),
        ]),
        dbc.Row([
            _chart_card("Top 10 Products by Net Revenue", fig_top10, md=12),
        ]),
    ])


def build_sales_page(filtered_df: pd.DataFrame) -> html.Div:
    if filtered_df.empty:
        return _empty_state("No orders match the current filters.")

    realized = filtered_df[filtered_df["is_realized"] == True]  # noqa: E712
    monthly = (
        realized.groupby("order_month", as_index=False)
        .agg(net_revenue=("net_revenue", "sum"), profit=("profit", "sum"))
        .sort_values("order_month")
    )
    monthly["mom_growth_pct"] = monthly["net_revenue"].pct_change() * 100.0

    fig_trend = px.line(monthly, x="order_month", y=["net_revenue", "profit"], markers=True, labels={"value": "Amount ($)", "order_month": "Month", "variable": "Metric"})
    fig_mom = px.bar(
        monthly.dropna(subset=["mom_growth_pct"]),
        x="order_month",
        y="mom_growth_pct",
        color="mom_growth_pct",
        color_continuous_scale="RdYlGn",
        labels={"order_month": "Month", "mom_growth_pct": "MoM Growth (%)"},
    )

    daily = realized.groupby("order_date", as_index=False)["net_revenue"].sum().sort_values("order_date")
    fig_daily = px.area(daily, x="order_date", y="net_revenue", labels={"order_date": "Date", "net_revenue": "Daily Revenue ($)"})

    pay_df = filtered_df.groupby("payment_method", as_index=False)["order_id"].nunique().rename(columns={"order_id": "orders"})
    fig_pay = px.pie(pay_df, names="payment_method", values="orders", hole=0.4)

    return html.Div([
        dbc.Row([
            _chart_card("Monthly Revenue vs Profit Comparison", fig_trend, md=7),
            _chart_card("Month-over-Month Revenue Growth (%)", fig_mom, md=5),
        ]),
        dbc.Row([
            _chart_card("Daily Sales Trend", fig_daily, md=8),
            _chart_card("Payment Method Distribution", fig_pay, md=4),
        ]),
    ])


def build_products_page(filtered_df: pd.DataFrame, bundle: Dict[str, Any]) -> html.Div:
    if filtered_df.empty:
        return _empty_state("No orders match the current filters.")

    realized = filtered_df[filtered_df["is_realized"] == True]  # noqa: E712
    prod_agg = (
        realized.groupby(["product_id", "product_name", "category"], as_index=False)
        .agg(units_sold=("quantity", "sum"), net_revenue=("net_revenue", "sum"), profit=("profit", "sum"))
        .round(2)
    )
    top_prods = prod_agg.sort_values("net_revenue", ascending=False).head(10)
    bottom_prods = prod_agg.sort_values("net_revenue", ascending=True).head(10)

    fig_top = px.bar(top_prods, x="net_revenue", y="product_name", color="category", orientation="h")
    fig_top.update_layout(yaxis=dict(autorange="reversed"))

    fig_bottom = px.bar(bottom_prods, x="net_revenue", y="product_name", color="category", orientation="h")

    cat_perf = (
        realized.groupby("category", as_index=False)
        .agg(net_revenue=("net_revenue", "sum"), profit=("profit", "sum"))
        .round(2)
    )
    fig_cat = px.bar(cat_perf, x="category", y=["net_revenue", "profit"], barmode="group")

    fig_profit = px.scatter(
        prod_agg,
        x="net_revenue",
        y="profit",
        size="units_sold",
        color="category",
        hover_name="product_name",
        labels={"net_revenue": "Net Revenue ($)", "profit": "Profit ($)"},
    )

    rankings_df = bundle.get("product_rankings", pd.DataFrame())
    return html.Div([
        dbc.Row([
            _chart_card("Top 10 Products", fig_top, md=6),
            _chart_card("Bottom 10 Products", fig_bottom, md=6),
        ]),
        dbc.Row([
            _chart_card("Category Performance (Revenue vs Profit)", fig_cat, md=6),
            _chart_card("Profit vs Revenue by Product", fig_profit, md=6),
        ]),
        dbc.Row([
            _table_card("Product Rankings (DENSE_RANK within Category)", rankings_df, max_rows=20, md=12),
        ]),
    ])


def build_customers_page(filtered_df: pd.DataFrame, bundle: Dict[str, Any]) -> html.Div:
    if filtered_df.empty:
        return _empty_state("No orders match the current filters.")

    realized = filtered_df[filtered_df["is_realized"] == True]  # noqa: E712
    cust_agg = (
        realized.groupby(["customer_id", "customer_name", "region"], as_index=False)
        .agg(total_orders=("order_id", "nunique"), total_spend=("net_revenue", "sum"))
        .round(2)
    )
    top_custs = cust_agg.sort_values("total_spend", ascending=False).head(12)
    fig_top_cust = px.bar(top_custs, x="total_spend", y="customer_name", color="region", orientation="h")
    fig_top_cust.update_layout(yaxis=dict(autorange="reversed"))

    seg_df = bundle.get("customer_segments", pd.DataFrame())
    if not seg_df.empty:
        seg_counts = seg_df.groupby("customer_segment", as_index=False)["customer_id"].count().rename(columns={"customer_id": "customers"})
        fig_seg = px.pie(seg_counts, names="customer_segment", values="customers", hole=0.45)
    else:
        fig_seg = go.Figure()

    fig_spend_dist = px.histogram(cust_agg, x="total_spend", nbins=30, labels={"total_spend": "Customer Spend ($)"})
    fig_orders_dist = px.histogram(cust_agg, x="total_orders", nbins=20, labels={"total_orders": "Orders per Customer"})

    return html.Div([
        dbc.Row([
            _chart_card("Top Customers by Spending", fig_top_cust, md=7),
            _chart_card("Customer Segmentation (Rule-Based)", fig_seg, md=5),
        ]),
        dbc.Row([
            _chart_card("Customer Spending Distribution", fig_spend_dist, md=6),
            _chart_card("Orders per Customer Distribution", fig_orders_dist, md=6),
        ]),
        dbc.Row([
            _table_card("Top Customers & Regional Rankings", seg_df, max_rows=15, md=12)
            if not seg_df.empty
            else html.Div(),
        ]),
    ])


def build_regional_page(filtered_df: pd.DataFrame) -> html.Div:
    if filtered_df.empty:
        return _empty_state("No orders match the current filters.")

    realized = filtered_df[filtered_df["is_realized"] == True]  # noqa: E712
    reg_agg = (
        realized.groupby("region", as_index=False)
        .agg(net_revenue=("net_revenue", "sum"), customers=("customer_id", "nunique"), orders=("order_id", "nunique"))
        .sort_values("net_revenue", ascending=False)
    )
    city_agg = (
        realized.groupby(["city", "state", "region"], as_index=False)
        .agg(net_revenue=("net_revenue", "sum"), orders=("order_id", "nunique"), profit=("profit", "sum"))
        .sort_values("net_revenue", ascending=False)
        .round(2)
    )

    fig_reg_rev = px.bar(reg_agg, x="region", y="net_revenue", color="region")
    fig_reg_cust = px.pie(reg_agg, names="region", values="customers", hole=0.4)
    fig_city = px.bar(city_agg.head(15), x="net_revenue", y="city", color="region", orientation="h")
    fig_city.update_layout(yaxis=dict(autorange="reversed"))

    return html.Div([
        dbc.Row([
            _chart_card("Revenue by Region", fig_reg_rev, md=7),
            _chart_card("Regional Customer Distribution", fig_reg_cust, md=5),
        ]),
        dbc.Row([
            _chart_card("Top 15 Cities by Net Revenue", fig_city, md=12),
        ]),
        dbc.Row([
            _table_card("City-Wise Performance Breakdown", city_agg, max_rows=20, md=12),
        ]),
    ])


def build_inventory_page(bundle: Dict[str, Any]) -> html.Div:
    inv_df = bundle.get("inventory_alerts", pd.DataFrame())
    if inv_df.empty:
        return _empty_state("Inventory alerts dataset is unavailable.")

    out_of_stock = inv_df[inv_df["stock_alert_status"] == "Out of Stock"]
    low_stock = inv_df[inv_df["stock_alert_status"].isin(["Critical Low Stock", "Low Stock"])]

    kpis = dbc.Row([
        _kpi_card("Total SKUs", f"{len(inv_df):,}", "#2563eb"),
        _kpi_card("Out of Stock", f"{len(out_of_stock):,}", "#dc2626"),
        _kpi_card("Low Stock Alerts", f"{len(low_stock):,}", "#ea580c"),
        _kpi_card("Healthy SKUs", f"{len(inv_df) - len(out_of_stock) - len(low_stock):,}", "#16a34a"),
    ])

    status_counts = inv_df.groupby("stock_alert_status", as_index=False)["product_id"].count().rename(columns={"product_id": "sku_count"})
    fig_status = px.pie(status_counts, names="stock_alert_status", values="sku_count", hole=0.45)

    cat_inv = inv_df.groupby("category", as_index=False)["stock_quantity"].sum().sort_values("stock_quantity", ascending=False)
    fig_cat_inv = px.bar(cat_inv, x="category", y="stock_quantity", color="category", labels={"stock_quantity": "Total Units in Stock"})
    fig_cat_inv.update_layout(showlegend=False)

    alerts_only = inv_df[inv_df["needs_reorder"] == True].sort_values("stock_quantity")  # noqa: E712

    return html.Div([
        kpis,
        dbc.Row([
            _chart_card("Stock Alert Breakdown", fig_status, md=5),
            _chart_card("Category-Wise Inventory Units", fig_cat_inv, md=7),
        ]),
        dbc.Row([
            _table_card("Products Requiring Reorder (Out-of-Stock & Low Stock)", alerts_only, max_rows=25, md=12),
        ]),
    ])


def build_data_quality_page(bundle: Dict[str, Any]) -> html.Div:
    q = bundle.get("quality_summary", {})
    if not q:
        return _empty_state("Data quality report not found.")

    kpis = dbc.Row([
        _kpi_card("Data Quality Score", f"{q.get('data_quality_percentage', 0)}%", "#16a34a"),
        _kpi_card("Total Input", f"{q.get('total_input_records', 0):,}", "#2563eb"),
        _kpi_card("Valid Records", f"{q.get('valid_records', 0):,}", "#0891b2"),
        _kpi_card("Rejected Records", f"{q.get('rejected_records', 0):,}", "#dc2626"),
        _kpi_card("Duplicates Removed", f"{q.get('duplicate_count', 0):,}", "#ea580c"),
        _kpi_card("Missing Values", f"{q.get('missing_value_count', 0):,}", "#7c3aed"),
    ])

    by_ds = q.get("by_dataset", {})
    ds_rows = [
        {"dataset": name.title(), "valid": stats["valid_records"], "rejected": stats["rejected_records"]}
        for name, stats in by_ds.items()
    ]
    ds_df = pd.DataFrame(ds_rows)
    fig_valid_rej = px.bar(ds_df, x="dataset", y=["valid", "rejected"], barmode="group")

    reasons_df = pd.DataFrame(q.get("rejection_reason_breakdown", []))
    fig_reasons = (
        px.bar(reasons_df, x="count", y="rejection_reason", color="dataset", orientation="h")
        if not reasons_df.empty
        else go.Figure()
    )
    fig_reasons.update_layout(yaxis=dict(autorange="reversed"))

    rej_table = bundle.get("rejected_records", pd.DataFrame())
    return html.Div([
        kpis,
        dbc.Row([
            _chart_card("Valid vs Rejected Records by Dataset", fig_valid_rej, md=5),
            _chart_card("Rejection Reasons Breakdown", fig_reasons, md=7),
        ]),
        dbc.Row([
            _table_card("Sample Rejected Records (Audit Trail)", rej_table, max_rows=20, md=12)
            if not rej_table.empty
            else html.Div(),
        ]),
    ])


def build_monitoring_page(bundle: Dict[str, Any]) -> html.Div:
    m = bundle.get("execution_metrics", {})
    if not m:
        return _empty_state("Execution metrics not found.")

    rec = m.get("records_processed", {})
    kpis = dbc.Row([
        _kpi_card("Pipeline Status", m.get("status", "UNKNOWN"), "#16a34a" if m.get("status") == "SUCCESS" else "#dc2626"),
        _kpi_card("Duration", f"{m.get('duration_seconds', 0):.2f}s", "#2563eb"),
        _kpi_card("Input Records", f"{rec.get('total_input', 0):,}", "#0891b2"),
        _kpi_card("Enriched Orders", f"{rec.get('enriched_orders', 0):,}", "#7c3aed"),
        _kpi_card("Failed Stages", f"{len(m.get('failed_stages', []))}", "#ea580c"),
    ])

    stages_df = pd.DataFrame([
        {"stage": k, "status": v} for k, v in m.get("stages", {}).items()
    ])
    outputs_df = pd.DataFrame([
        {"output_table": k, "row_count": v} for k, v in m.get("output_table_counts", {}).items()
    ])

    logs_text = bundle.get("logs", "No logs recorded.")
    return html.Div([
        kpis,
        dbc.Row([
            _table_card("Pipeline Stage Execution Status", stages_df, max_rows=15, md=5),
            _table_card("Exported Output Table Counts", outputs_df, max_rows=25, md=7),
        ]),
        dbc.Row([
            dbc.Col(
                dbc.Card([
                    dbc.CardHeader(html.Strong("Recent Execution Logs (logs/pipeline_execution.log)"), className="bg-white border-0 pt-3"),
                    dbc.CardBody(html.Pre(logs_text, className="log-box")),
                ], className="chart-card"),
                xs=12,
            )
        ]),
    ])
