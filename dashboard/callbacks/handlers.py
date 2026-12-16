"""Interactive Dash callbacks for navigation, filtering, refresh, and CSV download."""

from __future__ import annotations

from dash import Input, Output, State, callback_context, dcc
import dash

from dashboard.data_loader import filter_enriched_orders, load_dashboard_bundle
from dashboard.layouts.pages import (
    build_customers_page,
    build_data_quality_page,
    build_inventory_page,
    build_monitoring_page,
    build_overview_page,
    build_products_page,
    build_regional_page,
    build_sales_page,
    render_pipeline_not_ready,
)

NAV_IDS = [
    "nav-overview",
    "nav-sales",
    "nav-products",
    "nav-customers",
    "nav-regional",
    "nav-inventory",
    "nav-quality",
    "nav-monitoring",
]


def register_callbacks(app: dash.Dash) -> None:
    """Attach all interactive callbacks to the Dash app instance."""

    @app.callback(
        [Output("active-page-store", "data")] + [Output(nid, "active") for nid in NAV_IDS],
        [Input(nid, "n_clicks") for nid in NAV_IDS],
        State("active-page-store", "data"),
        prevent_initial_call=True,
    )
    def switch_page(*args):
        ctx = callback_context
        current_page = args[-1] or "nav-overview"
        if ctx.triggered:
            triggered_id = ctx.triggered[0]["prop_id"].split(".")[0]
            if triggered_id in NAV_IDS:
                current_page = triggered_id
        return [current_page] + [nid == current_page for nid in NAV_IDS]

    @app.callback(
        [
            Output("category-filter", "options"),
            Output("region-filter", "options"),
            Output("date-range-filter", "min_date_allowed"),
            Output("date-range-filter", "max_date_allowed"),
            Output("date-range-filter", "start_date"),
            Output("date-range-filter", "end_date"),
        ],
        Input("refresh-btn", "n_clicks"),
    )
    def refresh_filter_options(_n_clicks):
        bundle = load_dashboard_bundle()
        if not bundle.get("ready"):
            return [], [], None, None, None, None
        enriched = bundle["enriched_orders"]
        if enriched.empty:
            return [], [], None, None, None, None

        cats = sorted(enriched["category"].dropna().unique().tolist())
        regs = sorted(enriched["region"].dropna().unique().tolist())
        min_d = enriched["order_date"].min().date().isoformat()
        max_d = enriched["order_date"].max().date().isoformat()
        return (
            [{"label": c, "value": c} for c in cats],
            [{"label": r, "value": r} for r in regs],
            min_d,
            max_d,
            min_d,
            max_d,
        )

    @app.callback(
        Output("page-content", "children"),
        [
            Input("active-page-store", "data"),
            Input("date-range-filter", "start_date"),
            Input("date-range-filter", "end_date"),
            Input("category-filter", "value"),
            Input("region-filter", "value"),
            Input("product-search", "value"),
            Input("refresh-btn", "n_clicks"),
        ],
    )
    def render_active_page(
        active_page,
        start_date,
        end_date,
        categories,
        regions,
        search_text,
        _refresh_clicks,
    ):
        bundle = load_dashboard_bundle()
        if not bundle.get("ready"):
            return render_pipeline_not_ready()

        filtered = filter_enriched_orders(
            bundle["enriched_orders"],
            start_date=start_date,
            end_date=end_date,
            categories=categories,
            regions=regions,
            search_text=search_text,
        )

        page = active_page or "nav-overview"
        if page == "nav-overview":
            return build_overview_page(filtered)
        if page == "nav-sales":
            return build_sales_page(filtered)
        if page == "nav-products":
            return build_products_page(filtered, bundle)
        if page == "nav-customers":
            return build_customers_page(filtered, bundle)
        if page == "nav-regional":
            return build_regional_page(filtered)
        if page == "nav-inventory":
            return build_inventory_page(bundle)
        if page == "nav-quality":
            return build_data_quality_page(bundle)
        if page == "nav-monitoring":
            return build_monitoring_page(bundle)
        return build_overview_page(filtered)

    @app.callback(
        Output("download-filtered-csv", "data"),
        Input("export-csv-btn", "n_clicks"),
        [
            State("date-range-filter", "start_date"),
            State("date-range-filter", "end_date"),
            State("category-filter", "value"),
            State("region-filter", "value"),
            State("product-search", "value"),
        ],
        prevent_initial_call=True,
    )
    def export_filtered_csv(_n_clicks, start_date, end_date, categories, regions, search_text):
        bundle = load_dashboard_bundle()
        if not bundle.get("ready"):
            return dash.no_update
        filtered = filter_enriched_orders(
            bundle["enriched_orders"],
            start_date=start_date,
            end_date=end_date,
            categories=categories,
            regions=regions,
            search_text=search_text,
        )
        return dcc.send_data_frame(filtered.to_csv, "filtered_ecommerce_analytics.csv", index=False)
