"""Dash + Plotly + Dash Bootstrap Components BI Application."""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running directly via `python dashboard/app.py` from repository root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import dash
import dash_bootstrap_components as dbc
from dash import dcc, html

from dashboard.callbacks.handlers import register_callbacks

NAV_ITEMS = [
    ("nav-overview", "Overview"),
    ("nav-sales", "Sales Analytics"),
    ("nav-products", "Product Analytics"),
    ("nav-customers", "Customer Analytics"),
    ("nav-regional", "Regional Analytics"),
    ("nav-inventory", "Inventory Intelligence"),
    ("nav-quality", "Data Quality"),
    ("nav-monitoring", "Pipeline Monitoring"),
]


def create_app() -> dash.Dash:
    """Create and configure the Dash application."""
    app = dash.Dash(
        __name__,
        external_stylesheets=[dbc.themes.BOOTSTRAP],
        title="E-Commerce PySpark BI Dashboard",
        suppress_callback_exceptions=True,
    )

    sidebar = html.Div(
        [
            html.Div("PySpark E-Commerce BI", className="sidebar-brand"),
            html.Div("HCL Capstone Analytics Platform", className="sidebar-subtitle"),
            html.Hr(style={"borderColor": "rgba(148, 163, 184, 0.25)"}),
            dbc.Nav(
                [
                    dbc.NavLink(
                        label,
                        id=nav_id,
                        href="#",
                        active=(nav_id == "nav-overview"),
                        n_clicks=0,
                    )
                    for nav_id, label in NAV_ITEMS
                ],
                vertical=True,
                pills=True,
            ),
        ],
        className="sidebar",
    )

    filter_bar = html.Div(
        [
            dbc.Row(
                [
                    dbc.Col(
                        [
                            html.Label("Order Date Range", className="form-label fw-semibold small text-muted"),
                            dcc.DatePickerRange(
                                id="date-range-filter",
                                display_format="YYYY-MM-DD",
                                className="w-100",
                            ),
                        ],
                        xs=12, md=3, className="mb-2 mb-md-0",
                    ),
                    dbc.Col(
                        [
                            html.Label("Category", className="form-label fw-semibold small text-muted"),
                            dcc.Dropdown(
                                id="category-filter",
                                multi=True,
                                placeholder="All Categories",
                            ),
                        ],
                        xs=12, md=3, className="mb-2 mb-md-0",
                    ),
                    dbc.Col(
                        [
                            html.Label("Region", className="form-label fw-semibold small text-muted"),
                            dcc.Dropdown(
                                id="region-filter",
                                multi=True,
                                placeholder="All Regions",
                            ),
                        ],
                        xs=12, md=2, className="mb-2 mb-md-0",
                    ),
                    dbc.Col(
                        [
                            html.Label("Search Products", className="form-label fw-semibold small text-muted"),
                            dbc.Input(
                                id="product-search",
                                type="text",
                                placeholder="Name or PROD-ID...",
                                debounce=True,
                            ),
                        ],
                        xs=12, md=2, className="mb-2 mb-md-0",
                    ),
                    dbc.Col(
                        [
                            html.Label("Actions", className="form-label fw-semibold small text-muted d-block"),
                            dbc.ButtonGroup([
                                dbc.Button("Refresh", id="refresh-btn", color="primary", size="sm", n_clicks=0),
                                dbc.Button("Export CSV", id="export-csv-btn", color="success", size="sm", n_clicks=0),
                            ], className="w-100"),
                        ],
                        xs=12, md=2,
                    ),
                ],
                align="end",
            )
        ],
        className="filter-bar",
    )

    content = html.Div(
        [
            dcc.Store(id="active-page-store", data="nav-overview"),
            dcc.Download(id="download-filtered-csv"),
            html.Div(
                [
                    html.H3("E-Commerce Data Analytics Dashboard", className="fw-bold mb-1"),
                    html.P(
                        "Powered by Apache Spark 3.5, Spark SQL, Window Functions & Plotly Dash",
                        className="text-muted mb-3",
                    ),
                ]
            ),
            filter_bar,
            dcc.Loading(html.Div(id="page-content"), type="dot"),
        ],
        className="main-content",
    )

    app.layout = html.Div([sidebar, content])
    register_callbacks(app)
    return app


app = create_app()
server = app.server

if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=8050)
