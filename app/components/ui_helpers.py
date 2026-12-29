"""Shared styling and formatting helpers for CareBridge Streamlit Control Center."""

from __future__ import annotations

import streamlit as st

COLORS = {
    "teal": "#0d9488",
    "blue": "#0284c7",
    "navy": "#0f172a",
    "slate": "#475569",
    "emerald": "#059669",
    "amber": "#d97706",
    "coral": "#e11d48",
    "violet": "#7c3aed",
    "bg_card": "#ffffff",
}


def inject_theme() -> None:
    st.markdown(
        """
        <style>
        .stApp { background-color: #f8fafc; }
        section[data-testid="stSidebar"] { background-color: #0f172a; }
        section[data-testid="stSidebar"] * { color: #e2e8f0 !important; }
        section[data-testid="stSidebar"] .stSelectbox label,
        section[data-testid="stSidebar"] .stMultiSelect label { color: #94a3b8 !important; font-size: 0.82rem; }
        section[data-testid="stSidebar"] div[data-baseweb="select"] > div {
            background-color: #1e293b !important;
            border-color: #334155 !important;
        }
        .cb-hero {
            background: linear-gradient(120deg, #0f172a 0%, #0369a1 60%, #0d9488 100%);
            padding: 1.25rem 1.6rem;
            border-radius: 14px;
            color: #ffffff;
            margin-bottom: 1.1rem;
            box-shadow: 0 6px 20px rgba(15, 23, 42, 0.12);
        }
        .cb-hero h1 { margin: 0; font-size: 1.55rem; font-weight: 700; letter-spacing: 0.01em; color: #ffffff; }
        .cb-hero p { margin: 0.35rem 0 0 0; font-size: 0.9rem; color: #e0f2fe; }
        .cb-kpi {
            background: #ffffff;
            border: 1px solid #e2e8f0;
            border-left: 4px solid #0d9488;
            border-radius: 12px;
            padding: 0.9rem 1rem;
            box-shadow: 0 1px 4px rgba(15, 23, 42, 0.04);
            margin-bottom: 0.65rem;
        }
        .cb-kpi.blue { border-left-color: #0284c7; }
        .cb-kpi.emerald { border-left-color: #059669; }
        .cb-kpi.amber { border-left-color: #d97706; }
        .cb-kpi.coral { border-left-color: #e11d48; }
        .cb-kpi .label { font-size: 0.74rem; text-transform: uppercase; letter-spacing: 0.05em; color: #64748b; font-weight: 600; }
        .cb-kpi .value { font-size: 1.45rem; font-weight: 700; color: #0f172a; margin-top: 0.18rem; }
        .cb-kpi .sub { font-size: 0.75rem; color: #64748b; margin-top: 0.12rem; }
        .cb-badge-sim {
            display: inline-block;
            background: #fef3c7;
            color: #92400e;
            border: 1px solid #f59e0b;
            padding: 0.18rem 0.6rem;
            border-radius: 999px;
            font-size: 0.72rem;
            font-weight: 600;
        }
        .cb-badge-pass {
            display: inline-block;
            background: #dcfce7;
            color: #166534;
            border: 1px solid #22c55e;
            padding: 0.18rem 0.6rem;
            border-radius: 999px;
            font-size: 0.72rem;
            font-weight: 600;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def kpi_card(label: str, value: str, sub: str = "", accent: str = "teal") -> None:
    cls = f"cb-kpi {accent}" if accent != "teal" else "cb-kpi"
    st.markdown(
        f'<div class="{cls}"><div class="label">{label}</div>'
        f'<div class="value">{value}</div>'
        f'<div class="sub">{sub}</div></div>',
        unsafe_allow_html=True,
    )


def fmt_currency(val: float) -> str:
    if abs(val) >= 1e7:
        return f"₹{val/1e7:.2f} Cr"
    if abs(val) >= 1e5:
        return f"₹{val/1e5:.2f} L"
    return f"₹{val:,.2f}"
