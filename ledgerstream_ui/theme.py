"""
Design tokens and CSS injection for LedgerStream CDC.

Visual language deliberately mirrors real data-platform control planes
(Confluent Control Center, Grafana, Databricks) rather than a generic
"portfolio" look: dense KPI strips, 1px borders instead of drop shadows,
monospace for technical values, and a small semantic color vocabulary
(healthy / warning / critical / info) reused everywhere instead of one-off
colors per screen.
"""

from dataclasses import dataclass
import streamlit as st


@dataclass(frozen=True)
class Tokens:
    mode: str
    bg: str
    bg_elevated: str
    surface: str
    surface_hover: str
    border: str
    border_strong: str
    text: str
    text_muted: str
    text_faint: str
    brand: str
    brand_soft: str
    success: str
    success_soft: str
    warning: str
    warning_soft: str
    danger: str
    danger_soft: str
    info: str
    info_soft: str


DARK = Tokens(
    mode="dark",
    bg="#0B0F17",
    bg_elevated="#0F1522",
    surface="#131A28",
    surface_hover="#171F30",
    border="#232C3D",
    border_strong="#334059",
    text="#E7ECF5",
    text_muted="#9AA7BD",
    text_faint="#5E6B82",
    brand="#22D3EE",
    brand_soft="rgba(34, 211, 238, 0.12)",
    success="#34D399",
    success_soft="rgba(52, 211, 153, 0.12)",
    warning="#FBBF24",
    warning_soft="rgba(251, 191, 36, 0.12)",
    danger="#F87171",
    danger_soft="rgba(248, 113, 113, 0.12)",
    info="#818CF8",
    info_soft="rgba(129, 140, 248, 0.12)",
)

LIGHT = Tokens(
    mode="light",
    bg="#F5F7FA",
    bg_elevated="#FFFFFF",
    surface="#FFFFFF",
    surface_hover="#F0F3F8",
    border="#E2E8F0",
    border_strong="#CBD5E1",
    text="#0F172A",
    text_muted="#475569",
    text_faint="#94A3B8",
    brand="#0891B2",
    brand_soft="rgba(8, 145, 178, 0.08)",
    success="#059669",
    success_soft="rgba(5, 150, 105, 0.09)",
    warning="#D97706",
    warning_soft="rgba(217, 119, 6, 0.09)",
    danger="#DC2626",
    danger_soft="rgba(220, 38, 38, 0.09)",
    info="#4F46E5",
    info_soft="rgba(79, 70, 229, 0.08)",
)


def get_tokens(dark: bool) -> Tokens:
    return DARK if dark else LIGHT


def inject_css(t: Tokens) -> None:
    st.markdown(
        f"""
        <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap');

        html, body, [class*="css"] {{
            font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
        }}

        .stApp {{ background-color: {t.bg} !important; color: {t.text} !important; }}

        [data-testid="stHeader"] {{ background: transparent; }}

        section[data-testid="stSidebar"] {{
            background-color: {t.bg_elevated} !important;
            border-right: 1px solid {t.border} !important;
        }}
        section[data-testid="stSidebar"] * {{ color: {t.text} !important; }}
        section[data-testid="stSidebar"] hr {{ border-color: {t.border}; }}

        h1, h2, h3, h4, h5, p, span, label, div {{ color: {t.text}; }}

        /* ---- Top bar ---- */
        .tide-topbar {{
            display: flex; justify-content: space-between; align-items: center;
            padding: 14px 20px; margin-bottom: 20px;
            background: {t.bg_elevated}; border: 1px solid {t.border}; border-radius: 10px;
        }}
        .tide-brand {{ display: flex; align-items: center; gap: 12px; }}
        .tide-brand-mark {{
            width: 34px; height: 34px; border-radius: 8px;
            background: linear-gradient(135deg, {t.brand}, {t.info});
            display: flex; align-items: center; justify-content: center;
            font-weight: 800; color: #05141A; font-size: 1.05rem;
        }}
        .tide-brand-name {{ font-weight: 800; font-size: 1.15rem; letter-spacing: -0.01em; color: {t.text}; }}
        .tide-brand-sub {{ font-size: 0.78rem; color: {t.text_muted}; font-weight: 500; }}

        /* ---- Generic surface card ---- */
        .tide-card {{
            background: {t.surface}; border: 1px solid {t.border}; border-radius: 10px;
            padding: 20px 22px; margin-bottom: 16px;
        }}

        /* ---- Native bordered containers (st.container(border=True)) used as cards ---- */
        div[data-testid="stVerticalBlockBorderWrapper"] {{
            background: {t.surface} !important; border: 1px solid {t.border} !important;
            border-radius: 10px !important; margin-bottom: 16px;
        }}
        div[data-testid="stVerticalBlockBorderWrapper"] > div {{ gap: 0.5rem; }}
        .tide-card-title {{ font-size: 1.0rem; font-weight: 700; color: {t.text}; margin: 0 0 4px 0; }}
        .tide-card-sub {{ font-size: 0.85rem; color: {t.text_muted}; margin: 0 0 14px 0; }}

        /* ---- KPI card ---- */
        .tide-kpi {{
            background: {t.surface}; border: 1px solid {t.border}; border-radius: 10px;
            padding: 16px 18px; height: 100%;
        }}
        .tide-kpi-label {{
            font-size: 0.72rem; font-weight: 700; text-transform: uppercase;
            letter-spacing: 0.06em; color: {t.text_muted}; margin-bottom: 8px;
        }}
        .tide-kpi-val {{
            font-family: 'JetBrains Mono', monospace; font-size: 1.7rem; font-weight: 700;
            color: {t.text}; line-height: 1.1;
        }}
        .tide-kpi-caption {{ font-size: 0.76rem; color: {t.text_faint}; margin-top: 6px; }}

        /* ---- Badges / pills ---- */
        .tide-badge {{
            display: inline-flex; align-items: center; gap: 5px;
            padding: 3px 10px; border-radius: 999px; font-size: 0.72rem; font-weight: 700;
            letter-spacing: 0.02em; border: 1px solid transparent;
        }}
        .tide-badge-dot {{ width: 6px; height: 6px; border-radius: 50%; }}
        .tide-badge-success {{ background: {t.success_soft}; color: {t.success}; border-color: {t.success}33; }}
        .tide-badge-warning {{ background: {t.warning_soft}; color: {t.warning}; border-color: {t.warning}33; }}
        .tide-badge-danger  {{ background: {t.danger_soft};  color: {t.danger};  border-color: {t.danger}33; }}
        .tide-badge-info    {{ background: {t.info_soft};    color: {t.info};    border-color: {t.info}33; }}
        .tide-badge-neutral {{ background: {t.border}; color: {t.text_muted}; }}

        .tide-mono {{ font-family: 'JetBrains Mono', monospace; }}

        /* ---- Nav rail (sidebar radio disguised as nav list) ---- */
        section[data-testid="stSidebar"] div[role="radiogroup"] {{ gap: 2px; }}
        section[data-testid="stSidebar"] div[role="radiogroup"] label {{
            padding: 8px 10px !important; border-radius: 8px !important; width: 100%;
        }}
        section[data-testid="stSidebar"] div[role="radiogroup"] label:hover {{
            background: {t.surface_hover} !important;
        }}

        /* ---- Buttons ---- */
        .stButton > button {{
            background: {t.surface} !important; color: {t.text} !important;
            border: 1px solid {t.border_strong} !important; border-radius: 8px !important;
            font-weight: 600 !important; padding: 8px 16px !important;
            transition: all 0.15s ease !important;
        }}
        .stButton > button:hover {{
            border-color: {t.brand} !important; color: {t.brand} !important;
        }}
        .stButton > button[kind="primary"] {{
            background: {t.brand} !important; color: #05141A !important; border-color: {t.brand} !important;
        }}
        .stButton > button[kind="primary"]:hover {{ filter: brightness(1.08); color: #05141A !important; }}

        /* ---- Inputs ---- */
        div[data-baseweb="input"] > div, div[data-baseweb="select"] > div,
        div[data-baseweb="base-input"], textarea {{
            background: {t.bg_elevated} !important; border: 1px solid {t.border} !important;
            border-radius: 8px !important; color: {t.text} !important;
        }}

        /* ---- DataFrame / tables ---- */
        [data-testid="stDataFrame"] {{ border: 1px solid {t.border}; border-radius: 10px; overflow: hidden; }}

        /* ---- Tabs (secondary nav within a page) ---- */
        button[data-baseweb="tab"] {{
            color: {t.text_muted} !important; font-weight: 600 !important; border-radius: 0 !important;
        }}
        button[aria-selected="true"] {{
            color: {t.brand} !important; border-bottom: 2px solid {t.brand} !important;
        }}
        div[data-baseweb="tab-highlight"] {{ background-color: {t.brand} !important; }}
        div[data-baseweb="tab-border"] {{ background-color: {t.border} !important; }}

        /* ---- Expander ---- */
        [data-testid="stExpander"] {{
            background: {t.surface}; border: 1px solid {t.border} !important; border-radius: 10px;
        }}

        /* ---- Code blocks ---- */
        .stCodeBlock, pre {{ border: 1px solid {t.border} !important; border-radius: 8px !important; }}

        /* ---- Divider ---- */
        hr {{ border-color: {t.border} !important; }}

        .tide-section-gap {{ height: 6px; }}
        </style>
        """,
        unsafe_allow_html=True,
    )
