"""Reusable presentation components built on top of ledgerstream_ui.theme tokens."""

from contextlib import contextmanager
from typing import Optional
import html
import streamlit as st

from .theme import Tokens
from .brand import APP_NAME, APP_MARK, TAGLINE, CREDIT_LINE, VERSION

TONE_CLASS = {
    "success": "tide-badge-success",
    "warning": "tide-badge-warning",
    "danger": "tide-badge-danger",
    "info": "tide-badge-info",
    "neutral": "tide-badge-neutral",
}


def badge_html(text: str, tone: str = "neutral", dot: bool = True) -> str:
    cls = TONE_CLASS.get(tone, "tide-badge-neutral")
    dot_html = '<span class="tide-badge-dot" style="background:currentColor;"></span>' if dot else ""
    return f'<span class="tide-badge {cls}">{dot_html}{html.escape(str(text))}</span>'

def badge(text: str, tone: str = "neutral", dot: bool = True) -> None:
    st.markdown(badge_html(text, tone, dot), unsafe_allow_html=True)


def health_pill(is_healthy: bool, healthy_label: str = "HEALTHY", unhealthy_label: str = "ATTENTION") -> None:
    if is_healthy:
        badge(healthy_label, "success")
    else:
        badge(unhealthy_label, "warning")


def topbar(t: Tokens, mode_label: str) -> None:
    st.markdown(
        f"""
        <div class="tide-topbar">
            <div class="tide-brand">
                <div class="tide-brand-mark">{APP_MARK}</div>
                <div>
                    <div class="tide-brand-name">{APP_NAME}</div>
                    <div class="tide-brand-sub">{TAGLINE}</div>
                </div>
            </div>
            <div>{badge_html(mode_label, "info", dot=False)}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def sidebar_footer(t: Tokens) -> None:
    st.markdown(
        f"""
        <div style="margin-top: 18px; padding-top: 12px; border-top: 1px solid {t.border};
                    font-size: 0.72rem; color: {t.text_faint}; line-height: 1.5;">
            <div style="font-weight:700; color:{t.text_muted};">{APP_NAME} v{VERSION}</div>
            <div>{CREDIT_LINE}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def section_header(title: str, subtitle: Optional[str] = None, icon: str = "") -> None:
    prefix = f"{icon}&nbsp;&nbsp;" if icon else ""
    sub_html = f'<p class="tide-card-sub">{html.escape(subtitle)}</p>' if subtitle else ""
    st.markdown(
        f"""
        <div class="tide-card">
            <p class="tide-card-title">{prefix}{html.escape(title)}</p>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def kpi_card(label: str, value: str, caption: str = "", tone: Optional[str] = None) -> None:
    color_style = ""
    if tone == "success":
        color_style = "color: var(--tide-success, #34D399);"
    elif tone == "warning":
        color_style = "color: var(--tide-warning, #FBBF24);"
    elif tone == "danger":
        color_style = "color: var(--tide-danger, #F87171);"
    st.markdown(
        f"""
        <div class="tide-kpi">
            <div class="tide-kpi-label">{html.escape(label)}</div>
            <div class="tide-kpi-val" style="{color_style}">{html.escape(str(value))}</div>
            {f'<div class="tide-kpi-caption">{html.escape(caption)}</div>' if caption else ''}
        </div>
        """,
        unsafe_allow_html=True,
    )


@contextmanager
def card(title: Optional[str] = None, subtitle: Optional[str] = None):
    """
    A bordered content group that can safely contain *real* Streamlit widgets
    (charts, dataframes, buttons) — unlike opening/closing a raw <div> across
    separate st.markdown() calls, which never actually nests anything because
    each call is parsed as its own isolated HTML fragment.
    """
    with st.container(border=True):
        if title:
            st.markdown(f'<p class="tide-card-title">{html.escape(title)}</p>', unsafe_allow_html=True)
        if subtitle:
            st.markdown(f'<p class="tide-card-sub">{html.escape(subtitle)}</p>', unsafe_allow_html=True)
        yield


def empty_state(icon: str, title: str, subtitle: str = "") -> None:
    st.markdown(
        f"""
        <div class="tide-card" style="text-align:center; padding: 40px 20px;">
            <div style="font-size:2rem; margin-bottom:8px;">{icon}</div>
            <div style="font-weight:700; font-size:1rem;">{html.escape(title)}</div>
            <div style="font-size:0.85rem; opacity:0.7; margin-top:4px;">{html.escape(subtitle)}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def simulated_note(text: str = "Connettore dimostrativo: la chiamata è simulata lato UI, nessuna rete esterna viene contattata.") -> None:
    st.caption(f"🧪 {text}")
