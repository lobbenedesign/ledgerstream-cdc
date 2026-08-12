"""Altair chart builders themed with ledgerstream_ui design tokens."""

import pandas as pd
import altair as alt

from .theme import Tokens


def _status_color_scale(t: Tokens) -> alt.Scale:
    return alt.Scale(
        domain=["PENDING", "PROCESSING", "SETTLED", "REVERSED", "FLAGGED"],
        range=[t.warning, t.info, t.success, t.brand, t.danger],
    )


def _base_config(chart: alt.Chart, t: Tokens) -> alt.Chart:
    return (
        chart.configure_axis(
            labelColor=t.text_muted, titleColor=t.text_muted, gridColor=t.border,
            domainColor=t.border, tickColor=t.border, labelFontSize=11, titleFontSize=11,
        )
        .configure_view(strokeWidth=0)
        .configure_legend(labelColor=t.text_muted, titleColor=t.text_muted, labelFontSize=11)
        .properties(background="transparent")
    )


def amount_by_status_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4, height=22)
        .encode(
            x=alt.X("total_amount:Q", title="Importo totale"),
            y=alt.Y("status:N", title=None, sort="-x"),
            color=alt.Color("status:N", scale=_status_color_scale(t), legend=None),
            tooltip=[
                alt.Tooltip("status:N", title="Stato"),
                alt.Tooltip("total_entries:Q", title="Movimenti"),
                alt.Tooltip("total_amount:Q", title="Importo", format=",.2f"),
                alt.Tooltip("avg_entry_amount:Q", title="Importo medio", format=",.2f"),
            ],
        )
        .properties(height=32 * max(len(df), 1))
    )
    return _base_config(chart, t)


def status_donut_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    chart = (
        alt.Chart(df)
        .mark_arc(innerRadius=55, outerRadius=90)
        .encode(
            theta=alt.Theta("total_entries:Q"),
            color=alt.Color("status:N", scale=_status_color_scale(t), legend=alt.Legend(title=None, orient="bottom")),
            tooltip=[
                alt.Tooltip("status:N", title="Stato"),
                alt.Tooltip("total_entries:Q", title="Movimenti"),
            ],
        )
        .properties(height=220)
    )
    return _base_config(chart, t)


def throughput_area_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    """df must have columns: bucket (datetime-like) and events (int)."""
    chart = (
        alt.Chart(df)
        .mark_area(
            line={"color": t.brand, "strokeWidth": 2},
            color=alt.Gradient(
                gradient="linear",
                stops=[alt.GradientStop(color=t.brand, offset=0), alt.GradientStop(color="transparent", offset=1)],
                x1=1, x2=1, y1=1, y2=0,
            ),
            opacity=0.35,
        )
        .encode(
            x=alt.X("bucket:T", title=None),
            y=alt.Y("events:Q", title="Eventi / bucket"),
            tooltip=[alt.Tooltip("bucket:T", title="Orario"), alt.Tooltip("events:Q", title="Eventi")],
        )
        .properties(height=180)
    )
    return _base_config(chart, t)


def latency_percentiles_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    """df must have columns: percentile (p50/p95/p99) and latency_ms."""
    order = ["p50", "p95", "p99"]
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X("percentile:N", title=None, sort=order),
            y=alt.Y("latency_ms:Q", title="Latenza ingestion (ms)"),
            color=alt.Color(
                "percentile:N",
                scale=alt.Scale(domain=order, range=[t.success, t.warning, t.danger]),
                legend=None,
            ),
            tooltip=[
                alt.Tooltip("percentile:N", title="Percentile"),
                alt.Tooltip("latency_ms:Q", title="Latenza (ms)", format=",.1f"),
            ],
        )
        .properties(height=160)
    )
    return _base_config(chart, t)


def op_breakdown_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    """df must have columns: op (I/U/D) and count."""
    op_colors = alt.Scale(domain=["I", "U", "D"], range=[t.success, t.info, t.danger])
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X("count:Q", title="Eventi"),
            y=alt.Y("op:N", title=None, sort="-x"),
            color=alt.Color("op:N", scale=op_colors, legend=None),
            tooltip=[alt.Tooltip("op:N", title="Operazione"), alt.Tooltip("count:Q", title="Eventi")],
        )
        .properties(height=100)
    )
    return _base_config(chart, t)


def dlq_error_chart(df: pd.DataFrame, t: Tokens) -> alt.Chart:
    """df must have columns: error_code and count."""
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4, color=t.danger)
        .encode(
            x=alt.X("count:Q", title="Occorrenze"),
            y=alt.Y("error_code:N", title=None, sort="-x"),
            tooltip=[alt.Tooltip("error_code:N", title="Codice errore"), alt.Tooltip("count:Q", title="Occorrenze")],
        )
        .properties(height=28 * max(len(df), 1) + 20)
    )
    return _base_config(chart, t)
