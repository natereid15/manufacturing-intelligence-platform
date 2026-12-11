"""Executive, operations, maintenance, quality, and inventory Streamlit views."""

from __future__ import annotations

import logging
import os
from datetime import UTC, date, datetime
from importlib.util import find_spec
from typing import Any

import pandas as pd
import psycopg
import streamlit as st
from confluent_kafka import KafkaException

from factoryiq.contracts import EventSource
from factoryiq.dashboard.data import fetch_dashboard_rows
from factoryiq.dashboard.operations import (
    KafkaTopicUnavailableError,
    combine_live_machine_state,
    read_recent_kafka_events,
)

LOGGER = logging.getLogger("factoryiq.dashboard")
PAGES = ("Executive", "Operations", "Maintenance", "Quality", "Inventory", "AI Assistant")


@st.cache_data(ttl=30, show_spinner=False)
def _query(filename: str) -> list[dict[str, Any]]:
    return fetch_dashboard_rows(filename)


def _frame(rows: list[dict[str, Any]], numeric_columns: tuple[str, ...] = ()) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    for column in numeric_columns:
        if column in frame:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def _format_percent(value: Any) -> str:
    return "—" if value is None else f"{float(value):.1%}"


def _format_number(value: Any, suffix: str = "") -> str:
    return "—" if value is None else f"{float(value):,.2f}{suffix}"


def _render_executive() -> None:
    st.header("Executive overview")
    st.caption("Seven-day production, quality, cost, and unplanned downtime.")
    rows = _query("executive_summary.sql")
    if not rows or rows[0]["units_produced"] == 0:
        st.info("No production has been loaded for the last seven days.")
        return

    summary = rows[0]
    metrics = st.columns(4)
    metrics[0].metric("OEE", _format_percent(summary["oee"]))
    metrics[1].metric("Units produced", f"{int(summary['units_produced']):,}")
    metrics[2].metric("Defect rate", _format_percent(summary["defect_rate"]))
    metrics[3].metric(
        "Cost / good unit",
        _format_number(summary["cost_per_good_unit"]),
    )
    st.metric(
        "Unplanned downtime",
        _format_number(summary["unplanned_downtime_hours"], " h"),
    )

    performance = _query("executive_line_performance.sql")
    if performance:
        frame = _frame(performance, ("oee", "units_produced", "cost_per_good_unit"))
        st.subheader("OEE by line")
        st.line_chart(frame, x="calendar_date", y="oee", color="line_name")
        st.dataframe(frame, use_container_width=True, hide_index=True)


def _render_operations_view() -> None:
    st.header("Live operations")
    st.caption(
        "Refreshes every 30 seconds from the recent Kafka topic tails. "
        "The event timestamps show each machine's data freshness."
    )
    machine_events = read_recent_kafka_events(EventSource.MACHINE_EVENT)
    sensor_events = read_recent_kafka_events(EventSource.SENSOR)
    states = combine_live_machine_state(machine_events, sensor_events)
    if not states:
        st.info("No live machine or sensor events were found. Start the producers and Spark stack.")
        return

    overview = _query("machine_overview.sql")
    metadata = {row["machine_id"]: row for row in overview}
    now = datetime.now(UTC)
    for state in states:
        machine = metadata.get(state["machine_id"], {})
        state["machine_name"] = machine.get("machine_name", state["machine_id"])
        state["line_name"] = machine.get("line_name", state["line_id"])
        state["risk_score"] = machine.get("risk_score")
        for field in ("machine_event_time", "sensor_event_time"):
            timestamp = state[field]
            state[f"{field}_age_minutes"] = (
                round(max(0.0, (now - timestamp).total_seconds() / 60), 1)
                if timestamp is not None
                else None
            )

    frame = _frame(
        states,
        (
            "temperature_c",
            "vibration_mm_s",
            "pressure_bar",
            "rpm",
            "power_kw",
            "risk_score",
            "machine_event_time_age_minutes",
            "sensor_event_time_age_minutes",
        ),
    )
    st.dataframe(
        frame[
            [
                "line_name",
                "machine_name",
                "status",
                "machine_event_time",
                "machine_event_time_age_minutes",
                "temperature_c",
                "vibration_mm_s",
                "pressure_bar",
                "rpm",
                "power_kw",
                "sensor_event_time",
                "sensor_event_time_age_minutes",
                "risk_score",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )


@st.fragment(run_every=30)
def _render_operations() -> None:
    _render_operations_view()


def _render_maintenance() -> None:
    st.header("Maintenance and failure risk")
    st.caption("Thirty-day reliability indicators and latest model scores.")
    rows = _query("maintenance_overview.sql")
    if not rows:
        st.info("No machines are available in the warehouse dimensions.")
        return

    frame = _frame(
        rows,
        (
            "failures_30d",
            "unplanned_downtime_hours_30d",
            "mtbf_hours",
            "mttr_hours",
            "risk_score",
        ),
    )
    scored = frame["risk_score"].dropna()
    if not scored.empty:
        st.metric("Machines with risk scores", f"{len(scored):,}")
        st.metric("Highest current risk", _format_percent(scored.max()))
    else:
        st.info("No model scores are available yet. Train and run the ML scoring command.")
    st.dataframe(frame, use_container_width=True, hide_index=True)
    if not scored.empty:
        st.subheader("Latest failure-risk score by machine")
        st.bar_chart(frame.dropna(subset=["risk_score"]), x="machine_id", y="risk_score")


def _render_quality() -> None:
    st.header("Quality trends")
    st.caption("Daily defect rates by product over the last 30 days.")
    rows = _query("quality_trend.sql")
    if not rows:
        st.info("No quality inspections have been loaded for the last 30 days.")
        return

    frame = _frame(rows, ("defects", "units_inspected", "defect_rate"))
    st.line_chart(frame, x="calendar_date", y="defect_rate", color="product_id")
    st.dataframe(frame, use_container_width=True, hide_index=True)


def _render_inventory() -> None:
    st.header("Inventory and stockout risk")
    st.caption("Latest available snapshot per item compared with its reorder level.")
    rows = _query("inventory_status.sql")
    if not rows:
        st.info("No inventory snapshots have been loaded.")
        return

    frame = _frame(rows, ("quantity", "reorder_level", "unit_cost", "inventory_value"))
    reorder_count = int((frame["stockout_risk"] == "reorder").sum())
    watch_count = int((frame["stockout_risk"] == "watch").sum())
    metrics = st.columns(2)
    metrics[0].metric("Items at/below reorder", f"{reorder_count:,}")
    metrics[1].metric("Items on watch", f"{watch_count:,}")
    st.bar_chart(frame, x="item_id", y=["quantity", "reorder_level"])
    st.dataframe(frame, use_container_width=True, hide_index=True)


def _render_assistant_chart(rows: list[dict[str, Any]]) -> None:
    if len(rows) < 2:
        return
    frame = pd.DataFrame(rows)
    date_columns = [
        column
        for column in frame
        if any(isinstance(value, (date, datetime)) for value in frame[column].dropna())
    ]
    numeric_columns = []
    for column in frame:
        if column in date_columns:
            continue
        converted = pd.to_numeric(frame[column], errors="coerce")
        if converted.notna().all() and not column.endswith("_key"):
            frame[column] = converted
            numeric_columns.append(column)
    if not numeric_columns:
        return

    if date_columns:
        x_column = date_columns[0]
        frame = frame.sort_values(x_column)
        st.line_chart(frame, x=x_column, y=numeric_columns[0])
        return

    categorical_columns = [
        column
        for column in frame
        if column not in numeric_columns and frame[column].nunique() <= 50
    ]
    if categorical_columns:
        st.bar_chart(frame, x=categorical_columns[0], y=numeric_columns[0])


def _render_assistant() -> None:
    st.header("AI analytics assistant")
    st.caption(
        "Ask a manufacturing question. Proposed SQL is restricted to approved warehouse "
        "tables and columns, validated, row-limited, and executed read-only."
    )
    if not find_spec("anthropic") or not find_spec("sqlglot"):
        st.info('Install the optional assistant dependencies with `pip install -e ".[assistant]"`.')
        return

    question = st.text_area(
        "Question",
        placeholder="Which line had the most unplanned downtime in the last seven days?",
        key="factoryiq_assistant_question",
    )
    if not st.button("Ask FactoryIQ", type="primary"):
        return
    if not os.environ.get("ANTHROPIC_API_KEY", "").strip():
        st.error("Set ANTHROPIC_API_KEY in your environment to use the assistant.")
        return
    if not question.strip():
        st.error("Enter a question before submitting.")
        return

    from anthropic import APIError

    from factoryiq.assistant.service import answer_question

    try:
        with st.spinner("Querying the approved warehouse schema..."):
            result = answer_question(question)
    except (APIError, psycopg.Error, TypeError, ValueError, RuntimeError) as error:
        LOGGER.exception("Analytics assistant request failed")
        st.error(f"Could not answer the question: {error}")
        return

    st.markdown(result["summary"])
    if result["anomalies"]:
        st.warning("Potential statistical outliers in the returned rows:")
        st.dataframe(pd.DataFrame(result["anomalies"]), use_container_width=True, hide_index=True)
    if result["rows"]:
        st.subheader("Query results")
        rows_frame = pd.DataFrame(result["rows"])
        st.dataframe(rows_frame, use_container_width=True, hide_index=True)
        _render_assistant_chart(result["rows"])
    with st.expander("Validated SQL and query rationale"):
        st.caption(result["explanation"])
        st.code(result["sql"], language="sql")


def main() -> None:
    st.set_page_config(page_title="FactoryIQ", layout="wide")
    st.title("FactoryIQ")
    st.caption("Real-time manufacturing intelligence")
    page = st.sidebar.radio("Dashboard", PAGES)

    try:
        if page == "Executive":
            _render_executive()
        elif page == "Operations":
            _render_operations()
        elif page == "Maintenance":
            _render_maintenance()
        elif page == "Quality":
            _render_quality()
        elif page == "Inventory":
            _render_inventory()
        else:
            _render_assistant()
    except psycopg.OperationalError:
        LOGGER.exception("Dashboard could not connect to PostgreSQL")
        st.error("PostgreSQL is unavailable. Start the local Compose services and reload.")
    except (KafkaException, KafkaTopicUnavailableError):
        LOGGER.exception("Dashboard could not read live Kafka events")
        st.error("Kafka live data is unavailable. Check the broker and source topics.")


if __name__ == "__main__":
    main()
