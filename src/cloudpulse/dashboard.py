"""FinOps review surface. Only talks to the Compose API."""

import json

import altair as alt
import httpx
import pandas as pd
import streamlit as st

st.set_page_config(page_title="CloudPulse · FinOps", layout="wide")
st.markdown(
    """<style>
.block-container{max-width:1344px;padding-top:2.75rem;padding-bottom:2rem}
h1,h2,h3{letter-spacing:-.025em} [data-testid="stMetricValue"]{font-variant-numeric:tabular-nums}
[data-testid="stMetricLabel"]{color:#465f5b} [data-testid="stMetricValue"]{font-size:1.875rem}
</style>""",
    unsafe_allow_html=True,
)
st.title("CloudPulse")
COLORS = [
    "#047666",
    "#3c6492",
    "#b06629",
    "#875887",
    "#799d43",
    "#994639",
    "#6c7481",
    "#008aa0",
    "#5e6f37",
    "#77684d",
    "#993977",
    "#a45b52",
    "#315f64",
]


def usd(v):
    return f"${v:,.2f}"


def costs(report):
    summary = report["summary"]
    st.caption(f"Simulated cloud portfolio · Usage through {summary['as_of']} UTC · USD")
    a, b, c, d = st.columns(4)
    a.metric("Month to date", usd(summary["mtd"]))
    b.metric("Daily burn · last 7 days", usd(summary["burn"]))
    c.metric("Month-end forecast", usd(summary["forecast"]))
    d.metric("Monthly budget", usd(summary["budget"]))
    ratio = summary["forecast"] / summary["budget"]
    st.progress(
        min(1.0, ratio),
        text=f"{ratio:.1%} of budget forecast · {usd(abs(summary['budget'] - summary['forecast']))} "
        + ("remaining" if ratio <= 1 else "over budget"),
    )
    trend, breakdown = st.columns([2, 1], gap="large")
    with trend:
        st.subheader("Daily spend")
        option = (
            st.segmented_control(
                "Group by",
                ["Team", "Service", "Pricing", "Provider"],
                default="Team",
                selection_mode="single",
                label_visibility="collapsed",
            )
            or "Team"
        )
        field = option.lower()
        daily = pd.DataFrame(report["daily"])
        frame = daily.groupby(["day", field], as_index=False).spend.sum()
        chart = (
            alt.Chart(frame)
            .mark_bar()
            .encode(
                x=alt.X("day:T", title=None, axis=alt.Axis(format="%d %b", tickCount=7)),
                y=alt.Y("spend:Q", stack="zero", title=None, axis=alt.Axis(format="$,.0f")),
                color=alt.Color(
                    field + ":N",
                    title=None,
                    scale=alt.Scale(range=COLORS),
                    legend=alt.Legend(orient="bottom", columns=4),
                ),
                tooltip=[
                    alt.Tooltip("day:T", title="UTC", format="%d %b"),
                    field + ":N",
                    alt.Tooltip("spend:Q", format="$,.2f"),
                ],
            )
        )
        st.altair_chart(chart.properties(height=248), width="stretch")
    with breakdown:
        st.subheader("Spend by " + field)
        st.caption("Across all recorded days")
        top = frame.groupby(field).spend.sum().sort_values(ascending=False).reset_index()
        st.dataframe(
            top.rename(columns={field: option}),
            hide_index=True,
            width="stretch",
            height="auto" if len(top) < 7 else 296,
            column_config={"spend": st.column_config.NumberColumn("Cost", format="dollar")},
        )


def feed(report):
    incidents = report["incidents"]
    st.subheader("Incident timeline")
    if not incidents:
        st.info("No incidents in this release.")
        return
    frame = pd.DataFrame(incidents)[["resource_id", "kind", "window_start", "window_end"]]
    chart = (
        alt.Chart(frame)
        .mark_bar(size=12, cornerRadius=2, color="#ad5626")
        .encode(
            x=alt.X("window_start:T", title=None, axis=alt.Axis(format="%d %b")),
            x2="window_end:T",
            y=alt.Y("resource_id:N", title=None),
            tooltip=["kind", "resource_id", "window_start", "window_end"],
        )
    )
    st.altair_chart(chart.properties(height=152), width="stretch")
    a, b = st.columns([1, 2], gap="large")
    with a:
        labels = [f"{r['resource_id']} · {r['kind'].replace('_', ' ')}" for r in incidents]
        chosen = st.radio("Review an incident", labels)
        row = incidents[labels.index(chosen)]
        st.metric("Potential monthly savings", usd(row["monthly_savings_usd"]))
        st.caption("Scenario estimate · No changes applied")
    with b:
        st.subheader(row["service"] + " · " + row["team"])
        st.caption(
            row["window_start"][:16].replace("T", " ")
            + " – "
            + row["window_end"][:16].replace("T", " ")
            + " UTC"
        )
        st.write(row["root_cause"])
        st.write(row["review"])
        patch, slack = st.tabs(["Kubernetes patch", "Slack Block Kit"])
        with patch:
            st.code(row["kubernetes_diff"], language="diff", height=256)
            st.download_button(
                "Download patch",
                row["kubernetes_diff"],
                row["incident_id"] + ".patch",
                "text/plain",
            )
        with slack:
            body = json.dumps(row["slack"], indent=2, ensure_ascii=False)
            st.code(body, language="json", height=256)
            st.download_button(
                "Download alert", body, row["incident_id"] + ".json", "application/json"
            )


def quality(report):
    frame = pd.DataFrame(report["quality"])
    a, b, c, d = st.columns(4)
    for col, label, key in [
        (a, "Broker messages", "received"),
        (b, "In quarantine", "rejected"),
        (c, "Duplicate deliveries", "duplicates"),
        (d, "Unique charges ≥24h late", "late"),
    ]:
        col.metric(label, f"{frame[key].sum():,}")
    rate = 1 - frame.rejected.sum() / frame.received.sum()
    st.write(
        f"Schema acceptance {rate:.2%} · 99.9% target " + ("met" if rate >= 0.999 else "missed")
    )
    st.subheader("Quarantine by reason")
    st.dataframe(report["rejections"], hide_index=True, width="stretch")
    st.subheader("Daily delivery performance")
    frame["arrival_day"] = frame.arrival_day.str[:10]
    st.dataframe(frame.drop(columns="dq_key"), hide_index=True, width="stretch")
    st.caption(f"{report['dbt_tests']} dbt tests passed · Published {report['generated_at']}")


@st.fragment(run_every="30s")
def overview():
    try:
        response = httpx.get("http://api:8000/v1/report", timeout=5, trust_env=False)
        if response.status_code == 503:
            st.info(
                "Waiting for a complete run. Use make seed and make run in the project directory."
            )
            return
        response.raise_for_status()
        data = response.json()
    except (httpx.HTTPError, ValueError):
        st.error("The local API is unavailable. Retrying in 30 seconds.")
        return
    costs(data)
    triage, dq = st.tabs([f"Incidents ({len(data['incidents'])})", "Data quality & DLQ"])
    with triage:
        feed(data)
    with dq:
        quality(data)


overview()
