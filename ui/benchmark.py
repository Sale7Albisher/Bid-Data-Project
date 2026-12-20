"""Display the same six measured rounds as the Scala benchmark."""
import altair as alt
import pandas as pd
import streamlit as st
from ui.common import BLUE, GOLD
from ui.database import benchmark_result


def comparison(frame, column, unit, title):
    st.markdown(f"**{title}**")
    values = frame[["method", column]].rename(columns={column: "value"})
    exact, approx = values.value.tolist()
    if exact > 0:
        delta = 100 * (approx / exact - 1)
        direction = "lower" if delta < 0 else "higher"
        st.write(f"HLL++ is {abs(delta):.2f}% {direction}" if abs(delta) >= 0.005
                 else "Both methods are equal to two decimal places.")
    values["label"] = values.value.map(lambda v: f"{v:,.2f} {unit}")
    order = ["Exact", "HLL++"]
    base = alt.Chart(values).encode(
        x=alt.X("value:Q", axis=None, scale=alt.Scale(domain=[0, max(values.value.max(), 0.01) * 1.65])),
        y=alt.Y("method:N", title=None, sort=order),
        tooltip=["method:N", "label:N"])
    bars = base.mark_bar(size=22).encode(color=alt.Color(
        "method:N", legend=None, scale=alt.Scale(domain=order, range=[BLUE, GOLD])))
    labels = base.mark_text(align="left", dx=5).encode(text="label:N")
    st.altair_chart((bars + labels).properties(height=90), use_container_width=True)


def render():
    st.subheader("Performance benchmark")
    result = benchmark_result()
    if not result:
        st.info("No full-year benchmark has been saved yet.")
        return
    samples = pd.DataFrame(result["samples"])
    samples["peak_mib"] = samples.peak_bytes / 1048576
    medians = samples.groupby("method")[["elapsed_ms", "peak_mib"]].median().loc[
        ["Exact", "HLL++"]].reset_index()
    st.caption(f"{result['reports']:,} reports · {result['zip_days']:,} ZIP-days · "
               f"6 measured rounds per method · {result['measured_at']:%Y-%m-%d %H:%M} UTC")
    left, right = st.columns(2)
    with left:
        comparison(medians, "elapsed_ms", "ms", "Median execution time")
    with right:
        comparison(medians, "peak_mib", "MiB", "Median peak task memory")
    st.caption("Memory measures the largest individual Spark task’s peak execution memory "
               "in each round. Total JVM memory is outside this measurement. Lower values are better.")
    with st.expander("View all benchmark rounds"):
        st.dataframe(samples[["round", "method", "elapsed_ms", "peak_mib"]].round(3),
                     hide_index=True)
