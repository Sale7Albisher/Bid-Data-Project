import streamlit as st

BLUE, GOLD = "#2899D5", "#E99838"


def metrics(*items):
    for column, (label, value) in zip(st.columns(len(items)), items):
        column.metric(label, value)


def table(frame, name):
    st.dataframe(frame, hide_index=True, use_container_width=True)
    st.download_button("Download table as CSV", frame.to_csv(index=False).encode(),
                       file_name=name + ".csv", mime="text/csv")


def progress(run, frame):
    count = int(frame.reports.sum()) if not frame.empty else 0
    target = run["target"]
    state = {"starting": "Starting", "streaming": "Streaming",
             "draining": "Processing remaining reports", "completed": "Replay complete",
             "failed": "Replay interrupted"}[run["status"]]
    metrics(("Kafka messages sent", f"{run['sent']:,}"),
            ("Reports processed", f"{count:,}"), ("Expected reports", f"{target:,}"))
    st.progress(min(count / target, 1.0), text=f"{state} · {count / target:.1%}")
    if run["status"] == "failed":
        st.error("Processing stopped. Results are incomplete.")
    elif frame.empty:
        st.info("Waiting for the first reports.")
