"""All dashboard reads come from MongoDB."""
import os
import pandas as pd
import streamlit as st
from pymongo import MongoClient


@st.cache_resource
def database():
    return MongoClient(os.getenv("MONGODB_URI", "mongodb://localhost:27017"),
                       serverSelectionTimeoutMS=3000).heatwatch


def latest():
    db = database()
    run = db.live_runs.find_one(sort=[("started_ms", -1)])
    if not run:
        return None, pd.DataFrame()
    rows = db.live_daily.find({"run_id": run["_id"]}, {"_id": 0, "run_id": 0})
    return run, pd.DataFrame(list(rows)).rename(columns={"estimate": "addresses"})


@st.cache_data(ttl=60)
def accuracy_data():
    rows = database().hll_accuracy.find({}, {"_id": 0})
    return pd.DataFrame(list(rows)).rename(columns={"estimate": "addresses"})


def benchmark_result():
    return database().benchmark_results.find_one({"_id": "heat_history.csv"})
