"""CityFlow dashboard. Placeholder page: title and a PostgreSQL connection check."""

from __future__ import annotations

import psycopg
import streamlit as st

from cityflow.config import get_settings

st.set_page_config(page_title="CityFlow NYC", layout="wide")
st.title("CityFlow NYC")
st.caption("Real-time urban mobility analytics and demand prediction for New York City.")

try:
    with psycopg.connect(get_settings().postgres_dsn, connect_timeout=5) as conn:
        version = conn.execute("SELECT version()").fetchone()[0]
    st.success(f"PostgreSQL connected: {version}")
except psycopg.Error as exc:
    st.error(f"PostgreSQL connection failed: {exc}")
