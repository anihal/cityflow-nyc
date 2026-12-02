"""Streamlit glue shared by every page: page setup and a cached query."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from cityflow.dashboard.db import query

CACHE_TTL_S = 300


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def cached_query(sql: str, params: tuple | None = None) -> pd.DataFrame:
    """``cityflow.dashboard.db.query`` with a 5-minute cache. Pass params as a tuple."""
    return query(sql, params)


def page(title: str, caption: str | None = None) -> None:
    """Set the page config and title. Call first on every page."""
    st.set_page_config(page_title=f"{title} · CityFlow NYC", layout="wide")
    st.title(title)
    if caption:
        st.caption(caption)


def require_rows(df: pd.DataFrame, what: str) -> bool:
    """Show a hint and return False when `df` is empty (table not loaded yet)."""
    if df.empty:
        st.info(f"No {what} in Postgres yet. Run the pipeline step that loads it, then reload.")
        return False
    return True
