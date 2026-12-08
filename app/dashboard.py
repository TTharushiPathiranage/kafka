"""Live dashboard for the posts the pipeline has collected.

Run:  streamlit run app/dashboard.py
"""
import base64
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so `app` imports work
from app import config, storage  # noqa: E402

st.set_page_config(page_title=f"{config.TOPIC_LABEL} live posts", page_icon="🎙️", layout="wide")

SOURCE_NAMES = {"bluesky": "Bluesky", "gdelt": "News (GDELT)", "googlenews": "News (Google)"}
# Fixed categorical order: each source always keeps the same color.
SOURCE_COLORS = alt.Scale(domain=list(SOURCE_NAMES.values()),
                          range=["#2a78d6", "#eb6834", "#1baf7a"])
SENTIMENT_ORDER = ["positive", "neutral", "negative"]
SENTIMENT_COLORS = alt.Scale(domain=SENTIMENT_ORDER, range=["#2a78d6", "#a3a29c", "#e34948"])

WINDOWS = {  # label -> (lookback, chart bucket)
    "Last hour": (timedelta(hours=1), "5min"),
    "Last 6 hours": (timedelta(hours=6), "15min"),
    "Last 24 hours": (timedelta(hours=24), "1h"),
    "Last 7 days": (timedelta(days=7), "6h"),
    "Everything": (None, "1D"),
}


@st.cache_resource
def db():
    return storage.connect()


def load(since: datetime | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    conn = db()
    q = "SELECT * FROM posts"
    params: tuple = ()
    if since is not None:
        q += " WHERE created_at >= ?"
        params = (since.isoformat(timespec="seconds"),)
    posts = pd.read_sql_query(q + " ORDER BY created_at DESC", conn, params=params)
    stats = pd.read_sql_query("SELECT * FROM stream_stats", conn)
    if not posts.empty:
        posts["created_at"] = pd.to_datetime(posts["created_at"], utc=True, format="ISO8601")
        posts["Source"] = posts["source"].map(SOURCE_NAMES).fillna(posts["source"])
    return posts, stats


def apply_background(path: str) -> None:
    """Show an image behind the whole page, darkened so text and charts stay readable."""
    file = Path(path)
    if not path or not file.is_file():
        return
    mime = "image/png" if file.suffix.lower() == ".png" else "image/jpeg"
    data = base64.b64encode(file.read_bytes()).decode()
    st.markdown(f"""
<style>
.stApp {{
    background: linear-gradient(rgba(5, 8, 5, 0.45), rgba(5, 8, 5, 0.60)),
                url("data:{mime};base64,{data}") center / cover fixed no-repeat;
}}
[data-testid="stHeader"] {{ background: transparent; }}
</style>""", unsafe_allow_html=True)


def ago(seconds: float) -> str:
    if seconds < 60:
        return f"{int(seconds)}s ago"
    if seconds < 3600:
        return f"{int(seconds // 60)} min ago"
    if seconds < 86400:
        return f"{seconds / 3600:.1f} h ago"
    return f"{seconds / 86400:.1f} days ago"


# Header and filters (outside the auto-refreshing part, so they keep their state)
apply_background(config.DASHBOARD_BACKGROUND)
st.title(f"{config.TOPIC_LABEL}: live posts")
st.caption("Real-time Bluesky posts and news articles, streamed through Kafka. "
           f"Tracking: {', '.join(config.TRACK_TERMS)}")

f1, f2 = st.columns([1, 2])
window_label = f1.selectbox("Time window", list(WINDOWS), index=2)
sources = f2.multiselect("Sources", list(SOURCE_NAMES.values()), default=list(SOURCE_NAMES.values()))


@st.fragment(run_every="5s")
def live_view():
    lookback, bucket = WINDOWS[window_label]
    now = datetime.now(timezone.utc)
    posts, stats = load(now - lookback if lookback else None)
    if not posts.empty:
        posts = posts[posts["Source"].isin(sources)]

    # KPI row
    k = st.columns(5)
    k[0].metric("Posts in window", f"{len(posts):,}")
    k[1].metric("Bluesky posts", f"{(posts['source'] == 'bluesky').sum():,}" if not posts.empty else "0")
    k[2].metric("News articles", f"{(posts['source'] != 'bluesky').sum():,}" if not posts.empty else "0")
    k[3].metric("Average sentiment", f"{posts['sentiment'].mean():+.2f}" if not posts.empty else "n/a",
                help="VADER compound score: -1 very negative, 0 neutral, +1 very positive")
    bsky = stats[stats["source"] == "bluesky"]
    if not bsky.empty:
        row = bsky.iloc[0]
        k[4].metric("Bluesky posts scanned", f"{int(row['scanned']):,}",
                    help=f"Producer heartbeat {ago(time.time() - row['updated_at'])}. "
                         "Every new Bluesky post is checked, only matching ones are kept.")
    else:
        k[4].metric("Bluesky posts scanned", "waiting")

    if posts.empty:
        st.info("No posts in this window yet. Bluesky matches arrive in real time as people post; "
                "news articles are backfilled on the first run. Try a longer time window.")
        return

    # Posts over time, stacked by source
    timeline = (posts.groupby(["Source", pd.Grouper(key="created_at", freq=bucket)]).size()
                .rename("Posts").reset_index())
    chart = (alt.Chart(timeline).mark_bar(stroke="white", strokeWidth=1).encode(
        x=alt.X("created_at:T", title=None),
        y=alt.Y("Posts:Q", title="Posts", stack="zero"),
        color=alt.Color("Source:N", scale=SOURCE_COLORS, legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("created_at:T", title="From", format="%b %d %H:%M"),
                 "Source:N", "Posts:Q"],
    ).properties(height=260, title=f"Posts over time ({bucket} buckets, UTC)"))
    st.altair_chart(chart, width="stretch")

    c1, c2 = st.columns(2)
    sent = (posts["sentiment_label"].value_counts().reindex(SENTIMENT_ORDER, fill_value=0)
            .rename_axis("Sentiment").reset_index(name="Posts"))
    c1.altair_chart(alt.Chart(sent).mark_bar(cornerRadiusEnd=4, height=22).encode(
        y=alt.Y("Sentiment:N", sort=SENTIMENT_ORDER, title=None),
        x=alt.X("Posts:Q", title="Posts"),
        color=alt.Color("Sentiment:N", scale=SENTIMENT_COLORS, legend=None),
        tooltip=["Sentiment:N", "Posts:Q"],
    ).properties(height=160, title="Sentiment"), width="stretch")

    news = posts[posts["source"] != "bluesky"]
    if not news.empty:
        top = news["domain"].fillna("unknown").value_counts().head(8).rename_axis("Publisher") \
            .reset_index(name="Articles")
        c2.altair_chart(alt.Chart(top).mark_bar(cornerRadiusEnd=4, height=16, color="#eb6834").encode(
            y=alt.Y("Publisher:N", sort="-x", title=None),
            x=alt.X("Articles:Q", title="Articles"),
            tooltip=["Publisher:N", "Articles:Q"],
        ).properties(height=220, title="Top news publishers"), width="stretch")
    else:
        c2.caption("No news articles in this window.")

    # Latest posts feed
    st.subheader("Latest posts")
    feed = posts.head(200)[["created_at", "Source", "sentiment_label", "sentiment", "text", "url"]]
    st.dataframe(
        feed, hide_index=True, width="stretch", height=420,
        column_config={
            "created_at": st.column_config.DatetimeColumn("Posted (UTC)", format="MMM D, HH:mm"),
            "sentiment_label": "Sentiment",
            "sentiment": st.column_config.NumberColumn("Score", format="%+.2f"),
            "text": st.column_config.TextColumn("Text", width="large"),
            "url": st.column_config.LinkColumn("Link", display_text="open"),
        },
    )
    st.caption(f"Updated {datetime.now().strftime('%H:%M:%S')}, refreshes every 5 seconds.")


live_view()
