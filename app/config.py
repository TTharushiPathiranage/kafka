"""All settings, read from environment variables with sensible defaults.

Every service (producers, processor, dashboard) imports from here, so one .env
file controls the whole pipeline.
"""
import os
from pathlib import Path


def _list(name: str, default: str) -> list[str]:
    raw = os.getenv(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


# Kafka connection
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME")  # only for cloud Kafka
KAFKA_SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD")

# Topics
RAW_TOPIC = os.getenv("RAW_TOPIC", "chester_raw")            # producers write here
ENRICHED_TOPIC = os.getenv("ENRICHED_TOPIC", "chester_enriched")  # processor writes here
STATS_TOPIC = os.getenv("STATS_TOPIC", "stream_stats")        # producer heartbeats
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "chester-processor")  # processor's consumer group
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))

# What counts as "about Chester Bennington"
# TRACK_TERMS: a post matches if it contains any of these phrases.
TRACK_TERMS = _list("TRACK_TERMS", "chester bennington,chesterbennington,chester benington")
# CONTEXT_PAIRS: a post also matches if it contains BOTH words of a pair.
# This catches posts like "Chester's voice on that Linkin Park record..."
CONTEXT_PAIRS = [
    tuple(part.strip() for part in pair.split("+"))
    for pair in _list("CONTEXT_PAIRS", "chester+linkin park,chester+linkinpark")
    if "+" in pair
]

# Bluesky
BLUESKY_LANGS = set(_list("BLUESKY_LANGS", "en"))  # empty string = keep every language
JETSTREAM_HOSTS = _list(
    "JETSTREAM_HOSTS",
    "jetstream2.us-east.bsky.network,jetstream1.us-east.bsky.network,"
    "jetstream1.us-west.bsky.network,jetstream2.us-west.bsky.network",
)
# On restart, resume from the saved position if it is newer than this many minutes.
BLUESKY_RESUME_MAX_MINUTES = int(os.getenv("BLUESKY_RESUME_MAX_MINUTES", "60"))

# News
NEWS_QUERY = os.getenv("NEWS_QUERY", '"Chester Bennington"')
TOPIC_LABEL = os.getenv("TOPIC_LABEL", "Chester Bennington")  # shown in the dashboard title
# Optional background image for the dashboard (path relative to the repo root). Empty = none.
DASHBOARD_BACKGROUND = os.getenv("DASHBOARD_BACKGROUND", "")
NEWS_POLL_SECONDS = int(os.getenv("NEWS_POLL_SECONDS", str(15 * 60)))
NEWS_BACKFILL_DAYS = int(os.getenv("NEWS_BACKFILL_DAYS", "7"))  # first run looks back this far

# Storage shared by the processor (writer) and dashboard (reader)
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
DB_PATH = DATA_DIR / "chester.db"

HTTP_HEADERS = {"User-Agent": "kafka-live-posts/1.0 (learning project)"}
