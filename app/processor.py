"""Stream processor: RAW_TOPIC -> enrich -> SQLite + ENRICHED_TOPIC.

For each raw record it:
  1. normalizes the timestamp to UTC ISO 8601 (each source uses a different format)
  2. scores sentiment with VADER (compound score from -1 to +1)
  3. tags which tracked terms matched
  4. stores it in SQLite, skipping duplicates
  5. publishes the enriched record to ENRICHED_TOPIC for any other consumer

Offsets are committed only after the database write, so if the processor
crashes, Kafka redelivers the unsaved messages (at-least-once). The SQLite
primary key makes redelivery harmless.

Run:  python -m app.processor
"""
import logging
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from app import config, storage
from app.kafka_utils import ensure_topics, make_consumer, make_producer, setup_logging
from app.matcher import Matcher

log = logging.getLogger("processor")
_vader = SentimentIntensityAnalyzer()
_matcher = Matcher()


def parse_time(value) -> datetime | None:
    if not value:
        return None
    value = str(value).strip()
    try:  # Bluesky: 2026-11-26T10:15:00.123Z
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        try:  # GDELT: 20261126T101500Z
            dt = datetime.strptime(value, "%Y%m%dT%H%M%SZ")
        except ValueError:
            try:  # Google News RSS: Wed, 26 Nov 2026 10:15:00 GMT
                dt = parsedate_to_datetime(value)
            except (TypeError, ValueError):
                return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def sentiment(text: str) -> tuple[float, str]:
    score = _vader.polarity_scores(text or "")["compound"]
    label = "positive" if score >= 0.05 else "negative" if score <= -0.05 else "neutral"
    return round(score, 4), label


def enrich(raw: dict, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    created = parse_time(raw.get("created_at"))
    # Post times are set by the poster's app and are sometimes wrong. Never trust the future.
    if created is None or created > now + timedelta(minutes=5):
        created = now
    score, label = sentiment(raw.get("text", ""))
    return {
        **raw,
        "created_at": created.isoformat(timespec="seconds"),
        "ingested_at": now.isoformat(timespec="seconds"),
        "sentiment": score,
        "sentiment_label": label,
        "matched_terms": _matcher.matched_terms(raw.get("text", "")),
    }


def run() -> None:
    setup_logging()
    ensure_topics(config.RAW_TOPIC, config.ENRICHED_TOPIC, config.STATS_TOPIC)
    conn = storage.connect()
    consumer = make_consumer(config.RAW_TOPIC, config.STATS_TOPIC, group_id=config.CONSUMER_GROUP)
    producer = make_producer()
    log.info("Processing %s -> %s and %s", config.RAW_TOPIC, config.DB_PATH, config.ENRICHED_TOPIC)
    stored = 0
    try:
        while True:
            batch = consumer.poll(timeout_ms=1000, max_records=500)
            if not batch:
                continue
            for tp, messages in batch.items():
                for msg in messages:
                    rec = msg.value
                    if tp.topic == config.STATS_TOPIC:
                        storage.upsert_stats(conn, rec)
                        continue
                    if not rec or not rec.get("id"):
                        log.warning("Skipping malformed message at offset %s", msg.offset)
                        continue
                    post = enrich(rec)
                    if storage.insert_post(conn, post):
                        producer.send(config.ENRICHED_TOPIC, key=post["id"], value=post)
                        stored += 1
                        log.info("[%s] %-8s %s", post["source"], post["sentiment_label"],
                                 post["text"][:100].replace("\n", " "))
            conn.commit()
            producer.flush()
            consumer.commit()  # only after the data is safely in SQLite
    except KeyboardInterrupt:
        log.info("Stopped by user. Stored %d new posts this run.", stored)
    finally:
        conn.commit()
        conn.close()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    run()
