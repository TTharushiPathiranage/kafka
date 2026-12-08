"""Producer 1: real-time Bluesky posts about the tracked topic -> Kafka.

Bluesky Jetstream is a free public websocket that sends every new Bluesky post.
We keep the matching ones and send them to RAW_TOPIC. Every 30 seconds we also
send a heartbeat to STATS_TOPIC so the dashboard can show the stream is alive
even when nobody is posting about the topic.

Run:  python -m app.producer_bluesky
"""
import json
import logging
import time

import websocket  # from websocket-client

from app import config
from app.kafka_utils import ensure_topics, make_producer, setup_logging
from app.matcher import Matcher

log = logging.getLogger("producer.bluesky")
CURSOR_FILE = config.DATA_DIR / "bluesky_cursor.txt"
HEARTBEAT_SECONDS = 30


def to_record(evt: dict, matcher: Matcher) -> dict | None:
    """Turn a Jetstream event into a clean record, or None if it is not a matching new post."""
    if evt.get("kind") != "commit":
        return None
    commit = evt.get("commit", {})
    if commit.get("operation") != "create" or commit.get("collection") != "app.bsky.feed.post":
        return None
    post = commit.get("record", {})
    text = post.get("text", "")
    if not matcher.matches(text):
        return None
    langs = post.get("langs") or []
    if config.BLUESKY_LANGS and not config.BLUESKY_LANGS.intersection(langs):
        return None
    did, rkey = evt["did"], commit["rkey"]
    return {
        "source": "bluesky",
        "id": f"{did}/{rkey}",
        "text": text,
        "created_at": post.get("createdAt"),
        "langs": langs,
        "author": did,
        "url": f"https://bsky.app/profile/{did}/post/{rkey}",
    }


def load_cursor() -> int | None:
    """Resume where we stopped, if that was recent enough for Jetstream to replay."""
    try:
        cursor = int(CURSOR_FILE.read_text().strip())
    except (OSError, ValueError):
        return None
    age_minutes = (time.time() * 1e6 - cursor) / 60e6
    if age_minutes > config.BLUESKY_RESUME_MAX_MINUTES:
        log.info("Saved position is %.0f min old, starting from live instead", age_minutes)
        return None
    log.info("Resuming from saved position (%.1f min ago)", age_minutes)
    return cursor


def save_cursor(cursor: int) -> None:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    CURSOR_FILE.write_text(str(cursor))


def run() -> None:
    setup_logging()
    ensure_topics(config.RAW_TOPIC, config.STATS_TOPIC)
    producer = make_producer()
    matcher = Matcher()
    scanned = matched = 0
    host_index = 0
    cursor = load_cursor()
    last_beat = 0.0

    log.info("Tracking terms %s and pairs %s", config.TRACK_TERMS, config.CONTEXT_PAIRS)
    try:
        while True:
            host = config.JETSTREAM_HOSTS[host_index % len(config.JETSTREAM_HOSTS)]
            url = f"wss://{host}/subscribe?wantedCollections=app.bsky.feed.post"
            if cursor:
                url += f"&cursor={cursor}"
            ws = None
            try:
                log.info("Connecting to %s", host)
                ws = websocket.create_connection(url, timeout=30)
                log.info("Connected, listening for matching posts")
                while True:
                    evt = json.loads(ws.recv())
                    scanned += 1
                    cursor = evt.get("time_us", cursor)
                    rec = to_record(evt, matcher)
                    if rec:
                        producer.send(config.RAW_TOPIC, key=rec["id"], value=rec)
                        matched += 1
                        log.info("MATCH %s", rec["text"][:120].replace("\n", " "))
                    now = time.time()
                    if now - last_beat >= HEARTBEAT_SECONDS:
                        producer.send(config.STATS_TOPIC, key="bluesky", value={
                            "source": "bluesky", "scanned": scanned, "matched": matched, "ts": now})
                        producer.flush()
                        if cursor:
                            save_cursor(cursor)
                        log.info("Scanned %s posts, %s matched", f"{scanned:,}", matched)
                        last_beat = now
            except (websocket.WebSocketException, ConnectionError, OSError, ValueError) as e:
                log.warning("Connection problem (%s), switching server in 5s", e)
                host_index += 1
                time.sleep(5)
            finally:
                if ws is not None:
                    ws.close()
    except KeyboardInterrupt:
        log.info("Stopped by user")
    finally:
        producer.flush()
        producer.close()
        if cursor:
            save_cursor(cursor)


if __name__ == "__main__":
    run()
