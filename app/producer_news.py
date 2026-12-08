"""Producer 2: news articles about the tracked topic -> Kafka.

Polls the free GDELT news API every NEWS_POLL_SECONDS, falling back to the free
Google News RSS feed when GDELT is rate limited. Neither needs an API key.
The first run looks back NEWS_BACKFILL_DAYS days so the dashboard is not empty.
Duplicate articles are fine: the processor drops anything it has already stored.

Run:  python -m app.producer_news
"""
import logging
import time
import xml.etree.ElementTree as ET

import requests

from app import config
from app.kafka_utils import ensure_topics, make_producer, setup_logging

log = logging.getLogger("producer.news")
GDELT_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
GOOGLE_NEWS_RSS = "https://news.google.com/rss/search"


def fetch_gdelt(timespan: str, retries: int = 3) -> list[dict]:
    params = {
        "query": f"{config.NEWS_QUERY} sourcelang:english",
        "mode": "artlist",
        "format": "json",
        "maxrecords": 100,
        "sort": "datedesc",
        "timespan": timespan,
    }
    wait = 10
    for attempt in range(1, retries + 1):
        r = requests.get(GDELT_URL, params=params, headers=config.HTTP_HEADERS, timeout=30)
        if r.status_code == 429 and attempt < retries:
            log.info("GDELT busy (429), retrying in %ss", wait)
            time.sleep(wait)
            wait *= 2
            continue
        r.raise_for_status()
        try:
            articles = r.json().get("articles", [])
        except ValueError:  # GDELT answers in plain text when there are no results
            articles = []
        return [{
            "source": "gdelt",
            "id": a["url"],
            "text": a.get("title", ""),
            "created_at": a.get("seendate"),
            "domain": a.get("domain"),
            "url": a["url"],
        } for a in articles if a.get("url")]
    return []


def fetch_google_news(when: str) -> list[dict]:
    params = {"q": f"{config.NEWS_QUERY} when:{when}", "hl": "en-US", "gl": "US", "ceid": "US:en"}
    r = requests.get(GOOGLE_NEWS_RSS, params=params, headers=config.HTTP_HEADERS, timeout=30)
    r.raise_for_status()
    records = []
    for item in ET.fromstring(r.content).iter("item"):
        link = item.findtext("link")
        if not link:
            continue
        src = item.find("source")
        records.append({
            "source": "googlenews",
            "id": link,
            "text": item.findtext("title", ""),
            "created_at": item.findtext("pubDate"),
            "domain": src.text if src is not None else None,
            "url": link,
        })
    return records


def fetch_news(first_run: bool) -> list[dict]:
    days = config.NEWS_BACKFILL_DAYS
    try:
        return fetch_gdelt(f"{days}d" if first_run else "2h")
    except requests.RequestException as e:
        log.info("GDELT unavailable (%s), using Google News", e.__class__.__name__)
    try:
        return fetch_google_news(f"{days}d" if first_run else "1h")
    except (requests.RequestException, ET.ParseError) as e:
        log.warning("Google News failed: %s", e)
        return []


def run() -> None:
    setup_logging()
    ensure_topics(config.RAW_TOPIC, config.STATS_TOPIC)
    producer = make_producer()
    seen: set[str] = set()
    sent, first = 0, True
    try:
        while True:
            records = fetch_news(first)
            first = False
            new = [r for r in records if r["id"] not in seen]
            for rec in reversed(new):  # oldest first
                seen.add(rec["id"])
                producer.send(config.RAW_TOPIC, key=rec["id"], value=rec)
                sent += 1
            producer.send(config.STATS_TOPIC, key="news", value={
                "source": "news", "scanned": len(records), "matched": sent, "ts": time.time()})
            producer.flush()
            log.info("%d new articles (%d total). Next check in %d min",
                     len(new), sent, config.NEWS_POLL_SECONDS // 60)
            time.sleep(config.NEWS_POLL_SECONDS)
    except KeyboardInterrupt:
        log.info("Stopped by user")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    run()
