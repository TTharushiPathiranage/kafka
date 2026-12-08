"""Unit tests for the parts that do not need Kafka or the internet.  Run: pytest -q"""
from datetime import datetime, timedelta, timezone

from app.matcher import Matcher
from app.processor import enrich, parse_time
from app.producer_bluesky import to_record

m = Matcher(terms=["chester bennington", "chesterbennington"],
            pairs=[("chester", "linkin park"), ("chester", "linkinpark")])


def test_matches_full_name_any_case_and_spacing():
    assert m.matches("RIP Chester Bennington, still miss you")
    assert m.matches("CHESTER  BENNINGTON forever")
    assert m.matches("#ChesterBennington day")


def test_matches_chester_with_linkin_park_context():
    assert m.matches("Chester's scream on that Linkin Park track")
    assert m.matches("chester was the heart of #LinkinPark")


def test_ignores_unrelated_chesters_and_bennington_alone():
    assert not m.matches("Visiting Chester zoo this weekend")
    assert not m.matches("Bennington College open day")
    assert not m.matches("Linkin Park new album is out")
    assert not m.matches("manchester bennington")  # no word boundary


def jetstream_event(text, langs=("en",), op="create"):
    return {"did": "did:plc:abc", "kind": "commit", "time_us": 1,
            "commit": {"operation": op, "collection": "app.bsky.feed.post", "rkey": "3k",
                       "record": {"text": text, "langs": list(langs),
                                  "createdAt": "2026-11-26T10:00:00.000Z"}}}


def test_bluesky_record_built_for_matching_english_post():
    rec = to_record(jetstream_event("Chester Bennington's voice"), m)
    assert rec["source"] == "bluesky"
    assert rec["id"] == "did:plc:abc/3k"
    assert rec["url"] == "https://bsky.app/profile/did:plc:abc/post/3k"


def test_bluesky_skips_non_matching_deletes_and_other_languages():
    assert to_record(jetstream_event("hello world"), m) is None
    assert to_record(jetstream_event("Chester Bennington", op="delete"), m) is None
    assert to_record(jetstream_event("Chester Bennington", langs=("pt",)), m) is None


def test_parse_time_handles_every_source_format():
    expected = datetime(2026, 11, 26, 10, 15, tzinfo=timezone.utc)
    assert parse_time("2026-11-26T10:15:00.000Z") == expected          # Bluesky
    assert parse_time("20261126T101500Z") == expected                  # GDELT
    assert parse_time("Thu, 26 Nov 2026 10:15:00 GMT") == expected     # Google News
    assert parse_time("not a date") is None


def test_enrich_scores_sentiment_and_clamps_future_times():
    now = datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc)
    future = (now + timedelta(days=3)).isoformat()
    out = enrich({"id": "x", "source": "bluesky", "created_at": future,
                  "text": "I love Chester Bennington, what an amazing voice"}, now=now)
    assert out["created_at"] == now.isoformat(timespec="seconds")
    assert out["sentiment_label"] == "positive"
    sad = enrich({"id": "y", "source": "gdelt", "created_at": "20261126T101500Z",
                  "text": "Fans mourn tragic loss of Chester Bennington"}, now=now)
    assert sad["sentiment_label"] == "negative"
