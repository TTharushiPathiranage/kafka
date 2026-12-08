"""SQLite storage. The processor writes, the dashboard reads (WAL mode allows both at once)."""
import json
import sqlite3

from app import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS posts (
    id              TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    text            TEXT,
    url             TEXT,
    author          TEXT,
    domain          TEXT,
    langs           TEXT,
    matched_terms   TEXT,
    sentiment       REAL,
    sentiment_label TEXT,
    created_at      TEXT,      -- when it was posted/published (UTC ISO 8601)
    ingested_at     TEXT       -- when our pipeline stored it (UTC ISO 8601)
);
CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at);
CREATE TABLE IF NOT EXISTS stream_stats (
    source     TEXT PRIMARY KEY,
    scanned    INTEGER,
    matched    INTEGER,
    updated_at REAL
);
"""


def connect() -> sqlite3.Connection:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(config.DB_PATH, timeout=10, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    return conn


def insert_post(conn: sqlite3.Connection, p: dict) -> bool:
    """Insert one enriched post. Returns False if it was already stored (duplicate)."""
    cur = conn.execute(
        """INSERT OR IGNORE INTO posts
           (id, source, text, url, author, domain, langs, matched_terms,
            sentiment, sentiment_label, created_at, ingested_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (p["id"], p["source"], p.get("text"), p.get("url"), p.get("author"), p.get("domain"),
         json.dumps(p.get("langs") or []), json.dumps(p.get("matched_terms") or []),
         p.get("sentiment"), p.get("sentiment_label"), p.get("created_at"), p.get("ingested_at")),
    )
    return cur.rowcount == 1


def upsert_stats(conn: sqlite3.Connection, s: dict) -> None:
    conn.execute(
        """INSERT INTO stream_stats (source, scanned, matched, updated_at) VALUES (?,?,?,?)
           ON CONFLICT(source) DO UPDATE SET scanned=excluded.scanned,
               matched=excluded.matched, updated_at=excluded.updated_at""",
        (s["source"], s.get("scanned"), s.get("matched"), s.get("ts")),
    )
