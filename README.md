# Chester Bennington live posts: an end-to-end Kafka pipeline

Streams real-time Bluesky posts and news articles about Chester Bennington through Apache Kafka, enriches them with sentiment, stores them, and shows them on a live dashboard. Everything is free: no API keys or accounts needed.

```
Bluesky Jetstream ---> producer-bluesky --\
  (every new post)                         \
                                            >--> Kafka topic: chester_raw --> processor --> SQLite --> dashboard
GDELT / Google News --> producer-news -----/                                   |                 (Streamlit)
  (every 15 min)                                                               +--> Kafka topic: chester_enriched
```

| Component | What it does |
|---|---|
| `app/producer_bluesky.py` | Reads the Bluesky firehose (Jetstream websocket), keeps posts that mention Chester Bennington, sends them to `chester_raw`. Sends a heartbeat to `stream_stats` every 30s. Saves its position, so a restart resumes without missing posts. |
| `app/producer_news.py` | Polls GDELT news every 15 min, falls back to Google News RSS when GDELT is rate limited. Backfills the last 7 days on first run. |
| `app/processor.py` | Consumer group `chester-processor`. Normalizes timestamps, scores sentiment (VADER), tags matched terms, drops duplicates, writes to SQLite and republishes to `chester_enriched`. Commits Kafka offsets only after the database write (at-least-once delivery). |
| `app/dashboard.py` | Streamlit page that refreshes every 5 seconds: post counts, posts over time by source, sentiment, top publishers and a live feed with links. |
| Kafka UI | Browse topics, partitions, messages and consumer lag. |

## Run it (Docker, recommended)

Needs Docker Desktop running.

```bash
docker compose up -d --build
```

Then open:

* Dashboard: http://localhost:8501
* Kafka UI: http://localhost:8080

Watch the pipeline work:

```bash
docker compose logs -f producer-bluesky processor
```

Stop everything with `docker compose down`. Your data is kept in Docker volumes. To wipe it, use `docker compose down -v`.

## What to expect

Chester Bennington is a specific topic, so Bluesky matches arrive in bursts rather than every second. Expect more around anniversaries (March 20, his birthday; July 20) and Linkin Park news. The "Bluesky posts scanned" tile shows the stream is live even when nothing matches: it counts every Bluesky post checked.

News articles are backfilled on the first run, so the dashboard has data within a minute. Pick "Last 7 days" in the time window to see them.

## Change what is tracked

Copy `.env.example` to `.env` and edit, then `docker compose up -d` to apply.

* `TRACK_TERMS`: a post matches if it contains any of these phrases (any case, `#hashtag` form included).
* `CONTEXT_PAIRS`: a post also matches if it contains both words of a pair, for example `chester+linkin park`. This catches posts that say "Chester" without the surname, while ignoring Chester the city.
* `NEWS_QUERY`: the news search.

For example, to follow all of Linkin Park: `TRACK_TERMS=linkin park,linkinpark,chester bennington`.

## Run without Docker for the apps

Kafka still needs to run (`docker compose up -d kafka`). Then in separate terminals:

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  (macOS/Linux: source .venv/bin/activate)
pip install -r requirements.txt

python -m app.producer_bluesky
python -m app.producer_news
python -m app.processor
streamlit run app/dashboard.py
```

They connect to `localhost:9092` and store data in `./data/`.

## Tests

```bash
pytest -q
```

Tests cover the matching rules, the Bluesky event parsing, timestamp formats from all three sources and sentiment scoring. They do not need Kafka or the internet.

## Notebook

`kafka_streaming.ipynb` is the original single-file prototype (works in Google Colab). It now tracks Chester Bennington too and writes to the same `chester_raw` topic, so with Kafka reachable its output also flows through the processor and onto the dashboard.

## Data notes

Only public posts are collected. Each record keeps the post text, link and the author's Bluesky DID (an account ID, not a name). Data stays on your machine.
