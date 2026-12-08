# NVIDIA live posts: an end-to-end Kafka pipeline

Streams real-time Bluesky posts and news articles about NVIDIA through Apache Kafka, enriches them with sentiment, stores them, and shows them on a live dashboard. Everything is free: no API keys or accounts needed.

```
Bluesky Jetstream ---> producer-bluesky --\
  (every new post)                         \
                                            >--> Kafka topic: nvidia_raw --> processor --> SQLite --> dashboard
GDELT / Google News --> producer-news -----/                                  |                 (Streamlit)
  (every 15 min)                                                              +--> Kafka topic: nvidia_enriched
```

| Component | What it does |
|---|---|
| `app/producer_bluesky.py` | Reads the Bluesky firehose (Jetstream websocket), keeps posts that mention NVIDIA, sends them to `nvidia_raw`. Sends a heartbeat to `stream_stats` every 30s. Saves its position, so a restart resumes without missing posts. |
| `app/producer_news.py` | Polls GDELT news every 15 min, falls back to Google News RSS when GDELT is rate limited. Backfills the last 7 days on first run. |
| `app/processor.py` | Consumer group `nvidia-processor`. Normalizes timestamps, scores sentiment (VADER), tags matched terms, drops duplicates, writes to SQLite and republishes to `nvidia_enriched`. Commits Kafka offsets only after the database write (at-least-once delivery). |
| `app/dashboard.py` | Streamlit page with the NVIDIA background image that refreshes every 5 seconds: post counts, posts over time by source, sentiment, top publishers and a live feed with links. |
| Kafka UI | Browse topics, partitions, messages and consumer lag. |

## Set up the NVIDIA configuration

The code's built-in defaults still track Chester Bennington (the original topic). NVIDIA tracking comes from a `.env` file in the repo root, which every service reads. `.env` is not committed, so create it before the first run:

```bash
cp .env.example .env
```

Then set these values in `.env`:

```bash
TRACK_TERMS=nvidia,nvda,geforce,jensen huang
CONTEXT_PAIRS=
NEWS_QUERY=nvidia
TOPIC_LABEL=Nvidia
DASHBOARD_BACKGROUND=app/assets/nvidia_bg.jpg

RAW_TOPIC=nvidia_raw
ENRICHED_TOPIC=nvidia_enriched
CONSUMER_GROUP=nvidia-processor
```

Keep `CONTEXT_PAIRS=` in the file even though it is empty. If the line is missing, the Chester Bennington pairs from `app/config.py` come back.

## Run it (Docker, recommended)

Needs Docker Desktop running and the `.env` file above.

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

NVIDIA is a busy topic, so Bluesky matches arrive steadily through the day. Expect big spikes around quarterly earnings, GTC keynotes, GeForce launches and major AI chip news. The "Bluesky posts scanned" tile counts every Bluesky post checked, so it shows the stream is live even in quiet moments.

News articles are backfilled on the first run, so the dashboard has data within a minute. Pick "Last 7 days" in the time window to see them.

## Change what is tracked

Edit `.env`, then run `docker compose up -d` to apply.

* `TRACK_TERMS`: a post matches if it contains any of these phrases (any case, `#hashtag` form included). The default NVIDIA list catches the company name, its ticker (`nvda`), the GeForce brand and its CEO.
* `CONTEXT_PAIRS`: a post also matches if it contains both words of a pair, for example `blackwell+gpu`. Empty by default for NVIDIA.
* `NEWS_QUERY`: the news search.
* `TOPIC_LABEL`: the name shown in the dashboard title.
* `DASHBOARD_BACKGROUND`: the dashboard background image. Leave it empty for none.

For example, to also follow NVIDIA's chip families: `TRACK_TERMS=nvidia,nvda,geforce,jensen huang,blackwell,cuda`.

If you change `RAW_TOPIC`, `ENRICHED_TOPIC` or `CONSUMER_GROUP`, the pipeline starts on fresh Kafka topics. Old messages stay in the old topics.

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

Outside Docker, the apps do not read `.env` on their own. Load it into each terminal first (macOS/Linux: `set -a; source .env; set +a`), or they fall back to the Chester Bennington defaults. They connect to `localhost:9092` and store data in `./data/`.

## Tests

```bash
pytest -q
```

Tests cover the matching rules, the Bluesky event parsing, timestamp formats from all three sources and sentiment scoring. They do not need Kafka or the internet. The matcher tests still use Chester Bennington examples, because they test the matching logic rather than the NVIDIA configuration.

## Notebook

`kafka_streaming.ipynb` is the original single-file prototype (works in Google Colab). It still tracks Chester Bennington and writes to the `chester_raw` topic, so its output does not reach the NVIDIA dashboard unless you change it to use NVIDIA terms and `nvidia_raw`.

## Data notes

Only public posts are collected. Each record keeps the post text, link and the author's Bluesky DID (an account ID, not a name). Data stays on your machine, in `data/chester.db` (the file name comes from the original project and is not changed by `.env`).
