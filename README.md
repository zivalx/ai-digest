# Daigest - Multi-Source AI Summarization Platform

Daigest is a powerful platform for collecting data from multiple sources (Reddit, YouTube, Telegram, Twitter, Google News, Google Trends) and generating AI-powered summaries using LangChain and various LLM providers.

## Features

- **Multi-Source Data Collection**: Reddit, YouTube, Telegram, Twitter, GNews, PyTrends
- **LLM-Powered Summarization**: Support for OpenAI, Anthropic, and local models via LangChain
- **Cycle Management**: Track and manage collection + summarization cycles
- **Cost Tracking**: Monitor token usage and API costs
- **React Frontend**: User-friendly interface for configuration and viewing summaries
- **PostgreSQL Storage**: Persistent storage of collected data and summaries

## Architecture

```
┌─────────────────────────────────────┐
│  Frontend (React + Material-UI)    │
│  - Source Configuration             │
│  - Cycle History                    │
│  - Summary Viewer                   │
└──────────────┬──────────────────────┘
               │ REST API
┌──────────────┴──────────────────────┐
│  Backend (FastAPI + SQLAlchemy)     │
│  - Collection Orchestrator          │
│  - LangChain Summary Service        │
│  - PostgreSQL Database              │
└──────────────┬──────────────────────┘
               │
┌──────────────┴──────────────────────┐
│  Connectors Library (External)      │
│  RedditCollector | YouTubeCollector │
│  TelegramCollector | TwitterCollector│
│  GNewsCollector | PyTrendsCollector  │
└─────────────────────────────────────┘
```

## Installation

### Prerequisites

- Python 3.9+
- Node.js 16+
- PostgreSQL 13+ (or SQLite for development)
- API keys for desired sources and LLM providers

### Backend Setup

1. **Clone the repository and navigate to backend:**

```bash
cd backend
```

2. **Create and activate virtual environment:**

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. **Install dependencies:**

```bash
pip install -r requirements.txt
```

4. **Configure environment variables:**

```bash
cp .env.example .env
# Edit .env and fill in your API keys and database URL
```

5. **Initialize the database:**

```bash
# Create tables
python init_db.py

# Optional: Seed with sample data
python init_db.py --seed

# Reset database (WARNING: deletes all data)
python init_db.py --reset
```

6. **Run the backend server:**

```bash
uvicorn src.main:app --reload --host 0.0.0.0 --port 8000
```

The API will be available at `http://localhost:8000`
API documentation: `http://localhost:8000/docs`

### Frontend Setup

1. **Navigate to frontend directory:**

```bash
cd frontend
```

2. **Install dependencies:**

```bash
npm install
```

3. **Configure API URL (optional):**

Create `.env.local` file:

```bash
REACT_APP_API_URL=http://localhost:8000
```

4. **Start the development server:**

```bash
npm start
```

The frontend will be available at `http://localhost:3000`

## Usage

### 1. Configure Data Sources

Go to the "Configure Sources" tab and add source configurations:

- **Source Type**: Select from Reddit, YouTube, Telegram, Twitter, GNews, or PyTrends
- **Credential Reference**: Environment variable prefix (e.g., `REDDIT_CLIENT_1`)
- **Collection Parameters**: Specify what to collect (subreddits, channels, keywords, etc.)

### 2. Trigger Collection Cycles

Use the API or frontend to create a new cycle:

**API Example:**

```bash
curl -X POST http://localhost:8000/api/cycles/ \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Weekly Tech Digest",
    "sources": [
      {
        "source_type": "reddit",
        "credential_ref": "REDDIT_CLIENT_1",
        "collect_spec": {
          "subreddits": ["python", "programming"],
          "max_posts": 50,
          "sort": "hot"
        }
      }
    ],
    "llm_provider": "openai",
    "llm_model": "gpt-4o-mini"
  }'
```

### 3. View Summaries

Navigate to "Cycle History & Summaries" tab to:

- View all past cycles
- See collection metrics (items collected, time taken, data size)
- Read AI-generated summaries
- Track costs and token usage

## API Endpoints

### Cycles

- `POST /api/cycles/` - Create new cycle
- `GET /api/cycles/` - List all cycles (paginated)
- `GET /api/cycles/{id}` - Get cycle details + summary
- `DELETE /api/cycles/{id}` - Delete cycle

### Source Configurations

- `POST /api/configs/` - Create source config
- `GET /api/configs/` - List all configs
- `GET /api/configs/{id}` - Get specific config
- `PUT /api/configs/{id}` - Update config
- `DELETE /api/configs/{id}` - Delete config

### Health Check

- `GET /` - API status
- `GET /health` - Detailed health check

## Configuration Reference

### Source-Specific Parameters

#### Reddit
```json
{
  "subreddits": ["python", "programming"],
  "sort": "hot",  // or "new", "top", "rising"
  "max_posts": 50,
  "include_comments": false
}
```

#### YouTube
```json
{
  "channels": ["@Veritasium", "@VSauce"],
  "max_videos": 10,
  "days_back": 7,
  "use_transcript_api": true
}
```

#### Telegram
```json
{
  "channels": ["channel1", "channel2"],
  "max_messages": 200,
  "include_replies": true
}
```

#### Twitter
```json
{
  "query": "python OR programming",
  "max_results": 100
}
```

#### Google News
```json
{
  "query": "artificial intelligence",
  "language": "en",
  "max_results": 10,
  "sort_by": "publishedAt"
}
```

#### Google Trends
```json
{
  "keywords": ["bitcoin", "ethereum"],
  "timeframe": "today 3-m",
  "geo": "US"
}
```

## Database Schema

### Tables

- **cycles**: Collection/summarization runs
- **collected_data**: Raw data from connectors (JSONB)
- **summaries**: AI-generated summaries with metadata
- **source_configs**: Reusable source configurations

### Migrations

Using Alembic for database migrations:

```bash
# Create new migration
alembic revision --autogenerate -m "Description"

# Apply migrations
alembic upgrade head

# Rollback migration
alembic downgrade -1
```

## LLM Providers

### OpenAI

```python
llm_provider="openai"
llm_model="gpt-4o-mini"  # or "gpt-4o", "gpt-4-turbo"
```

### Anthropic (Claude)

```python
llm_provider="anthropic"
llm_model="claude-3-5-sonnet-20241022"  # or "claude-3-haiku-20240307"
```

## Cost Tracking

Daigest automatically tracks:

- Input/output tokens
- Estimated cost per summary (based on pricing table)
- Generation time
- Data size

View costs in the Summary Viewer or query the database:

```sql
SELECT llm_provider, model_name, SUM(cost_usd) AS total_cost
FROM summaries
WHERE created_at >= NOW() - INTERVAL '30 days'
GROUP BY llm_provider, model_name;
```

## Deployment (Hetzner, behind the zivalx edge)

ai-digest is the third app on the shared box, after Navigator and trender. TLS, basic auth,
backups and the watchdog belong to the `zivalx-ops` repo (`runbooks/first-deploy.md`,
`runbooks/round-2026-11.md`); this repo only ships the app.

- `docker-compose.prod.yml`: `ai-digest-db` (Postgres 16) and `ai-digest-app` (FastAPI, the
  feeder scheduler, and the built UI at `/`). No published ports; the app joins the external
  `edge` network, so the edge reaches it as `ai-digest-app:8001` and it reaches trender as
  `http://trender-app:8000`. The UI is `https://digest.zivalx.com` (Sources page).
- `.env.example`: every setting, with comments. On the server it becomes `/opt/ai-digest/.env`
  (0600). `TRENDER_INGEST_TOKEN` must equal trender's.
- `deploy.sh` (run on the server from `/opt/ai-digest`): pull, pre-deploy dump, build, wait for
  `/health/deep`. The build installs the collectors library from the tag pinned in
  `backend/requirements.txt`; no collectors checkout is needed on the server.
- `GET /health/deep`: `{"status": "ok|degraded|down", "checks": {...}}` for the watchdog. It
  checks the database and the age of the last finished feeder cycle (limit 2 x interval + 30 min),
  and shows the track-record standby state (informational, never degraded).
- The container runs `alembic upgrade head` on every start, then uvicorn with one worker (the
  feeder lives in that process).

### Telegram sources

A headless server cannot enter Telegram's login code. Log in once on a Mac (the library writes
`connector_session.session` in the working directory), then on the server:

```
docker cp connector_session.session ai-digest-app:/data/telegram.session
docker exec -u root ai-digest-app chown digest:digest /data/telegram.session
```

`/data` is the `ai-digest_data` volume (the app reads `TELEGRAM_SESSION_PATH=/data/telegram`). The
session file is a login credential: it is not in the git repo or the image, and the nightly
backup does not cover this volume (log in again if it is lost).

### Catch-up backfill

The feeder looks at the newest few items of each source every 6 hours. After a gap, run once:

```
docker exec ai-digest-app python -m src.backfill --days 30 --dry-run   # what would be processed
docker exec ai-digest-app python -m src.backfill --days 30             # do it
docker exec ai-digest-app python -m src.backfill --days 30 --source "Finance YT" --max-items 80
```

Capped at 60 days and 200 items per channel. It reuses the feeder's ledger, so reruns skip what
is done and nothing is pushed twice. The YouTube collector takes the newest N videos per channel
and does not itself stop at a date, so the real reach is N videos per channel (default 40), then
filtered to the window. LLM calls cost money: dry-run first. See the docstring in
`backend/src/backfill.py`.

The feeder on the server and the Mac daily runner (below) give up on one source's collection after
`COLLECTION_TIMEOUT_SECONDS` (default 7200 = 2 h, 0 = off; set it in `.env` on the server,
`backend/.env` on the Mac). The manual backfill CLI above runs without this limit.

**Rollout:** an existing database, the Mac runner's included, needs `alembic upgrade head` (from
`backend/`, with its `DATABASE_URL`) to get the `source_status` table. Without it the collectors
breaker state stays in memory only and warnings are logged. The server container does this on
every start.

### Track record: daily Mac runner and server standby

Shared contract with trender (`/api/track-record`: `POST /collector-runs`,
`POST /collector-items/lookup`, `GET /freshness`). Every collection reports a *collector run*
with the ids of the items it processed, so trender knows per channel when it was last collected
and which items any collector already did.

**Mac runner (primary).** The owner's Mac collects and extracts once a day with the signed-in
Claude Code account (`LLM_PROVIDERS=claude_code`) and pushes to trender:

```
cd backend
python -m src.daily_runner --dry-run                  # each channel's window, nothing collected
python -m src.daily_runner                            # sources from DAILY_RUNNER_SOURCES
python -m src.daily_runner --source "Finance TG"      # one source config
```

- Opt-in per source config: `DAILY_RUNNER_SOURCES` (names, comma-separated, or `*` for every
  enabled finance source with the track record on) or `--source`.
- Window per channel: `max(start of this Mac's last ok run of it - 48 h, now - 7 d)` from the
  local database (no history: 7 days). A partial run does not move it, so failed items are
  retried. The runner does not call `GET /freshness` (behind the edge's basic auth); it only
  uses the two token-protected POSTs.
- Items in the local ledger, or that trender reports as known, are not extracted again
  (Telegram ids go to trender as `<channel lower-case>:<message id>`, so the Mac and the
  server agree however each spells the channel). Then
  calls and mentions are pushed and one run per channel is posted: `ok`, `partial` (some items
  failed) or `failed` (collection failed, still posted).
- Never prompts (stdin is detached): an expired Telegram session fails that channel instead of
  hanging. Logs go to `LOG_DIR` like every other run. Exit code 0 ok, 1 failed / not posted,
  2 nothing opted in, 3 partial.
- YouTube: the run is posted under the channel name the videos carry. When trender cannot map a
  handle you configured (no run yet), add `"channel_names": {"@handle": "Display Name"}` to the
  source's `collect_spec`.

Schedule it with launchd (nothing is installed until you run this; `--print` shows the plist):

```
backend/scripts/mac/install.sh --print \
  --python ~/repos_/ai-digest/.venv/bin/python \
  --database-url postgresql+asyncpg://USER@localhost:5432/ai_digest_tr \
  --trender-base-url https://TRENDER_HOST \
  --token-file ~/path/to/trender-ingest-token \
  --telegram-session ~/path/to/telegram \
  --hour 6 --minute 0
backend/scripts/mac/install.sh ...same flags without --print...   # writes and loads the agent
launchctl kickstart gui/$(id -u)/com.zivalx.ai-digest.daily-runner  # one run now
backend/scripts/mac/uninstall.sh
```

The runner uses the collectors library installed in that venv (`pip install -r
requirements.txt`). To run it against a local checkout instead, add
`--collectors-src ~/repos_/collectors/collectors/src`.

The plist passes the environment explicitly (`PYTHONPATH`, `DATABASE_URL`, `TRENDER_BASE_URL`,
`TRENDER_INGEST_TOKEN_FILE`, `TELEGRAM_SESSION_PATH`, `LLM_PROVIDERS=claude_code`, `LOG_DIR`,
`DAILY_RUNNER_SOURCES`). The token itself is never written into it: the runner reads the first
line of the token file (keep it `chmod 600`).

**Server standby.** With `TRACK_RECORD_STANDBY_ENABLED=true` (and `FEEDER_ENABLED=true`), every
feeder tick reads `GET /freshness` over the internal network; each channel listed in
`TRACK_RECORD_STANDBY_CHANNELS` (`source:channel`, `*` = all; compared case-insensitively) with
no ok run for `TRACK_RECORD_STANDBY_STALE_HOURS` (default 36) is collected on the server as
collector `server` with the API key, skipping items any collector already processed. Extraction
stops when today's (UTC) estimated LLM spend would pass `LLM_DAILY_BUDGET_USD` (default 1.00;
input tokens = characters / 4 at `LLM_USD_PER_MTOK`); that run is posted `partial` with error
`budget reached`. The spend is kept in the `llm_daily_spend` table, so restarts do not reset it.
When the Mac posts again the channel is fresh and the standby is idle. The channel must be in a
finance, track-record source config's `channels` (its `enabled` flag is not needed).
`/health/deep` shows `standby: disabled | idle | covering <channels> | budget reached` and never
degrades because of it (stale channels page from trender).
Known gap: items read by a backfill are not in trender's item ledger (only collector runs report
their ids), so a standby on another database can read a recently backfilled video once more. That
costs an LLM call; trender keeps the call it already has for the same symbol and item.

### Run logs and the calls report

Every feeder cycle and every backfill (`src.backfill`, `scripts/backfill_track_record.py`) writes
its own log, no shell redirection needed: `LOG_DIR/<UTC time>_<kind>_<source>.log` plus a
`.summary.json` next to it (calls per outcome and reason, run stats). `LOG_DIR` defaults to
`backend/logs/` (gitignored); on the server it is `/data/logs` on the data volume
(`docker exec ai-digest-app ls /data/logs`). After each push the log has one line per call:
channel, source item, symbol, outcome (accepted / duplicate / rejected / failed to send) and
reason. Push failures name the exception, the wait, the endpoint and the batch size;
`TRENDER_TIMEOUT_SECONDS` (default 120) and `TRENDER_PUSH_BATCH_SIZE` (default 50) tune them.

Which calls trender has not taken, per channel, newest first, with links (read-only):

```
docker exec ai-digest-app python -m src.calls_report
docker exec ai-digest-app python -m src.calls_report --status rejected --csv /data/logs/calls.csv
```

Tel Aviv stocks must reach trender as `X.TA` (e.g. `AYAL.TA`); the extraction prompt says so
(`EXTRACTION_VERSION` tr-3). A new extraction version re-reads nothing by itself: items the
feeder or an earlier version read are only read again with `scripts/backfill_track_record.py --reread-older`. Each call
stores the model that answered (`extractor_model`; `alias:<name>` when the CLI did not report one).

## Development

### Code Quality

```bash
cd backend

# Format code
black src/

# Lint
ruff check src/

# Type check
mypy src/
```

## Troubleshooting

### Database Connection Issues

- Verify `DATABASE_URL` in `.env`
- Ensure PostgreSQL is running
- Check database credentials

### API Key Errors

- Verify API keys in `.env`
- Ensure credential references match environment variable names
- Check API quotas and rate limits

### Frontend Not Loading

- Verify backend is running on port 8000
- Check CORS configuration in `backend/src/main.py`
- Clear browser cache

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

MIT License - see LICENSE file for details

## Support

- Issues: https://github.com/yourusername/daigest/issues
- Documentation: https://daigest.readthedocs.io

---

**Built with:**
- FastAPI
- SQLAlchemy
- LangChain
- React
- Material-UI
- Connectors Library
