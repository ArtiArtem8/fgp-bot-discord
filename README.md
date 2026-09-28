# FGP Discord bot

Personal Discord bot and local media manager. Python 3.12 is the baseline.

## Run

```console
uv sync --locked
uv run --locked python main.py
```

Set `DISCORD_BOT_TOKEN` and optionally `DISCORD_BOT_OWNER_ID` in the environment
or a local `.env`. Existing environment values take priority over `.env`.
The media API also requires `MEDIA_USERNAME`, `MEDIA_API_KEY`, `MEDIA_USER_AGENT`
and `MEDIA_BASE_URL`. Startup validates settings and creates the data directories;
importing modules does not start the bot or create storage.

Media conversions require FFmpeg/ffprobe and gifsicle on PATH. Check executable
versions and supported codecs before starting:

```console
uv run --locked python -m tools.preflight
```

Native tests encode small MKV, MP4 and WebM fixtures with the actual FFmpeg tools.
Pillow tests check all EXIF orientations and explicitly reject APNG compression;
an APNG within the upload limit is sent unchanged.

## Checks

```console
uv sync --locked
uv run --locked python tools/check_quality.py
uv run --locked python tools/check_quality.py --lane static
uv run --locked python tools/check_quality.py --lane media
uv run --locked python tools/check_quality.py --lane benchmark
```

The runner also works directly with an existing virtual environment's Python.
It uses that environment's installed tools and checks dependency consistency,
Ruff formatting and lint, basedpyright `all`, ty with all rules as errors,
Pylint (10.0), complexipy (maximum 15), reviewed Vulture findings, pytest with
branch coverage (minimum 90%), and `uv audit --locked`.
The default lane runs static checks, regression tests with coverage, and the
dependency audit. `static` omits tests; `media` runs the real encoder fixtures.
The eight storage benchmarks require the explicit `benchmark` lane and run without
coverage instrumentation. Use focused pytest selections for ordinary scoped fixes.
The minimum supported uv version is declared in `pyproject.toml`; CI pins 0.11.18.
Coverage includes production modules that tests never import. The percentage
combines statements and branches; it is not a separate branch-only percentage.

Pylint exceptions are local and documented for framework signatures, narrow
protocols, data records, and supervised error boundaries. Vulture's exact-name
allowlist in `pyproject.toml` documents fields and callbacks consumed dynamically
by Discord, Pydantic, pytest and mocks. No production directory or test suite is
excluded to achieve a passing score.

CI runs all gates on Windows and Linux with Python 3.12. Additional tests cover
3.13 and 3.14. The 3.15 job is experimental and may fail while binary dependencies
catch up; a configured matrix is not evidence of a successful CI run.

## Delivery and recovery

- Local random delivery serializes selection, upload and usage accounting for
  each guild/category in the single running bot. Different guilds remain independent.
  Failed uploads remain eligible. Failed accounting of a completed upload is
  reconciled before another selection in that scope. A failed status edit does
  not change the fact that the upload succeeded.
- `/e` filters the entire returned candidate list against recent successful sends
  in the current chat, then chooses randomly from the remaining files. It reports
  exhaustion only when every returned file is a repeat. History holds the latest
  10,000 successful `(chat, media hash)` pairs across chats and resets on restart.
  It does not claim that every possible API page has been exhausted.
- Selection and history updates for `/e` are serialized per chat. Failed sends do
  not enter history, and the same file may be sent to a different chat.
- Duplicate uploads resolve to one stored copy. File deletion errors retain the
  database record, including failure deleting the second copy or committing the
  deletion. Retrying finishes removal of the remaining copies; already missing
  files are accepted. Filesystem changes and database deletion are not atomic.
  Database errors are reported as failures, distinct from an already absent record.
  Writes and reads share transaction ownership on SQLite;
  cancellation and commit failures roll back before reusing the connection.
- A completed confirmation cannot be changed by a queued second click. Stale tag
  search results cannot replace a newer query. Command errors resolve the pending
  interaction without revealing exception details.
- Local random selection scans every candidate for a ready original or complete
  conversion before attempting compression. Compression is limited to four files
  per request. Preparation failure is reported separately from an empty library.
- Compression owns its temporary and reserved output paths until metadata is
  complete. Cancellation waits for active finalization before removing its output.
- `/a` defers privately and every confirmation is restricted to its initiating
  user. Oversized delivery offers compression or cancellation; there is no button
  promising to bypass the configured 10 MiB upload ceiling. Upload input is limited
  to 100 MiB before reading the attachment and checked again after download.
- Pending uploads live under `data/.fgp-staging`, outside scanned categories.
  Publication and scanning are coordinated; cancellation cannot turn an unconfirmed
  upload into library content. A process crash can leave staging files: inspect
  them while the bot is stopped before removing or recovering them.
- `/u` hashes existing paths too, so same-size content replacements get a new
  identity. Their old conversion and usage do not transfer to different content.
  Existing duplicate content retains its canonical record and usage.
- Ready candidates are checked on disk. A missing original can use a live
  conversion; missing/oversized conversions can be regenerated. A temporarily
  unavailable root retains its metadata.
- Conversion publication has one owner per source file and shares coordination
  with deletion. On a failed/ambiguous database write, cleanup checks stored path
  references before deleting an output. If SQLite cannot be read, the output is
  retained for recovery rather than risking deletion of committed content.
- Local and API encoders share two slots and a 300-second total budget, including
  waiting and all encoding attempts. Cancellation still waits for active native
  filesystem/Pillow work to finish safely. Static image conversion rejects more
  than 40 million pixels. Logs rotate at 10 MiB with three backups.
- `/e` starts with a private status; the media is a separate public followup.
  The configured media API is trusted to provide CDN URLs. Direct downloads require
  absolute HTTPS URLs without embedded credentials; this is not a CDN host allowlist.
  API credentials are sent only to the configured API origin, never another CDN.

## Schema and backups

Migration `0004_file_invariants.sql` rebuilds file metadata and usage as STRICT
tables with range, category, timestamp and complete-conversion checks. Version 3
is reserved for the local weather draft. Existing migrations are unchanged.
Invalid legacy rows abort migration; the previous tables and data remain intact.
A newer unsupported schema is rejected before changing SQLite pragmas.

Domain models validate assignment and hold conversions as one immutable object.
SQLite text paths and timestamps are parsed in the repository. The legacy JSON
usage snapshot is preserved in storage but is no longer exposed as live usage.
New files use SHA-256; bounded ASCII content identifiers remain accepted for
compatibility with the existing repository interface. External media IDs/hashes
have their own API model and are never treated as local SHA-256 values.

```console
uv run --locked python -m tools.backup_database data/file.db backups/file-2026-09-29.db
```

Create the destination directory first. This command opens the source read-only,
uses SQLite's backup API (including committed WAL data), checks integrity and
foreign keys, and refuses to overwrite an existing destination.

For a complete recoverable snapshot, stop the bot and archive this backup together
with `data/memes`, `data/private` and `data/converted`. To restore, keep the bot
stopped, retain the current data directory as a rollback copy, and restore the
database and media into an empty data directory. Do not mix old WAL/SHM files with
a restored database. Verify on a separate copy before replacing live data.


Discord and SQLite do not share a transaction. A process crash or ambiguous
network timeout during upload cannot provide an exactly-once delivery guarantee.
The in-memory locks/history coordinate one process, not multiple bot instances.

## Local drafts

`reshalo` and `weather` are unfinished local features, outside the release checks
and commits. Standard startup loads only the four extensions in `DEFAULT_EXTENSIONS`.
To activate additional trusted local modules, set `FGP_LOCAL_EXTENSIONS` to their
comma-separated import names in the ignored `.env`. Environment values take priority.
Keep the draft Python files, weather migration and local configuration out of commits.
`AGENTS.md` is local guidance excluded
through `.git/info/exclude`. Tests use temporary files and databases; they do not
connect to the live bot or use its tokens and media library.
