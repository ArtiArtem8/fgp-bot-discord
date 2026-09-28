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

Media conversions require FFmpeg/ffprobe and gifsicle on PATH. Tests mock their
external boundary and exercise Pillow and subprocess lifecycle separately.

## Checks

```console
uv sync --locked
uv run --locked python tools/check_quality.py
```

The runner also works directly with an existing virtual environment's Python.
It uses that environment's installed tools and checks dependency consistency,
Ruff formatting and lint, basedpyright `all`, ty with all rules as errors,
Pylint (10.0), complexipy (maximum 15), reviewed Vulture findings, pytest with
branch coverage (minimum 90%), and `uv audit --locked`.
The eight storage benchmarks run separately without coverage instrumentation,
so tracing overhead does not change their measured performance.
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
