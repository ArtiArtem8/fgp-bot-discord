# FGP Discord bot

Personal Discord bot and local media manager. Python 3.12 is the baseline.

## Run

```console
uv sync --locked
uv run --locked python -m tools.preflight
uv run --locked python main.py
```

Set `DISCORD_BOT_TOKEN` and optionally `DISCORD_BOT_OWNER_ID` in the environment
or a local `.env`. Environment values take priority. The media API requires
`MEDIA_USERNAME`, `MEDIA_API_KEY`, `MEDIA_USER_AGENT` and `MEDIA_BASE_URL`.
Startup validates settings and creates data directories. Conversions require
FFmpeg, ffprobe and gifsicle on PATH; preflight checks their versions and codecs.

Standard startup loads the four modules in `DEFAULT_EXTENSIONS`. Additional
trusted local modules can be enabled with comma-separated import names in
`FGP_LOCAL_EXTENSIONS`. Reshalo and weather are unfinished local drafts, kept out
of commits and release checks. `AGENTS.md` is excluded through `.git/info/exclude`.

On Linux, set `FGP_WINDOWS_DRIVES='{"E:":"/mnt/e"}'` if the media database
stores paths from a mounted Windows drive. Each value is the absolute path of
that drive's root in the current OS. The repository resolves media paths through
the mapping and stores new paths in Windows form. Leaving the setting unset
keeps native paths.

## Commands

| Command | Action |
| --- | --- |
| `/m` | Send a random local meme, or a file selected by identifier. |
| `/f` | Send local private media in an NSFW channel. |
| `/e` | Send random API media matching the supplied filters. |
| `/t` | Search API tags with filtering and pagination. |
| `/a` | Upload local media; owner only, with private confirmation. |
| `/r` | Remove a local file; owner only. |
| `/i` | Inspect local file metadata; owner only. |
| `/u` | Rescan local media; owner only. |

Local media is stored under `data/memes`, `data/private` and `data/converted`.
Uploads awaiting confirmation remain in `data/.fgp-staging`, outside scanned
categories. If a process crash leaves staging files, inspect them with the bot
stopped before removing or recovering them.

### Limits and repeat prevention

- Upload input is limited to 100 MiB; outgoing files must fit the configured
  10 MiB limit. Oversized delivery offers compression or cancellation.
- Local random delivery tracks successful sends per guild in SQLite. Selection,
  upload and accounting are serialized per guild/category. Failed uploads remain
  eligible; explicitly selecting a file by identifier can send it again.
- `/e` considers the entire returned candidate list before reporting repeats.
  Its history holds the latest 10,000 successful `(chat, media hash)` pairs across
  chats and resets on restart. A file may be sent to another chat. The private
  status is separate from the public media followup.
- Local and API conversions share two encoder slots and a 300-second total
  budget, including queueing and encoding attempts. Cancellation waits for active
  native filesystem/Pillow work before cleaning outputs. Static images over
  40 million pixels are rejected. APNG is sent unchanged if it fits the upload
  limit; APNG compression is unsupported.
- `/u` detects changed content even when its size is unchanged. Missing originals
  retain their records while a conversion exists or the media root is unavailable.
  Deletion failures retain metadata so removal can be retried.

Locks coordinate one bot process. Discord and SQLite do not share a transaction:
a process crash or ambiguous upload timeout cannot guarantee exactly-once delivery.

## Checks

```console
uv run --locked python tools/check_quality.py --lane static
uv run --locked python tools/check_quality.py --lane media
uv run --locked python tools/check_quality.py --lane benchmark
uv run --locked python tools/check_quality.py
```

The runner also accepts an existing virtual environment's Python. Static checks
include dependency consistency, Ruff format/lint, basedpyright `all`, ty with all
rules as errors, Pylint (10.0), complexipy (maximum 15), Vulture and `uv audit`.
The default lane additionally runs regression tests with statement and branch
coverage (minimum 90%). `media` exercises real encoders; `benchmark` runs storage
benchmarks without coverage. Use focused pytest selections for scoped fixes.
Tests use temporary storage and do not connect to the live bot or use its tokens.

CI runs gates on Windows/Linux with Python 3.12, additional tests on 3.13/3.14,
and an experimental 3.15 job. This describes the configured matrix, not verified
results on every platform.

## Backups and recovery

Create the destination directory, then run:

```console
uv run --locked python -m tools.backup_database data/file.db backups/file-backup.db
```

This opens the source read-only, uses SQLite's backup API (including committed
WAL data), checks integrity and foreign keys, and refuses to overwrite a backup.
Do not back up an active database by copying only its main file.

For a complete snapshot, stop the bot and archive the database backup together
with `data/memes`, `data/private` and `data/converted`. To restore, keep the bot
stopped, retain current data as a rollback copy, and restore into an empty data
directory. Do not mix old WAL/SHM files with a restored database. Verify recovery
on a separate copy before replacing live data.

Migrations run at startup without deleting the database. Invalid legacy data or
an unsupported newer schema aborts startup; investigate the error using a backup
before editing stored data.
