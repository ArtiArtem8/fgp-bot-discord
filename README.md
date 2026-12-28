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
When `MEDIA_BASE_URL` is the provider's HTTPS site root, successful `/e`
requests link the delivered post at `/posts/<id>` in the initiator's private panel.
Startup validates settings and creates data directories. Conversions require
FFmpeg, ffprobe and gifsicle on PATH; preflight checks their versions and codecs.

Standard startup loads the four modules in `DEFAULT_EXTENSIONS`. Additional
trusted local modules can be enabled with comma-separated import names in
`FGP_LOCAL_EXTENSIONS`. Weather remains a local draft.
`AGENTS.md` is excluded through `.git/info/exclude`.

On Linux, set `FGP_WINDOWS_DRIVES='{"E:":"/mnt/e"}'` if the media database
stores paths from a mounted Windows drive. Each value is the absolute path of
that drive's root in the current OS. The repository resolves media paths through
the mapping and stores new paths in Windows form. Leaving the setting unset
keeps native paths.

### FGP AI

Enable the optional extension with `FGP_LOCAL_EXTENSIONS=cogs.fgp_ai` (add it to
the comma-separated list if needed). The bot needs Discord's Message Content
intent.

- `RESHALO_LLM_PROVIDER=deepseek` uses `DEEPSEEK_API_KEY` and optionally
  `DEEPSEEK_MODEL` (default `deepseek-flash`). `RESHALO_LLM_PROVIDER=kobold`
  connects to KoboldCpp at `http://127.0.0.1:5001`.
- Edit `data/fgp_ai_prompt.txt` as UTF-8 text up to 16 KiB. Set
  `FGP_AI_PROMPT_FILE` to use a different path, resolved relative to the project
  root when relative. The next model request reads the file, so no restart is
  needed for content changes. Empty, invalid or unreadable files keep the last
  valid prompt. At startup the built-in prompt is the fallback. Restart to use
  it again after removing an override.
- `ФГП вопрос` asks the model, `ФГП настройки` opens personal context controls,
  and `ФГП без контекста: вопрос` skips the dialogue and Discord history for one
  request. When vision is enabled, the current and replied-to images can still
  be included. `ФГП память`, `ФГП забудь 2, 5` and `ФГП забудь контекст` manage
  the existing channel dialogue.
- The extension reuses `data/reshalo_memory.json`. Set
  `RESHALO_SAVE_MEMORY_BY_DEFAULT=true` to save new exchanges on disk. Existing
  `RESHALO_*_CONTEXT` and `RESHALO_VISION_ENABLED` settings still apply. Guild-wide
  context is off by default. Enabled sources are sent to the chosen provider.
- Every request appends a service block with the current date, time, weekday,
  UTC offset, server/channel/thread and message author, so the model can answer
  time-sensitive questions. `FGP_AI_TIMEZONE` selects an IANA zone such as
  `Asia/Krasnoyarsk`; without the `tzdata` package on Windows, or with an
  unknown zone name, the bot keeps the host's local time.
- With `RESHALO_LLM_PROVIDER=deepseek`, DeepSeek's server-side
  `deepseek_web_search` tool is enabled by default: the service searches the
  web and answers with citations (with thinking disabled). The bot does not
  scrape search pages itself. Set `FGP_AI_WEB_SEARCH=false` to disable it. The
  prompt asks the model to include at most 1-2 links and format them as Discord
  markdown `[label](https://...)`. The `deepseek-v4-flash` and `deepseek-flash`
  models accept the tool; other DeepSeek model names may not.

## Commands

| Command | Action |
| --- | --- |
| `/m` | Send a random local meme, or a file selected by identifier. |
| `/f` | Send local age-restricted media from the `private` category. |
| `/e` | Send random API media matching the supplied filters. |
| `/t` | Search API tags with filtering and pagination. |
| **Apps → Post Info** | Open a private summary of the source post for a recent `/e` message. |
| `/a` | Upload local media; owner only, with private confirmation. |
| `/r` | Remove a local file; owner only. |
| `/i` | Inspect local file metadata; owner only. |
| `/u` | Rescan local media; owner only. |

Local media is stored under `data/memes`, `data/private` and `data/converted`.
`private` is the historical name for the local NSFW category. Discord applies
its age restrictions to `/f`, `/e`, `/t` and **Post Info**, including opt-in for
eligible users in direct messages with the bot. Threads use the age restriction
of their parent. Guild delivery requires a server installation with permission
to view the channel, send messages and attach files. `/a`, `/r`, `/i` and `/u`
are owner-only administration. They handle uploads, library metadata and
maintenance through private responses.

Uploads awaiting confirmation remain in `data/.fgp-staging`, outside scanned
categories. If a process crash leaves staging files, inspect them with the bot
stopped before removing or recovering them.

### Limits and repeat prevention

- Upload input is limited to 100 MiB. Outgoing files must fit both the configured
  10 MiB ceiling and Discord's limit. `/a` can keep an oversized original
  without a conversion. Specific-file requests can try compression and
  oversized GIFs can be converted to MP4 after confirmation.
- Local random delivery tracks successful sends per guild in SQLite. Selection,
  upload and accounting are serialized per guild/category. Failed uploads remain
  eligible. Recent oversized encodes are skipped for 15 minutes at the same
  limit during random selection.
- `/e` considers the entire returned candidate list before reporting repeats.
  In-flight candidates are reserved per channel until the operation finishes.
  A request can try up to three candidates from the original filtered results.
  History holds the latest 10,000 confirmed channel and media pairs and resets
  on restart. A network timeout or cancellation during upload temporarily
  blocks that candidate in the channel for up to two minutes.
- Use **Apps → Post Info** on a confirmed `/e` message to see the source link,
  original file details, rating, artists, uploader, votes, favorites and comments.
  The card also shows source domains and a preview of character, series, species
  and general tags when available. This works for viewers with access to the message.
  Post Info loses the association after restart or when the in-memory history
  drops the entry. Deleted or inaccessible posts are reported as unavailable.
- Search, progress, errors and confirmations use ephemeral responses.
  Delivery can proceed after a transient progress edit failure. An expired
  interaction or missing required confirmation stops delivery. Successful
  uploads are recorded before the final status edit.
- Channel delivery is an attachment-only message named with the SHA-256 of the
  uploaded bytes and the actual file extension. The `/e` completion panel also
  links to the original post.
- Local and API conversions share two encoder slots and a 300-second total
  budget, including queueing and encoding attempts. Cancellation waits for active
  native filesystem/Pillow work before cleaning outputs. Static images over
  40 million pixels are rejected during compression. Fitting originals pass
  through, including animated WebP and APNG. They can retain embedded metadata.
- Static WebP compression preserves transparency. Compressed MOV, AVI, MKV and
  MP4 use H.264/AAC in MP4. WebM uses VP9/Opus. GIF-to-MP4 can lose transparency
  and change looping behavior. Oversized candidates are discarded before
  publication or upload.
- `/u` detects changed content even when its size is unchanged. Missing originals
  retain their records while a conversion exists or the media root is unavailable.
  Deletion failures retain metadata so removal can be retried.

Locks coordinate one bot process. Discord and SQLite do not share a transaction:
a process crash or ambiguous upload timeout cannot guarantee exactly-once delivery.

Production encoding lives in `utils/media`. `compression.py` routes delivery
formats to the static image, GIF and video encoders. Native process ownership,
metadata probing and temporary output handling are shared within that package.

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
coverage (minimum 90%). The `media` lane runs real FFmpeg and gifsicle tests.
The `benchmark` lane runs storage benchmarks without coverage. Use focused
pytest selections for scoped fixes.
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
