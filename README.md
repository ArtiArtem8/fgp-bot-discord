# FGP Discord bot

Personal Discord bot for local and API media: random memes, age-restricted
files, API search and delivery, post info, and owner-only file management.

## Run

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```console
uv sync --locked
uv run --locked python -m tools.preflight
uv run --locked python main.py
```

Configuration is read from the environment or a local `.env`. Required:
`DISCORD_BOT_TOKEN`; optional: `DISCORD_BOT_OWNER_ID`. The media API uses
`MEDIA_USERNAME`, `MEDIA_API_KEY`, `MEDIA_USER_AGENT` and `MEDIA_BASE_URL`.
Conversions need FFmpeg, ffprobe and gifsicle on PATH.

## Commands

| Command | Action |
| --- | --- |
| `/m` | Random local meme. |
| `/f` | Local age-restricted media. |
| `/e` | Random API media. |
| `/t` | API tag search. |
| `/a`, `/r`, `/i`, `/u` | Owner-only upload, removal, inspect, rescan. |
| **Apps → Post Info** | Source post for a recent `/e` message. |
