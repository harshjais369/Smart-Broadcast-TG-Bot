# Telethon Broadcast Userbot

Minimal Telethon userbot that schedules repeated broadcasts to every joined group between configurable start and end times.

## Setup

1. Create a virtual environment and install dependencies:
   ```bash
   python -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and fill in `API_ID`, `API_HASH`, and `SESSION_STRING`.
3. Run the bot:
   ```bash
   python main.py
   ```

## Commands

- `.broadcast <message> --from <start> --to <end> [--every <interval>]`
  - `start`/`end`: `now`, relative like `+10m`, or ISO `2025-10-04T14:30`.
  - `interval`: `30s`, `5m`, `1h`. If omitted, defaults to `max(60s, (end-start)/10)` with a 5 second minimum.
  - Responds with broadcast id, first run time, cycle count, and group count.
- `.queue` shows active and finished broadcasts in a compact table.
- `.stop <id>` cancels a scheduled or running broadcast and reports progress.
- `.help` prints a brief usage summary.

## Notes

- Targets include every dialog where `dialog.is_group` is true (group or megagroup); channels and private chats are ignored.
- Flood wait errors are handled per chat with adaptive sleeps.
- All state lives in memory; restarting the bot clears the queue.
