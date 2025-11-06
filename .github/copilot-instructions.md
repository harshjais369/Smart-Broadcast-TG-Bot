# Copilot Project Instructions (Telethon Broadcast Userbot)

Purpose: A minimal userbot script using Telethon to schedule and repeatedly broadcast a message to all joined group chats over a defined time window, with in-memory management (no DB) of active broadcasts.

## Core Components
- `main.py` (expected): Holds Telethon client setup, environment loading, command handlers, broadcast scheduler loop, and in-memory registries.
- In-memory structures only (dicts/lists). No persistence across restarts.

## Environment / Auth
- `.env` expected keys: `API_ID`, `API_HASH`, `SESSION_STRING`.
- Use `StringSession` to build the client: `client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)`.
- All command processing restricted to outgoing messages from the authenticated user (avoid acting on others' messages).

## Commands (Outgoing)
- `.broadcast <message> --from <start> --to <end> [--every <interval>]`
  - Creates a repeating broadcast task; returns an integer ID.
  - `<start>/<end>` accept ISO (`2025-10-04T14:30`), `now`, or relative `+10m`, `+2h`.
  - If `--every` omitted: auto interval = max(60s, (end-start)/10).
  - If start < now < end: schedule first cycle immediately; adjust next cycle accordingly.
- `.queue` — Lists all broadcasts: ID, status (scheduled|running|completed|stopped|failed), next run, sent cycles / total, active group count.
- `.stop <id>` — Cancels a running or scheduled broadcast; marks status `stopped`.
- `.help` — (Optional) Show concise usage summary.

## Broadcast Model (In-Memory)
```
Broadcast {
  id: int
  message: str
  start: datetime
  end: datetime
  interval: timedelta
  next_run: datetime
  targets: list[int]          # group chat ids
  sent_counts: dict[int,int]  # per chat cycle count
  total_cycles: int           # precomputed
  status: str                 # scheduled|running|completed|stopped|failed
  created_at: datetime
  last_error: str|None
  task: asyncio.Task|None
  cancel_event: asyncio.Event
}
```
Global registries:
```
broadcasts: dict[int,Broadcast]
broadcast_seq: int (incrementing)
active_tasks: set[asyncio.Task]
```
Use an `asyncio.Lock` for registry mutation.

## Group Target Discovery
- On broadcast creation, fetch dialogs and filter: `is_group` or `megagroup`, skip channels and private chats.
- Cache target list per broadcast; do not recompute each cycle.

## Scheduler & Execution Pattern
- Each broadcast gets its own asyncio Task.
- Loop: while now <= end and not cancel_event.is_set():
  - Sleep until `next_run` (cancel-aware).
  - Mark status `running`.
  - Send to targets sequentially (or small batches) with per-send await.
  - Handle `FloodWaitError`: sleep for the reported seconds then continue (respect end time after wake).
  - Collect failures (permissions, muted) but continue others.
  - Update `next_run += interval`; increment counts.
- When past end: mark `completed`.
- If cancel event: mark `stopped`.
- Any unhandled exception: capture message in `last_error` and mark `failed`.

## Rate Limiting & Resilience
- Catch `telethon.errors.FloodWaitError` per send; await required delay.
- Minimal delay (e.g., `asyncio.sleep(0.5)`) between sends to reduce risk.
- Skip chat if `ChannelPrivateError`, `ChatWriteForbiddenError`.

## Time Parsing Conventions
Priority order:
1. Relative: `+<int>[s|m|h|d]` -> now + delta
2. Literal `now`
3. ISO `YYYY-MM-DDTHH:MM` (assume local timezone)
4. If end provided as relative (starts with +) apply relative to computed start.

## ID Generation & Display
- Incremental integer starting at 1.
- `.queue` formats into compact monospaced table. Trim long messages to first ~40 chars with ellipsis.

## Safety & Command Filtering
- Only process messages where `event.out` is True and `event.raw_text` starts with `.` (command prefix) and first token matches known commands.
- Do not respond inside forwarded messages.

## Logging / Feedback
- Reply to command invocation with creation summary: ID, cycles, first run time, groups count.
- On stop: reply with final progress (#cycles executed / total).
- No persistent logs beyond in-memory fields.

## Edge Cases & Handling
- Start >= end: reject with error message.
- Interval < 5s: clamp to 5s minimum.
- Huge group counts: still sequential; potential future optimization (batch tasks) not implemented unless necessary.
- If user restarts script: previous broadcasts disappear (documented ephemeral behavior).

## Minimal Dependencies
- `telethon`
- `python-dotenv` (for `.env` load) or implement manual parsing; choose one.

## File Layout Suggestion
```
.env.example
main.py
.github/copilot-instructions.md
README.md (quick usage & commands)
```

## Extension Opportunities (Optional, Not Core)
- Add `--filter name_substring` to narrow groups.
- Add dry-run mode `--dry` to list target groups without sending.
- Persist last N broadcast summaries to a JSON file.

## Implementation Priorities For Agents
1. Implement `.env` loading and Telethon client creation.
2. Command parsing utilities (arg/token parser for --from/--to/--every).
3. Data model class and global registries.
4. Time parsing helper.
5. Broadcast creation & validation; schedule task.
6. Task loop with cancellation & flood wait handling.
7. Commands: `.queue`, `.stop`, `.help`.
8. Polishing: table formatting, error messages, README.

Keep code concise, avoid premature abstractions. Focus on reliability and clarity of scheduling loop.
