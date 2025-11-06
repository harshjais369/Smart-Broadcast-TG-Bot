import asyncio
import logging
import math
import os
import sys
import shlex
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set

from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.errors import (
    ChannelPrivateError,
    ChatAdminRequiredError,
    ChatRestrictedError,
    ChatWriteForbiddenError,
    FloodWaitError,
    PeerIdInvalidError,
    SlowModeWaitError,
    UserBannedInChannelError,
)
from telethon.sessions import StringSession


@dataclass
class Broadcast:
    id: int
    message: str
    start: datetime
    end: datetime
    interval: timedelta
    next_run: datetime
    targets: List[int]
    sent_counts: Dict[int, int] = field(default_factory=dict)
    total_cycles: int = 0
    status: str = "scheduled"
    created_at: datetime = field(default_factory=lambda: datetime.now())
    last_error: Optional[str] = None
    task: Optional[asyncio.Task] = None
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    completed_cycles: int = 0


BROADCASTS: Dict[int, Broadcast] = {}
BROADCAST_SEQ: int = 0
ACTIVE_TASKS: Set[asyncio.Task] = set()
REGISTRY_LOCK = asyncio.Lock()

GROUP_TARGETS: List[int] = []
GROUP_TARGETS_UPDATED_AT: Optional[datetime] = None
GROUP_TARGETS_LOCK = asyncio.Lock()

LOGGER = logging.getLogger("broadcast")


def load_environment() -> TelegramClient:
    load_dotenv()
    api_id = os.getenv("API_ID")
    api_hash = os.getenv("API_HASH")
    session_string = os.getenv("SESSION_STRING")

    if not api_id or not api_hash or not session_string:
        missing = [name for name, value in (("API_ID", api_id), ("API_HASH", api_hash), ("SESSION_STRING", session_string)) if not value]
        sys.exit(f"Missing environment variables: {', '.join(missing)}")

    try:
        api_id_int = int(api_id)
    except ValueError:
        sys.exit("API_ID must be an integer")

    client = TelegramClient(StringSession(session_string), api_id_int, api_hash)
    return client


def parse_time_point(value: str, reference: datetime, start_reference: Optional[datetime] = None) -> datetime:
    value = value.strip()
    base_for_relative = start_reference or reference

    if not value:
        raise ValueError("Empty time value")

    if value.startswith("+"):
        delta = parse_duration(value[1:])
        return base_for_relative + delta

    if value.lower() == "now":
        return reference

    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M")
    except ValueError as exc:
        raise ValueError("Time must be 'now', '+<int><unit>', or ISO 'YYYY-MM-DDTHH:MM'") from exc


def parse_duration(value: str) -> timedelta:
    cleaned = value.strip().lower()
    if cleaned.startswith("+"):
        cleaned = cleaned[1:]

    if not cleaned:
        raise ValueError("Duration cannot be empty")

    unit = cleaned[-1]
    if unit not in {"s", "m", "h", "d"}:
        raise ValueError("Duration must end with s, m, h, or d")

    try:
        amount = int(cleaned[:-1])
    except ValueError as exc:
        raise ValueError("Duration must start with an integer") from exc

    if amount <= 0:
        raise ValueError("Duration must be positive")

    seconds_map = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    return timedelta(seconds=amount * seconds_map[unit])


def compute_total_cycles(start: datetime, end: datetime, interval: timedelta) -> int:
    if interval.total_seconds() <= 0:
        return 0
    total = math.floor((end - start) / interval) + 1
    return max(total, 0)


async def discover_group_targets(client: TelegramClient) -> List[int]:
    targets: List[int] = []
    async for dialog in client.iter_dialogs():
        if dialog.is_group:
            targets.append(dialog.id)
    return targets


async def update_group_targets(client: TelegramClient) -> List[int]:
    targets = await discover_group_targets(client)
    async with GROUP_TARGETS_LOCK:
        global GROUP_TARGETS, GROUP_TARGETS_UPDATED_AT  # pylint: disable=global-statement
        GROUP_TARGETS = list(targets)
        GROUP_TARGETS_UPDATED_AT = datetime.now()
    return targets


async def collect_group_targets(client: TelegramClient) -> List[int]:
    async with GROUP_TARGETS_LOCK:
        if GROUP_TARGETS:
            return list(GROUP_TARGETS)
    return await update_group_targets(client)


async def prune_group_target(chat_id: int) -> None:
    async with GROUP_TARGETS_LOCK:
        global GROUP_TARGETS, GROUP_TARGETS_UPDATED_AT  # pylint: disable=global-statement
        if chat_id in GROUP_TARGETS:
            GROUP_TARGETS = [gid for gid in GROUP_TARGETS if gid != chat_id]
            GROUP_TARGETS_UPDATED_AT = datetime.now()


def drop_broadcast_target(broadcast: Broadcast, chat_id: int) -> None:
    if chat_id in broadcast.targets:
        broadcast.targets = [gid for gid in broadcast.targets if gid != chat_id]
    broadcast.sent_counts.pop(chat_id, None)


def clamp_interval(interval: timedelta) -> timedelta:
    minimum = timedelta(seconds=5)
    if interval < minimum:
        return minimum
    return interval


def format_queue(snapshot: List[Broadcast]) -> str:
    snapshot = sorted(snapshot, key=lambda b: b.id)
    if not snapshot:
        return "No broadcasts queued."
    lines: List[str] = []
    for item in snapshot:
        if item.status in {"completed", "stopped", "failed"}:
            next_run = "--"
        else:
            next_run = item.next_run.strftime("%Y-%m-%d %H:%M")
        cycle_text = f"{item.completed_cycles}/{item.total_cycles}" if item.total_cycles else "0/0"
        message_preview = item.message.strip().replace("\n", " ")
        if len(message_preview) > 40:
            message_preview = message_preview[:37] + '...'
        lines.extend([
            f"**ID:** {item.id}",
            f"**Status:** {item.status}",
            f"**Next Run:** {next_run}",
            f"**Cycles:** {cycle_text}",
            f"**Groups:** {len(item.targets)}",
            f"**Message:** {message_preview}",
            "",
        ])
    return "\n".join(lines).rstrip()


async def send_to_target(client: TelegramClient, broadcast: Broadcast, chat_id: int) -> None:
    while not broadcast.cancel_event.is_set():
        if datetime.now() > broadcast.end:
            return
        try:
            await client.send_message(chat_id, broadcast.message)
            broadcast.sent_counts[chat_id] = broadcast.sent_counts.get(chat_id, 0) + 1
            await asyncio.sleep(1)
            return
        except FloodWaitError as flood:
            wait_seconds = max(flood.seconds, 1)
            LOGGER.warning("FloodWaitError for chat %s: sleeping %s seconds", chat_id, wait_seconds)
            try:
                await asyncio.wait_for(broadcast.cancel_event.wait(), timeout=wait_seconds)
            except asyncio.TimeoutError:
                continue
        except SlowModeWaitError as slow:
            await prune_group_target(chat_id)
            drop_broadcast_target(broadcast, chat_id)
            wait_seconds = max(slow.seconds, 1)
            broadcast.last_error = f"SlowModeWaitError({wait_seconds}s) for chat {chat_id}"
            LOGGER.info("Removed chat %s due to slow mode wait (%s seconds)", chat_id, wait_seconds)
            return
        except (ChatWriteForbiddenError, ChannelPrivateError, ChatAdminRequiredError, ChatRestrictedError) as exc:
            await prune_group_target(chat_id)
            drop_broadcast_target(broadcast, chat_id)
            broadcast.last_error = f"{type(exc).__name__} for chat {chat_id}"
            LOGGER.info("Removed chat %s from targets due to %s", chat_id, type(exc).__name__)
            return
        except UserBannedInChannelError as exc:
            await prune_group_target(chat_id)
            drop_broadcast_target(broadcast, chat_id)
            broadcast.last_error = f"{type(exc).__name__} for chat {chat_id}"
            LOGGER.info("Removed chat %s from targets due to user ban", chat_id)
            return
        except PeerIdInvalidError as exc:
            await prune_group_target(chat_id)
            drop_broadcast_target(broadcast, chat_id)
            broadcast.last_error = f"{type(exc).__name__} for chat {chat_id}"
            LOGGER.info("Removed chat %s from targets due to invalid peer", chat_id)
            return
        except Exception as exc:  # pylint: disable=broad-except
            broadcast.last_error = str(exc)
            LOGGER.exception("Unexpected error sending to chat %s", chat_id)
            return


async def broadcast_worker(client: TelegramClient, broadcast_id: int) -> None:
    try:
        while True:
            async with REGISTRY_LOCK:
                broadcast = BROADCASTS.get(broadcast_id)
            if not broadcast:
                return

            if broadcast.cancel_event.is_set():
                broadcast.status = "stopped"
                break

            now = datetime.now()
            if broadcast.next_run > broadcast.end:
                broadcast.status = "completed"
                break

            wait_seconds = (broadcast.next_run - now).total_seconds()
            if wait_seconds > 0:
                try:
                    await asyncio.wait_for(broadcast.cancel_event.wait(), timeout=wait_seconds)
                    continue
                except asyncio.TimeoutError:
                    pass

            broadcast.status = "running"

            for chat_id in list(broadcast.targets):
                if broadcast.cancel_event.is_set() or broadcast.next_run > broadcast.end:
                    break
                await send_to_target(client, broadcast, chat_id)

            broadcast.completed_cycles += 1
            broadcast.next_run = broadcast.next_run + broadcast.interval

            if broadcast.cancel_event.is_set():
                broadcast.status = "stopped"
                break

            if broadcast.next_run > broadcast.end:
                broadcast.status = "completed"
                break

            broadcast.status = "scheduled"
    except Exception as exc:  # pylint: disable=broad-except
        async with REGISTRY_LOCK:
            broadcast = BROADCASTS.get(broadcast_id)
        if broadcast:
            broadcast.status = "failed"
            broadcast.last_error = str(exc)
        LOGGER.exception("Broadcast %s failed", broadcast_id)
    finally:
        current_task = asyncio.current_task()
        async with REGISTRY_LOCK:
            broadcast = BROADCASTS.get(broadcast_id)
            if broadcast:
                broadcast.task = None
            if current_task:
                ACTIVE_TASKS.discard(current_task)


async def handle_broadcast_command(event, client: TelegramClient):
    global BROADCAST_SEQ  # pylint: disable=global-statement

    now = datetime.now()
    body = event.raw_text[len(".broadcast"):].strip()
    if not body:
        await event.reply("Usage: .broadcast <message> --from <start> --to <end> [--every <interval>]")
        return

    lexer = shlex.shlex(body, posix=True)
    lexer.whitespace_split = True
    tokens = list(lexer)
    message_tokens: List[str] = []
    idx = 0
    while idx < len(tokens) and not tokens[idx].startswith("--"):
        message_tokens.append(tokens[idx])
        idx += 1

    message = " ".join(message_tokens).strip()
    if not message and event.is_reply:
        reply_message = await event.get_reply_message()
        if reply_message and reply_message.message:
            message = reply_message.message.strip()

    if not message:
        await event.reply("Broadcast message cannot be empty.")
        return

    params: Dict[str, str] = {}
    while idx < len(tokens):
        key = tokens[idx]
        if not key.startswith("--"):
            await event.reply(f"Unexpected token '{tokens[idx]}'")
            return
        if idx + 1 >= len(tokens) or tokens[idx + 1].startswith("--"):
            await event.reply(f"Flag {key} requires a value")
            return
        params[key] = tokens[idx + 1]
        idx += 2

    if "--from" not in params or "--to" not in params:
        await event.reply("Both --from and --to are required.")
        return

    try:
        start_time = parse_time_point(params["--from"], reference=now)
        end_time = parse_time_point(params["--to"], reference=now, start_reference=start_time if params["--to"].startswith("+") else None)
    except ValueError as exc:
        await event.reply(str(exc))
        return

    if start_time >= end_time:
        await event.reply("Start time must be before end time.")
        return

    if end_time <= now:
        await event.reply("End time must be in the future.")
        return

    interval_value = params.get("--every")
    if interval_value:
        try:
            interval = parse_duration(interval_value)
        except ValueError as exc:
            await event.reply(str(exc))
            return
    else:
        total_seconds = (end_time - start_time).total_seconds()
        auto_seconds = max(60, total_seconds / 10)
        interval = timedelta(seconds=auto_seconds)

    interval = clamp_interval(interval)

    next_run = start_time if start_time > now else now

    targets = await collect_group_targets(client)
    if not targets:
        await event.reply("No group targets found.")
        return

    total_cycles = compute_total_cycles(next_run, end_time, interval)

    async with REGISTRY_LOCK:
        BROADCAST_SEQ += 1
        broadcast_id = BROADCAST_SEQ
        broadcast = Broadcast(
            id=broadcast_id,
            message=message,
            start=start_time,
            end=end_time,
            interval=interval,
            next_run=next_run,
            targets=targets,
            total_cycles=total_cycles,
        )
        BROADCASTS[broadcast_id] = broadcast

        task = asyncio.create_task(broadcast_worker(client, broadcast_id), name=f"broadcast-{broadcast_id}")
        broadcast.task = task
        ACTIVE_TASKS.add(task)

    summary = (
        f"Broadcast #{broadcast_id} scheduled.\n"
        f"Groups: {len(targets)}\n"
        f"First run: {next_run.strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"Interval: {int(interval.total_seconds())}s\n"
        f"Cycles: {total_cycles}"
    )

    await event.reply(summary)


async def handle_queue_command(event):
    async with REGISTRY_LOCK:
        snapshot = list(BROADCASTS.values())
    await event.reply(format_queue(snapshot))


async def handle_refresh_command(event, client: TelegramClient):
    try:
        targets = await update_group_targets(client)
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.exception("Failed to refresh group cache")
        await event.reply(f"Failed to refresh groups: {exc}")
        return

    if not targets:
        await event.reply("Group cache refreshed but no groups were found.")
        return

    await event.reply(f"Group cache refreshed. {len(targets)} groups available.")


async def handle_stop_command(event):
    body = event.raw_text[len(".stop"):].strip()
    if not body:
        await event.reply("Usage: .stop <id>")
        return

    if not body.isdigit():
        await event.reply("Broadcast id must be an integer.")
        return

    broadcast_id = int(body)

    async with REGISTRY_LOCK:
        broadcast = BROADCASTS.get(broadcast_id)
        if broadcast:
            task = broadcast.task
            status = broadcast.status
            if status not in {"completed", "stopped", "failed"}:
                broadcast.cancel_event.set()
        else:
            task = None
            status = None

    if broadcast is None:
        await event.reply(f"Broadcast #{broadcast_id} not found.")
        return

    if status in {"completed", "stopped", "failed"}:
        await event.reply(f"Broadcast #{broadcast_id} is already {status}.")
        return

    if task:
        await task

    async with REGISTRY_LOCK:
        refreshed = BROADCASTS.get(broadcast_id)
        if refreshed and refreshed.status == "running":
            refreshed.status = "stopped"
        final_status = refreshed.status if refreshed else status
        completed = refreshed.completed_cycles if refreshed else 0
        total = refreshed.total_cycles if refreshed else 0

    await event.reply(
        f"Broadcast #{broadcast_id} {final_status}. Cycles completed: {completed}/{total}."
    )


async def handle_help_command(event):
    help_text = (
        "`Commands:\n"
        "  .broadcast <message> --from <start> --to <end> [--every <interval>]\n"
        "      start/end: now | +10m | 2025-10-04T14:30\n"
        "      interval: 30s | 5m | 1h (default max(60s, span/10))\n"
        "  .refresh\n"
        "  .queue\n"
        "  .stop <id>`"
    )
    await event.reply(help_text)


def is_command(event) -> bool:
    if not event.out or event.fwd_from or not event.raw_text:
        return False
    return event.raw_text.startswith('.')


async def on_new_message(event, client: TelegramClient):
    if not is_command(event):
        return

    text = event.raw_text
    command = text.split(maxsplit=1)[0][1:].lower()

    if command == "broadcast":
        await handle_broadcast_command(event, client)
    elif command == "queue":
        await handle_queue_command(event)
    elif command == "refresh":
        await handle_refresh_command(event, client)
    elif command == "stop":
        await handle_stop_command(event)
    elif command == "help":
        await handle_help_command(event)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    client = load_environment()

    @client.on(events.NewMessage(outgoing=True))
    async def _(event):  # pylint: disable=unused-variable
        await on_new_message(event, client)

    async with client:
        me = await client.get_me()
        LOGGER.info("Connected as %s", me.username or me.id)
        await client.run_until_disconnected()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        LOGGER.info("Shutting down")
