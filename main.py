"""Live Office Pixel Canvas — an r/place style collaboration board.

FastAPI + native WebSockets, in-memory 128x128 grid with per-pixel
attribution, event history, delta + cursor broadcasts, 1-click stamps,
floating emoji reactions, user-created rotating office polls, a real-time
breakroom chat, and a team notice board with thumbs-up, plus an admin reset
endpoint.
Canvas state auto-saves to canvas_state.json so it survives restarts.

Run:
    pip install -r requirements.txt
    uvicorn main:app --host 0.0.0.0 --port 8000

Admin reset:
    curl -X POST "http://localhost:8000/api/reset?key=hackathon123"
"""

from __future__ import annotations

import asyncio
import html
import itertools
import json
import logging
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

# --------------------------------------------------------------------------- config

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
SNAPSHOT_PATH = BASE_DIR / "canvas_state.json"

SIZE = 128
PIXEL_MIN_INTERVAL = 0.05      # anti-flood floor only — pixels have no cooldown
STAMP_COOLDOWN = 10.0         # seconds, per connection
DEMO_STAMP_MIN_INTERVAL = 0.30  # anti-flood floor for stamps in demo mode
CHAT_MIN_INTERVAL = 1.0       # seconds between chat lines per connection
CHAT_MAX_LEN = 200            # chat message character cap
CHAT_HISTORY_LIMIT = 100     # last N chat lines kept and sent to new users
VOTE_MIN_INTERVAL = 0.5       # seconds between poll votes per connection
POLL_CREATE_MIN_INTERVAL = 10.0  # per-connection spacing between created polls
POLL_OPTION_CAP = 4           # max options per poll
POLL_QUESTION_MAXLEN = 60     # poll question character cap
POLL_LABEL_MAXLEN = 24        # poll option label character cap
NOTICE_CREATE_MIN_INTERVAL = 5.0   # per-connection spacing between posted notices
NOTICE_LIKE_MIN_INTERVAL = 0.5     # seconds between notice likes per connection
NOTICE_MAX_COUNT = 30              # board keeps the most recent 30 notices
NOTICE_TITLE_MAXLEN = 50           # notice title character cap
NOTICE_BODY_MAXLEN = 180           # notice body character cap
NOTICE_COLORS = ("yellow", "blue", "pink", "green")
SNAPSHOT_INTERVAL = 5.0       # seconds between autosaves (only when dirty)
STATS_INTERVAL = 2.0          # seconds between stats broadcasts (only on change)
HISTORY_LIMIT = 30_000
MAX_MESSAGE_LEN = 2_048
FLUSH_INTERVAL = 0.05         # broadcast batch cadence (20 frames/sec)

# Override the default key with: PIXEL_ADMIN_KEY=<something> uvicorn main:app ...
ADMIN_KEY = os.environ.get("PIXEL_ADMIN_KEY", "hackathon123")

PALETTE: List[str] = [
    "#0f0f12",  #  0 ink black
    "#ffffff",  #  1 white
    "#ff3b30",  #  2 red
    "#ff9500",  #  3 orange
    "#ffd60a",  #  4 yellow
    "#7fdb00",  #  5 lime
    "#00a651",  #  6 green
    "#00c2c0",  #  7 teal
    "#29b6f6",  #  8 sky blue
    "#1e6fd9",  #  9 blue
    "#1b2c5a",  # 10 navy
    "#8e6ed8",  # 11 purple
    "#e6398f",  # 12 magenta
    "#ff7aa2",  # 13 pink
    "#8d6e4b",  # 14 coffee brown
    "#8a8f98",  # 15 gray
]

DEPARTMENTS = ("Engineering", "Design", "Product", "Ops", "Sales")

# Quick-reaction bar (zero cooldown, broadcast as-is, never persisted)
REACT_EMOJIS = ("🔥", "❤️", "😂", "👏", "☕")

STAMPS: Dict[str, List[str]] = {
    # "." = transparent slot, 0-9 / a-f = palette index
    "coffee": [
        ".1.1.",   # steam wisps
        "11111",   # rim
        ".eee1",   # mug + handle
        ".eee1",   # mug + handle
        ".111.",   # base
    ],
    "duck": [
        "...44",
        "..404",
        "44443",
        "44144",
        ".444.",
    ],
    "fire": [
        ".1.1.",
        "11411",
        "14441",
        ".343.",
        "..3..",
    ],
    "heart": [
        ".2.2.",
        "22222",
        "22222",
        ".222.",
        "..2..",
    ],
    "rocket": [
        "..1..",   # nose
        ".101.",   # body with porthole
        ".111.",   # body
        "11.11",   # fins
        "..3..",   # flame
    ],
}
for _name, _rows in STAMPS.items():
    if len(_rows) != 5 or any(len(_row) != 5 for _row in _rows):
        raise RuntimeError(f"stamp '{_name}' must be a 5x5 bitmap")
    for _row in _rows:
        for _ch in _row:
            if _ch not in ".0123456789abcdef":
                raise RuntimeError(f"stamp '{_name}' has a bad cell '{_ch}'")

PROMPTS: List[str] = [
    "Friday Lunch Cravings",
    "Build a Tiny City",
    "Office Mascot Battle",
    "Pixel Your Dream Desk",
    "The Company Flag",
    "Retro Video Game Level",
    "Draw Your Favorite Bug",
    "Monument of Productivity",
    "Whiteboard Gone Wild",
    "Team Coffee Ratings",
    "Easter Egg Hunt Floor",
    "Pixel Art Your Dream Vacation",
]

NICK_ADJECTIVES = (
    "Turbo", "Pixel", "Spicy", "Midnight", "Frosted", "Dusty", "Glowing",
    "Bubbly", "Jumbo", "Quantum", "Sneaky", "Mellow", "Funky", "Neon",
)
NICK_ANIMALS = (
    "Panda", "Rocket", "Penguin", "Coffee", "Otter", "Bee", "Cat",
    "Mango", "Fox", "Duck", "Snail", "Moon", "Fish", "Pixie",
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("pixel-canvas")

# --------------------------------------------------------------------------- state


def _blank_canvas() -> List[List[Optional[Dict[str, Any]]]]:
    return [[None for _ in range(SIZE)] for _ in range(SIZE)]


canvas: List[List[Optional[Dict[str, Any]]]] = _blank_canvas()
history: List[List[Any]] = []      # compact rows: [t, x, y, color, author, dept]
dirty = False
_uids = itertools.count(1)
conns: Dict[int, Dict[str, Any]] = {}
_last_stats: Dict[str, int] = {"users": -1, "pixels": -1}

# Office polls are created by users at runtime (never boot-seeded, never persisted).
polls: List[Dict[str, Any]] = []   # each: {id, question, options, voters}
_poll_ids = itertools.count(1)

chat_log: "deque[Dict[str, Any]]" = deque(maxlen=CHAT_HISTORY_LIMIT)  # last N breakroom lines
_chat_ids = itertools.count(1)

# Office notice board: user-pinned sticky notes (persisted in the snapshot, cleared by reset).
notices: List[Dict[str, Any]] = []   # each: {id, title, body, color, author, dept, likes, likers, timestamp}
_notice_ids = itertools.count(1)


def sanitize_nick(raw: str) -> str:
    cleaned = "".join(ch for ch in raw[:32] if ch.isprintable() and ch not in "<>").strip()
    return cleaned[:20]


def random_nick() -> str:
    return f"{random.choice(NICK_ADJECTIVES)} {random.choice(NICK_ANIMALS)}"


def normalize_dept(raw: str) -> str:
    cleaned = raw.strip()
    return cleaned if cleaned in DEPARTMENTS else "Ops"


def sanitize_chat(raw: str) -> str:
    """Chat lines: printable chars, HTML-escaped for safe rendering, capped."""
    cleaned = "".join(ch for ch in raw[:256] if ch.isprintable()).strip()
    return html.escape(cleaned[:CHAT_MAX_LEN], quote=True)


def sanitize_poll_text(raw: str, cap: int) -> str:
    """Poll questions and option labels: printable, no angle brackets, capped."""
    cleaned = "".join(ch for ch in raw[:128] if ch.isprintable() and ch not in "<>").strip()
    return cleaned[:cap]


def sanitize_notice(raw: str, cap: int) -> str:
    """Notice titles and bodies: printable chars, HTML-escaped for safe rendering, capped."""
    cleaned = "".join(ch for ch in raw[:400] if ch.isprintable()).strip()
    return html.escape(cleaned[:cap], quote=True)


def as_int(value: Any) -> Optional[int]:
    """Only accept real integers (bools excluded)."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def as_num(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def pixel_count() -> int:
    return sum(1 for row in canvas for cell in row if cell is not None)


def mark_dirty() -> None:
    global dirty
    dirty = True


# --------------------------------------------------------------------------- hub

class Hub:
    """Batched broadcaster: flushes pending events as one frame, ~20/sec."""

    def __init__(self) -> None:
        self.pending: List[Dict[str, Any]] = []
        self.g_lock = asyncio.Lock()

    def publish(self, event: Dict[str, Any]) -> None:
        self.pending.append(event)

    async def run(self) -> None:
        while True:
            await asyncio.sleep(FLUSH_INTERVAL)
            async with self.g_lock:
                batch, self.pending = self.pending, []
            if batch:
                await self._send_batch(batch)

    async def _send_batch(self, batch: List[Dict[str, Any]]) -> None:
        targets = list(conns.values())
        if not targets:
            return
        frame = json.dumps({"type": "sync", "events": batch}, separators=(",", ":"))
        results = await asyncio.gather(
            *(self._send_text(conn, frame) for conn in targets),
            return_exceptions=True,
        )
        for conn, result in zip(targets, results):
            if isinstance(result, BaseException):
                conns.pop(conn["uid"], None)

    @staticmethod
    async def _send_text(conn: Dict[str, Any], text: str) -> None:
        async with conn["send_lock"]:
            await conn["ws"].send_text(text)


async def send_to(conn: Dict[str, Any], payload: Dict[str, Any], ) -> bool:
    """Send a personalized frame straight to one connection (init, cooldown...)."""
    text = json.dumps(payload, separators=(",", ":"))
    try:
        async with conn["send_lock"]:
            await conn["ws"].send_text(text)
        return True
    except Exception:
        conns.pop(conn["uid"], None)
        return False


hub = Hub()

# --------------------------------------------------------------------------- persistence


def _snapshot_payload() -> Dict[str, Any]:
    pixels = []
    for y in range(SIZE):
        for x in range(SIZE):
            cell = canvas[y][x]
            if cell is not None:
                pixels.append([x, y, cell["c"], cell["a"], cell["d"], cell["t"]])
    return {
        "version": 1,
        "size": SIZE,
        "palette": PALETTE,
        "pixels": pixels,
        "history": history[-HISTORY_LIMIT:],
        "notices": [public_notice(n) for n in notices],
    }


def save_snapshot() -> None:
    payload = _snapshot_payload()
    tmp = SNAPSHOT_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, separators=(",", ":")))
    os.replace(tmp, SNAPSHOT_PATH)


def load_snapshot() -> None:
    global _notice_ids
    if not SNAPSHOT_PATH.exists():
        return
    try:
        data = json.loads(SNAPSHOT_PATH.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("ignoring unreadable snapshot (%s)", exc)
        return
    loaded = 0
    for rec in data.get("pixels", []):
        try:
            x, y, c, a, d, t = rec
        except (TypeError, ValueError):
            continue
        if not (
            isinstance(x, int) and isinstance(y, int) and isinstance(c, int)
            and 0 <= x < SIZE and 0 <= y < SIZE and 0 <= c < len(PALETTE)
        ):
            continue
        canvas[y][x] = {
            "c": c,
            "a": str(a)[:20],
            "d": str(d)[:16],
            "t": int(t),
        }
        loaded += 1
    for rec in data.get("history", []):
        try:
            t, x, y, c, a, d = rec
        except (TypeError, ValueError):
            continue
        history.append([int(t), x, y, c, str(a)[:20], str(d)[:16]])
    del history[: max(0, len(history) - HISTORY_LIMIT)]
    max_notice_id = 0
    for rec in data.get("notices", []):
        try:
            notice_id = int(rec["id"])
            title = str(rec["title"])
            body = str(rec.get("body", ""))
            color = str(rec.get("color", "yellow"))
            likes = int(rec.get("likes", 0))
            author = str(rec.get("author", ""))
            dept = str(rec.get("dept", ""))
            timestamp = int(rec.get("timestamp", 0))
        except (KeyError, TypeError, ValueError):
            continue
        max_notice_id = max(max_notice_id, notice_id)
        notices.append(
            {
                "id": notice_id,
                "title": title[:NOTICE_TITLE_MAXLEN],
                "body": body[:NOTICE_BODY_MAXLEN],
                "color": color if color in NOTICE_COLORS else "yellow",
                "author": sanitize_nick(author),
                "dept": normalize_dept(dept),
                "likes": max(0, likes),
                "likers": set(),              # uids are not stable across restarts
                "timestamp": timestamp,
            }
        )
    del notices[: max(0, len(notices) - NOTICE_MAX_COUNT)]
    if max_notice_id:
        _notice_ids = itertools.count(max_notice_id + 1)   # keep ids unique across restarts
    logger.info("restored %s pixels and %s events from %s", loaded, len(history), SNAPSHOT_PATH.name)


async def autosave_loop() -> None:
    global dirty
    while True:
        await asyncio.sleep(SNAPSHOT_INTERVAL)
        if not dirty:
            continue
        dirty = False
        try:
            await asyncio.to_thread(save_snapshot)
        except OSError as exc:
            dirty = True
            logger.error("autosave failed: %s", exc)


async def stats_loop() -> None:
    while True:
        await asyncio.sleep(STATS_INTERVAL)
        stats = {"users": len(conns), "pixels": pixel_count()}
        if stats != _last_stats:
            _last_stats.update(stats)
            hub.publish({"type": "stats", **stats})


# --------------------------------------------------------------------------- core actions


def apply_pixel(x: int, y: int, color: int, author: str, dept: str, ts: int) -> None:
    """Paint one pixel, append to history, broadcast the delta."""
    canvas[y][x] = {"c": color, "a": author, "d": dept, "t": ts}
    history.append([ts, x, y, color, author, dept])
    if len(history) > HISTORY_LIMIT:
        del history[: len(history) - HISTORY_LIMIT]
    mark_dirty()
    hub.publish(
        {"type": "pixel", "x": x, "y": y, "color": color, "author": author, "dept": dept, "t": ts}
    )


def reset_canvas() -> None:
    global canvas, history, polls, notices
    canvas = _blank_canvas()
    history = []
    polls = []                      # polls are user-created; reset clears them all
    hub.publish({"type": "polls_state", "polls": [public_poll(p) for p in polls]})
    notices = []                    # the board starts fresh too
    hub.publish({"type": "notices_update", "notices": [public_notice(n) for n in notices]})
    mark_dirty()
    hub.publish({"type": "reset", "t": int(time.time())})
    try:
        save_snapshot()
    except OSError as exc:
        logger.error("reset save failed: %s", exc)


# --------------------------------------------------------------------------- ws message handlers


def handle_pixel(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    x = as_int(msg.get("x"))
    y = as_int(msg.get("y"))
    color = as_int(msg.get("c"))
    if x is None or y is None or color is None:
        return
    if not (0 <= x < SIZE and 0 <= y < SIZE and 0 <= color < len(PALETTE)):
        return
    now = time.monotonic()
    if now - conn["last_pixel"] < PIXEL_MIN_INTERVAL:   # anti-flood floor only
        return
    conn["last_pixel"] = now
    apply_pixel(x, y, color, conn["nick"], conn["dept"], int(time.time()))


async def handle_stamp(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    name = msg.get("s")
    rows = STAMPS.get(name) if isinstance(name, str) else None
    if rows is None:
        return
    cx = as_int(msg.get("x"))
    cy = as_int(msg.get("y"))
    if cx is None or cy is None or not (0 <= cx < SIZE and 0 <= cy < SIZE):
        return
    now = time.monotonic()
    if conn["demo"]:
        if now - conn["last_stamp"] < DEMO_STAMP_MIN_INTERVAL:  # anti-flood only
            return
        conn["last_stamp"] = now
    else:
        remaining = conn["last_stamp"] + STAMP_COOLDOWN - now
        if remaining > 0:
            await send_to(conn, {"type": "cooldown", "kind": "stamp", "wait": round(remaining, 2)})
            return
        conn["last_stamp"] = now
    ts = int(time.time())
    for dy in range(-2, 3):
        for dx in range(-2, 3):
            x, y = cx + dx, cy + dy
            if 0 <= x < SIZE and 0 <= y < SIZE:
                ch = rows[dy + 2][dx + 2]
                if ch != ".":
                    apply_pixel(x, y, int(ch, 16), conn["nick"], conn["dept"], ts)


def handle_cursor(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    now = time.monotonic()
    x, y = msg.get("x"), msg.get("y")
    if x is None:
        hub.publish({"type": "cursor", "id": conn["uid"], "nickname": "", "dept": "", "x": None, "y": None})
        conn["last_cursor"] = 0.0
        return
    xf, yf = as_num(x), as_num(y)
    if xf is None or yf is None:
        return
    if now - conn.get("last_cursor", 0.0) < 0.08:           # server-side throttle
        return
    conn["last_cursor"] = now
    hub.publish(
        {
            "type": "cursor",
            "id": conn["uid"],
            "nickname": conn["nick"],
            "dept": conn["dept"],
            "x": round(xf, 2),
            "y": round(yf, 2),
        }
    )


def handle_reaction(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """Zero-cooldown floating emoji reaction — broadcast, never persisted."""
    emoji = msg.get("emoji")
    if emoji not in REACT_EMOJIS:
        return
    x = as_num(msg.get("x"))
    y = as_num(msg.get("y"))
    if x is None or y is None:
        return
    hub.publish({"type": "reaction", "emoji": emoji, "x": round(x, 2), "y": round(y, 2)})


def public_poll(poll: Dict[str, Any]) -> Dict[str, Any]:
    """Client-facing poll payload (vote tally only, never the voters map)."""
    return {
        "id": poll["id"],
        "question": poll["question"],
        "options": [
            {"id": o["id"], "label": o["label"], "votes": o["votes"]}
            for o in poll["options"]
        ],
    }


def handle_create_poll(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """Any user can create a 2-4 option poll; everyone sees it rotate."""
    question = sanitize_poll_text(str(msg.get("question", "")), POLL_QUESTION_MAXLEN)
    if not question:
        return
    raw = msg.get("options")
    if not isinstance(raw, list):
        return
    labels = [sanitize_poll_text(str(item), POLL_LABEL_MAXLEN) for item in raw]
    labels = [label for label in labels if label]
    if not 2 <= len(labels) <= POLL_OPTION_CAP:
        return
    now = time.monotonic()
    if not conn["demo"] and conn["last_poll_created"] is not None:
        if now - conn["last_poll_created"] < POLL_CREATE_MIN_INTERVAL:
            logger.info("poll create throttled @%s", conn["nick"])
            return
    conn["last_poll_created"] = now
    poll = {
        "id": next(_poll_ids),
        "question": question,
        "options": [{"id": i, "label": label, "votes": 0} for i, label in enumerate(labels)],
        "voters": {},
    }
    polls.append(poll)
    logger.info(
        "poll #%s created by @%s [%s]: %s [%s]",
        poll["id"], conn["nick"], conn["dept"], question, " | ".join(labels),
    )
    hub.publish({"type": "poll_created", "poll": public_poll(poll)})


def handle_poll_vote(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """One vote per user per poll — switching options moves the vote, it doesn't double."""
    poll_id = as_int(msg.get("pollId"))
    option_id = as_int(msg.get("optionId"))
    if poll_id is None or option_id is None:
        return
    poll = next((p for p in polls if p["id"] == poll_id), None)
    if poll is None:
        return
    option = next((o for o in poll["options"] if o["id"] == option_id), None)
    if option is None:
        return
    now = time.monotonic()
    if now - conn["last_vote"] < VOTE_MIN_INTERVAL:
        return
    conn["last_vote"] = now
    voters = poll["voters"]
    prev = voters.get(conn["uid"])
    if prev == option_id:
        return                      # unchanged: nothing new to broadcast
    if prev is not None:            # moved their vote: take it off the old option
        old = next((o for o in poll["options"] if o["id"] == prev), None)
        if old is not None:
            old["votes"] = max(0, old["votes"] - 1)
    voters[conn["uid"]] = option_id
    option["votes"] += 1
    logger.info("poll vote @%s [%s] — %s: %s",
                conn["nick"], conn["dept"], poll["question"], option["label"])
    hub.publish({"type": "poll_update", "poll": public_poll(poll)})


def handle_chat_message(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """Breakroom chat: log to console, keep the last 100 in memory, broadcast
    {type:"chat_message", id, nickname, dept, text, timestamp} to ALL clients."""
    text = sanitize_chat(str(msg.get("text", "")))
    if not text:
        return
    now = time.monotonic()
    if now - conn["last_chat"] < CHAT_MIN_INTERVAL:
        return
    conn["last_chat"] = now
    event = {
        "type": "chat_message",
        "id": next(_chat_ids),
        "nickname": conn["nick"],
        "dept": conn["dept"],
        "text": text,
        "timestamp": int(time.time() * 1000),
    }
    chat_log.append(event)
    logger.info("chat #%s @%s [%s]: %s", event["id"], conn["nick"], conn["dept"], text)
    hub.publish(event)


def public_notice(notice: Dict[str, Any]) -> Dict[str, Any]:
    """Client-facing notice payload (like tally only, never the likers set)."""
    return {
        "id": notice["id"],
        "title": notice["title"],
        "body": notice["body"],
        "color": notice["color"],
        "author": notice["author"],
        "dept": notice["dept"],
        "likes": notice["likes"],
        "timestamp": notice["timestamp"],
    }


def publish_notices() -> None:
    """Broadcast the current board as {type:"notices_update", notices} to ALL clients."""
    hub.publish({"type": "notices_update", "notices": [public_notice(n) for n in notices]})


def handle_create_notice(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """Any user pins a sticky note; everyone sees the refreshed board."""
    title = sanitize_notice(str(msg.get("title", "")), NOTICE_TITLE_MAXLEN)
    if not title:
        return
    body = sanitize_notice(str(msg.get("body", "")), NOTICE_BODY_MAXLEN)
    color = msg.get("color")
    color = color if isinstance(color, str) and color in NOTICE_COLORS else "yellow"
    now = time.monotonic()
    if not conn["demo"] and conn["last_notice_created"] is not None:
        if now - conn["last_notice_created"] < NOTICE_CREATE_MIN_INTERVAL:
            logger.info("notice create throttled @%s", conn["nick"])
            return
    conn["last_notice_created"] = now
    notices.append(
        {
            "id": next(_notice_ids),
            "title": title,
            "body": body,
            "color": color,
            "author": conn["nick"],
            "dept": conn["dept"],
            "likes": 0,
            "likers": set(),
            "timestamp": int(time.time() * 1000),
        }
    )
    del notices[: max(0, len(notices) - NOTICE_MAX_COUNT)]   # keep the freshest 30
    mark_dirty()
    logger.info(
        "notice #%s pinned by @%s [%s]: %s", notices[-1]["id"], conn["nick"], conn["dept"], title
    )
    publish_notices()


def handle_like_notice(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    """One thumb per user per notice — counter only ever goes up."""
    notice_id = as_int(msg.get("id"))
    if notice_id is None:
        return
    notice = next((n for n in notices if n["id"] == notice_id), None)
    if notice is None:
        return
    now = time.monotonic()
    if now - conn["last_notice_like"] < NOTICE_LIKE_MIN_INTERVAL:
        return
    conn["last_notice_like"] = now
    if conn["uid"] in notice["likers"]:
        return                      # already liked: nothing new to broadcast
    notice["likers"].add(conn["uid"])
    notice["likes"] += 1
    mark_dirty()
    logger.info("notice #%s liked by @%s [%s]", notice_id, conn["nick"], conn["dept"])
    publish_notices()


def handle_rename(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    nick = sanitize_nick(str(msg.get("nickname", "")))
    dept = normalize_dept(str(msg.get("dept", "")))
    if nick:
        conn["nick"] = nick
    if msg.get("dept"):
        conn["dept"] = dept
    hub.publish({"type": "meta", "id": conn["uid"], "nickname": conn["nick"], "dept": conn["dept"]})


async def handle_ping(conn: Dict[str, Any], msg: Dict[str, Any]) -> None:
    await send_to(conn, {"type": "pong", "t": msg.get("t")})


# --------------------------------------------------------------------------- lifespan


@asynccontextmanager
async def lifespan(_: FastAPI):
    load_snapshot()
    if SNAPSHOT_PATH.exists():
        logger.info(
            "canvas ready: %s pixels, %s events, %s users soon",
            pixel_count(), len(history), len(conns),
        )
    tasks = [
        asyncio.create_task(hub.run()),
        asyncio.create_task(autosave_loop()),
        asyncio.create_task(stats_loop()),
    ]
    yield
    for task in tasks:
        task.cancel()
    for task in tasks:
        with suppress(asyncio.CancelledError):
            await task
    if dirty:
        try:
            save_snapshot()
        except OSError as exc:
            logger.error("final save failed: %s", exc)


app = FastAPI(title="Live Office Pixel Canvas", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def root() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


# --------------------------------------------------------------------------- http api


@app.get("/api/ping")
async def api_ping() -> Dict[str, Any]:
    return {"ok": True, "users": len(conns), "pixels": pixel_count()}


@app.get("/api/history")
async def api_history(limit: int = Query(HISTORY_LIMIT, ge=1, le=HISTORY_LIMIT)) -> Dict[str, Any]:
    events = history[-limit:]
    # expand compact rows into the same shape as broadcast deltas
    expanded = [
        {"type": "pixel", "t": t, "x": x, "y": y, "color": c, "author": a, "dept": d}
        for t, x, y, c, a, d in events
    ]
    return {"count": len(history), "returned": len(expanded), "events": expanded}


@app.get("/api/prompts")
async def api_prompts() -> Dict[str, Any]:
    return {"prompts": PROMPTS}


@app.post("/api/reset")
async def api_reset(key: str = Query("", description="admin key")) -> Dict[str, Any]:
    if key != ADMIN_KEY:
        raise HTTPException(status_code=403, detail="invalid admin key")
    reset_canvas()
    return {"reset": True}


# --------------------------------------------------------------------------- websocket

DISPATCH = {
    "pixel": handle_pixel,
    "stamp": handle_stamp,
    "cursor": handle_cursor,
    "reaction": handle_reaction,
    "create_poll": handle_create_poll,
    "poll_vote": handle_poll_vote,
    "chat_message": handle_chat_message,
    "create_notice": handle_create_notice,
    "like_notice": handle_like_notice,
    "rename": handle_rename,
    "ping": handle_ping,
}


@app.websocket("/ws")
async def ws_endpoint(
    ws: WebSocket,
    nick: str = Query("", max_length=32),
    dept: str = Query("", max_length=32),
    demo: bool = Query(False),
) -> None:
    await ws.accept()
    uid = next(_uids)
    conn: Dict[str, Any] = {
        "uid": uid,
        "ws": ws,
        "nick": sanitize_nick(nick) or random_nick(),
        "dept": normalize_dept(dept),
        "demo": demo,
        "send_lock": asyncio.Lock(),
        "last_pixel": 0.0,
        "last_stamp": 0.0,
        "last_cursor": 0.0,
        "last_vote": 0.0,
        "last_chat": 0.0,
        "last_poll_created": None,
        "last_notice_created": None,
        "last_notice_like": 0.0,
    }
    conns[uid] = conn
    try:
        pixels = [
            [x, y, cell["c"], cell["a"], cell["d"], cell["t"]]
            for y in range(SIZE)
            for x in range(SIZE)
            if (cell := canvas[y][x]) is not None
        ]
        awaited = await send_to(
            conn,
            {
                "type": "init",
                "id": uid,
                "size": SIZE,
                "demo": demo,
                "stampCooldown": STAMP_COOLDOWN,
                "historyEvents": len(history),
                "users": len(conns),
                "nickname": conn["nick"],
                "dept": conn["dept"],
                "palette": PALETTE,
                "departments": list(DEPARTMENTS),
                "stamps": STAMPS,
                "reactions": list(REACT_EMOJIS),
                "polls": [public_poll(p) for p in polls],
                "chatHistory": list(chat_log),
                "notices": [public_notice(n) for n in notices],
                "pixels": pixels,
            },
        )
        if not awaited:
            raise WebSocketDisconnect(code=1012)
        del pixels
        hub.publish({"type": "join", "id": uid, "nickname": conn["nick"], "dept": conn["dept"]})
        while True:
            raw = await ws.receive_text()
            if len(raw) > MAX_MESSAGE_LEN:
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            handler = DISPATCH.get(msg.get("type"))
            if handler is None:
                continue
            try:
                if asyncio.iscoroutinefunction(handler):
                    await handler(conn, msg)
                else:
                    handler(conn, msg)
            except ConnectionError:
                raise WebSocketDisconnect(code=1012)
    except WebSocketDisconnect as exc:
        logger.debug("client %s disconnected (%s)", uid, exc.code)
    finally:
        conns.pop(uid, None)
        hub.publish({"type": "leave", "id": uid})


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=8000)
