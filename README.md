# Live Office Pixel Canvas

An r/place style collaborative canvas for the office. FastAPI + native WebSockets
backend, single-file vanilla JS frontend (no build tools), dark mode by default.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

Then open http://localhost:8000

## Features

- 128x128 grid, per-pixel attribution (nickname, department, timestamp)
- No pixel cooldown — paint continuously and freely; 1-click 5x5 stamps keep a
  10-second cooldown (bypass for testing: open the page with `?demo=true`)
- Emoji reactions (🔥 ❤️ 😂 👏 ☕) — one tap floats up on everyone's canvas, zero cooldown
- Real-time breakroom chat (💬 panel, bottom-right) — press Enter or the 💬 button;
  server keeps the last 100 messages and replays them to new joiners, 200-char limit
  with HTML escaping, 1-second flood floor per connection
- Office notice board — sticky notes live on a "📌 Pinned Notices" strip directly
  under the header, always visible (no modal needed): compact cards show the title,
  a short body, the author/department and a 👍 button (one like per user, live
  counts), newest first with horizontal scroll; "Hide Notices ✕" collapses the
  strip to a tiny "📌 Show Notices (N)" pill in one click (preference remembered);
  "+ Post Notice" opens a compact composer — title (50 chars), details
  (180 chars) and a note color (yellow, blue, pink, green); the board keeps the
  most recent 30 notes and survives server restarts; admin reset wipes the board
- Live office polls at the top — anyone can create a 2–4 option poll ("+ Create
  Poll"); polls rotate automatically every 15s with Prev/Next arrows, and the
  "All Polls (N)" button opens a drawer listing every poll with live counts,
  percentage bars and 1 vote per user (switching options moves your vote).
  Polls start empty — no boot-seeded questions — and a 10s per-user create
  spacing (skipped in demo mode)
- 1-click 5x5 office stamps: Coffee Mug, Tiny Duck, Fire, Heart, Rocket
- Retro Web Audio SFX with mute toggle
- 8x crisp PNG download, live cursors, hover tooltips, rotating daily prompts
- Time-lapse replay of the full event history (`/api/history`)
- Canvas state auto-saves every few seconds to `canvas_state.json` (survives
  restarts; polls and chat history are in-memory only)

## Admin

```bash
curl -X POST "http://localhost:8000/api/reset?key=hackathon123"
```

The reset clears the canvas, event history, all polls and the notice board
(broadcast as live `polls_state` / `notices_update` frames). The breakroom chat
history is intentionally kept so conversations survive a canvas wipe.

The `demo=true` flag and the admin key can also be overridden with env vars:

```bash
PIXEL_ADMIN_KEY=s3cret uvicorn main:app --port 8000   # very secret ;)
```
