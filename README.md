# Aegis OS

An AI-native business operating system. Same job as Odoo — run your whole company from one place — but built around AI agents and one unified inbox instead of forms and tabs. This is the grown-up version of your Alap bot.

---

## What this project actually is (plain words)

Think of it in three layers.

**1. One inbox for everything.**
Every message from every channel — WhatsApp, Messenger, Instagram, TikTok, email, your website — lands in the *same* place (`unified_message_stream`). No more checking five apps. One customer = one timeline, no matter where they wrote from.

**2. AI agents that do the work, you just approve.**
When a message arrives, an agent reads it, figures out what the customer wants (buy something? ask a price? pay a bill?), and prepares the action — a draft invoice, a stock reorder, a reply. It does **not** fire automatically. It shows you a card: *"Here's what I'm about to do."* You click **Run** or **Dismiss**. Every action is logged and reversible.

**3. The business modules underneath.**
Finance, inventory, sales, HR, websites — the same things Odoo has — but each one has an agent doing the data entry in the background instead of making you fill forms.

Your existing **Alap bot** already does a slice of this for one shop on Messenger (orders, bKash, courier). Aegis is the same idea rebuilt to handle *many* shops, *every* channel, with a real database and an agent layer on top.

```
 customer writes (any channel)
        │
        ▼
  webhook hits  ──►  dispatcher.py  ──►  reads intent (LLM) or image (vision)
        │                                      │
        │                                      ▼
        │                          creates a "pending" workflow card
        │                                      │
        ▼                                      ▼
  unified inbox  ◄──────────────  you see the card, click Run
                                               │
                                               ▼
                                   agent executes + logs + can undo
```

---

## What's in the folder

```
aegis-os/
├── backend/
│   ├── app/
│   │   ├── models.py        # the database — tenants, messages, workflows, ledger, vision
│   │   ├── dispatcher.py    # the front door — every webhook enters here, gets routed
│   │   ├── database.py      # DB connection + table creation
│   │   ├── config.py        # all settings, read from .env (no secrets in code)
│   │   ├── main.py          # ties it together + serves the UI + the API the UI calls
│   │   └── seed.py          # creates a starter "Victory Footwear" tenant
│   ├── requirements.txt
│   ├── Dockerfile
│   └── .env.example
├── frontend/
│   └── index.html           # the whole UI — one file, no build step
├── docker-compose.yml       # one command brings up Postgres + the API
└── README.md
```

How the pieces connect: `main.py` runs the FastAPI server. It serves `frontend/index.html` at `/`, mounts the webhook routes from `dispatcher.py`, and exposes `/api/command` + `/api/workflows`. The UI's command bar (⌘K) posts to `/api/command`; the **Run / Dismiss** buttons hit `/api/workflows/...`. Everything reads/writes the tables in `models.py`.

---

## Run it

### Option A — Docker (easiest, one command)

You need Docker Desktop installed.

```bash
cd aegis-os
LLM_API_KEY=gsk_your_groq_key docker compose up --build
```

Then seed the starter tenant (once):

```bash
docker compose exec api python -m app.seed
```

Open **http://localhost:8000**

### Option B — Local Python (you run Postgres yourself)

You need Python 3.11+ and a Postgres with the `vector` extension (or just use the `db` service from compose: `docker compose up db`).

```bash
cd aegis-os/backend
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env          # then paste your Groq key into .env
python -m app.seed            # create the dev tenant
uvicorn app.main:app --reload --port 8000
```

Open **http://localhost:8000**

---

## Try it once it's running

- Press **⌘K / Ctrl+K** → type a command → it creates a real workflow row in the database.
- Click **Run** on a stream card → the workflow flips to `completed` in the DB.
- Open **Connectors** → every channel you can wire in.
- Open **Unified inbox** → one timeline across channels (demo data for now).
- Toggle light / dark (bottom-left or top-right).

---

## What's real vs. what's still a stub

**Real and wired:**
- Database schema (all tables) and table creation on boot.
- The command bar → creates workflow cards in Postgres.
- Approve / dismiss → updates workflow status in Postgres.
- The dispatcher's webhook routes, intent parsing (Groq), and Meta signature check.

**Still stubs (the next build):**
- Connectors are UI cards — real OAuth per platform not wired yet.
- Approving a card flips status but doesn't yet *execute* the action (the `TODO` in `main.py`).
- The vision microservice (`cap-recognizer`) needs to be deployed separately.
- The agent matrix (LangGraph nodes per agent) isn't built yet — the dispatcher routes to agent names, but the agents themselves are the next module.

---

## Where this came from

Your **Alap** bot (Flask, `customers.json`, single Messenger shop) is the proof the core works: AI replies, order capture, bKash matching, courier booking. Aegis keeps all that logic but moves it onto a real foundation — Postgres instead of a JSON file, every channel instead of one, multi-tenant instead of single-shop, and an approval layer so nothing the AI does is invisible or irreversible.

Next recommended step: pick **one** connector (WhatsApp is the obvious one) and wire it end-to-end — webhook in → inbox → agent draft → your approval → reply sent. Get one channel fully real, then clone the pattern.
