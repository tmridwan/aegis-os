"""
Aegis OS — application entrypoint
=================================

Wires the whole backend together and serves the frontend:

  * boots the DB (pgvector + tables) on startup
  * mounts the AI event dispatcher (social/website/scanner webhooks)
  * exposes the small API the UI calls (command bar + workflow approve/reject)
  * serves the single-file frontend at  /

Run:  uvicorn app.main:app --reload --port 8000
Then open  http://localhost:8000
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from . import dispatcher
from .config import settings
from .database import get_session, init_db
from .models import AIWorkflowState, WorkflowStatus

FRONTEND_DIR = Path(__file__).resolve().parents[2] / "frontend"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield


app = FastAPI(title="Aegis OS", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],        # tighten in production
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount the dispatcher (webhooks live under /events/*) and point its session
# dependency at the real database session.
app.include_router(dispatcher.router)
app.dependency_overrides[dispatcher.get_session] = get_session


# --------------------------------------------------------------------------- #
# UI-facing API
# --------------------------------------------------------------------------- #
@app.post("/api/command")
async def run_command(
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    """The Cmd+K omni-bar posts free text here. We parse intent into a plan
    and persist a pending workflow card — exactly what a webhook would do."""
    body = await request.json()
    text = (body.get("text") or "").strip()
    tenant_id = _dev_tenant()

    plan = await dispatcher.parse_intent(text)
    wf = AIWorkflowState(
        tenant_id=tenant_id,
        agent_name=dispatcher._route_to_agent(plan.get("intent")),
        status=WorkflowStatus.pending,
        intent=plan.get("intent"),
        proposed_action={"tool": plan.get("tool"), "args": plan.get("args", {})},
        summary=plan.get("summary") or text,
    )
    session.add(wf)
    await session.commit()
    return {"workflow_id": str(wf.id), "agent": wf.agent_name, "summary": wf.summary}


@app.get("/api/workflows")
async def list_workflows(session: AsyncSession = Depends(get_session)):
    """Feed for the workflow stream panel."""
    rows = await session.scalars(
        select(AIWorkflowState).order_by(AIWorkflowState.created_at.desc()).limit(25)
    )
    return [
        {
            "id": str(w.id),
            "agent": w.agent_name,
            "intent": w.intent,
            "summary": w.summary,
            "status": w.status.value,
        }
        for w in rows
    ]


@app.post("/api/workflows/{workflow_id}/{decision}")
async def decide_workflow(
    workflow_id: uuid.UUID,
    decision: str,
    session: AsyncSession = Depends(get_session),
):
    """Operator approved or dismissed an execution card."""
    wf = await session.get(AIWorkflowState, workflow_id)
    if wf is None:
        return {"error": "not found"}
    if decision == "approve":
        wf.status = WorkflowStatus.executing
        # TODO: dispatch wf.proposed_action to the real tool/agent here,
        # capture wf.result and wf.reverse_op, then flip to completed.
        wf.status = WorkflowStatus.completed
    else:
        wf.status = WorkflowStatus.rejected
    await session.commit()
    return {"id": str(wf.id), "status": wf.status.value}


@app.get("/health")
async def health():
    return {"status": "ok", "service": "aegis-os"}


# --------------------------------------------------------------------------- #
# Serve the frontend
# --------------------------------------------------------------------------- #
@app.get("/")
async def index():
    return FileResponse(FRONTEND_DIR / "index.html")


app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _dev_tenant() -> uuid.UUID:
    """Single-tenant fallback for local dev. In production the tenant is
    resolved from auth / the receiving channel, never hard-coded."""
    if settings.DEFAULT_TENANT_ID:
        return uuid.UUID(settings.DEFAULT_TENANT_ID)
    # Stable namespace UUID so dev rows share one tenant across restarts.
    return uuid.uuid5(uuid.NAMESPACE_DNS, "dev.aegis.local")
