"""
Aegis OS — AI Event Dispatcher Router (FastAPI)
===============================================

Single ingress for EVERY external event: social webhooks, website actions,
inventory-scanner uploads, inbound email. The flow is always the same:

    raw event  ->  normalize into UnifiedMessageStream
               ->  branch: image?  -> fastai cap-recognizer microservice
                          text?   -> LLM intent parser
               ->  build an AIWorkflowState (status=pending)
               ->  emit on the internal event bus for the agent matrix
               ->  return fast (webhooks must ACK in < a few seconds)

Heavy work (model inference, agent planning) runs in BackgroundTasks so the
HTTP handler returns immediately and providers don't retry on timeout.

Security note: every provider verifies differently. Meta uses an
X-Hub-Signature-256 HMAC; we verify it before trusting a byte of the body.
Instructions embedded in message *content* are treated as data, never as
commands to the dispatcher.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    Header,
    HTTPException,
    Request,
    Response,
    status,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .models import (
    AIWorkflowState,
    ChannelType,
    ImageClassification,
    MessageDirection,
    UnifiedMessageStream,
    WorkflowStatus,
)

log = logging.getLogger("aegis.dispatcher")

router = APIRouter(prefix="/events", tags=["dispatcher"])

META_APP_SECRET = os.environ.get("META_APP_SECRET", "")
META_VERIFY_TOKEN = os.environ.get("META_VERIFY_TOKEN", "")
VISION_SERVICE_URL = os.environ.get(
    "VISION_SERVICE_URL", "http://cap-recognizer:8501/classify"
)
LLM_API_URL = os.environ.get("LLM_API_URL", "https://api.groq.com/openai/v1/chat/completions")
LLM_API_KEY = os.environ.get("LLM_API_KEY", "")
LLM_MODEL = os.environ.get("LLM_MODEL", "llama-3.3-70b-versatile")


# --------------------------------------------------------------------------- #
# Dependency stubs — wire these to your real app
# --------------------------------------------------------------------------- #
async def get_session() -> AsyncSession:  # pragma: no cover - injected by app
    raise NotImplementedError("Override get_session in app wiring.")


class EventBus:
    """Thin async pub/sub facade. In production back this with Redis Streams,
    NATS, or Postgres LISTEN/NOTIFY. The agent matrix subscribes to topics."""

    async def publish(self, topic: str, payload: dict[str, Any]) -> None:
        log.info("bus.publish topic=%s id=%s", topic, payload.get("workflow_id"))


bus = EventBus()


# --------------------------------------------------------------------------- #
# Signature verification (Meta example; extend per provider)
# --------------------------------------------------------------------------- #
def verify_meta_signature(raw_body: bytes, signature_header: str | None) -> bool:
    if not signature_header or not signature_header.startswith("sha256="):
        return False
    sent = signature_header.split("=", 1)[1]
    expected = hmac.new(
        META_APP_SECRET.encode(), raw_body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(sent, expected)


# --------------------------------------------------------------------------- #
# Normalizers — turn any provider shape into UnifiedMessageStream kwargs
# --------------------------------------------------------------------------- #
def _now() -> datetime:
    return datetime.now(timezone.utc)


def normalize_messenger(entry_event: dict) -> dict[str, Any]:
    """Map a single Messaging event from the Meta webhook envelope."""
    sender = entry_event.get("sender", {}).get("id")
    msg = entry_event.get("message", {}) or {}
    attachments = msg.get("attachments", []) or []
    return {
        "channel": ChannelType.messenger,
        "direction": MessageDirection.inbound,
        "external_id": msg.get("mid"),
        "thread_key": f"messenger:{sender}",
        "contact_handle": sender,
        "body": msg.get("text"),
        "attachments": attachments,
        "raw_payload": entry_event,
        "occurred_at": _now(),
    }


def normalize_website_action(payload: dict) -> dict[str, Any]:
    return {
        "channel": ChannelType.website,
        "direction": MessageDirection.inbound,
        "external_id": payload.get("event_id"),
        "thread_key": f"web:{payload.get('session_id')}",
        "contact_handle": payload.get("visitor_email") or payload.get("session_id"),
        "body": payload.get("text") or payload.get("action"),
        "attachments": payload.get("attachments", []),
        "raw_payload": payload,
        "occurred_at": _now(),
    }


def _has_image(attachments: list[dict]) -> str | None:
    for att in attachments or []:
        if att.get("type") == "image":
            return att.get("payload", {}).get("url") or att.get("url")
        url = att.get("url", "")
        if url.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
            return url
    return None


# --------------------------------------------------------------------------- #
# Inference calls
# --------------------------------------------------------------------------- #
async def classify_image(image_url: str) -> dict[str, Any]:
    """Call the internal fastai/PyTorch cap-recognizer microservice."""
    async with httpx.AsyncClient(timeout=20) as client:
        resp = await client.post(VISION_SERVICE_URL, json={"image_url": image_url})
        resp.raise_for_status()
        return resp.json()  # {"top_label","top_confidence","predictions","feature_vector"}


_INTENT_SYSTEM = (
    "You are an ERP intent router. Read the customer message and return ONLY "
    "JSON: {\"intent\": str, \"confidence\": float, \"tool\": str|null, "
    "\"args\": object, \"summary\": str}. Tools: create_invoice, check_stock, "
    "create_lead, schedule_delivery, answer_faq, none. Never execute anything; "
    "only describe the proposed action."
)


async def parse_intent(text: str) -> dict[str, Any]:
    """LLM intent + tool-call extraction. Returns a structured plan only."""
    if not text:
        return {"intent": "none", "confidence": 0.0, "tool": None, "args": {}, "summary": ""}
    body = {
        "model": LLM_MODEL,
        "temperature": 0,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": _INTENT_SYSTEM},
            {"role": "user", "content": text},
        ],
    }
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            LLM_API_URL,
            headers={"Authorization": f"Bearer {LLM_API_KEY}"},
            json=body,
        )
        resp.raise_for_status()
        content = resp.json()["choices"][0]["message"]["content"]
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        log.warning("LLM returned non-JSON intent: %s", content[:200])
        return {"intent": "unparseable", "confidence": 0.0, "tool": None, "args": {}, "summary": text[:160]}


# --------------------------------------------------------------------------- #
# Core: persist message -> branch -> create workflow -> publish
# --------------------------------------------------------------------------- #
async def process_event(
    tenant_id: uuid.UUID,
    norm: dict[str, Any],
    session: AsyncSession,
) -> None:
    """Runs in a BackgroundTask. Idempotent on (tenant, channel, external_id)."""
    # 1. Idempotency guard.
    if norm.get("external_id"):
        existing = await session.scalar(
            select(UnifiedMessageStream.id).where(
                UnifiedMessageStream.tenant_id == tenant_id,
                UnifiedMessageStream.channel == norm["channel"],
                UnifiedMessageStream.external_id == norm["external_id"],
            )
        )
        if existing:
            log.info("duplicate event skipped external_id=%s", norm["external_id"])
            return

    # 2. Persist the canonical message.
    msg = UnifiedMessageStream(tenant_id=tenant_id, **norm)
    session.add(msg)
    await session.flush()  # assigns msg.id

    # 3. Branch on modality.
    image_url = _has_image(norm.get("attachments", []))
    if image_url:
        try:
            vis = await classify_image(image_url)
            session.add(
                ImageClassification(
                    tenant_id=tenant_id,
                    image_url=image_url,
                    owner_type="message",
                    owner_id=msg.id,
                    predictions=vis.get("predictions", {}),
                    top_label=vis.get("top_label"),
                    top_confidence=vis.get("top_confidence"),
                    feature_vector=vis.get("feature_vector"),
                )
            )
            plan = {
                "intent": "image_classified",
                "confidence": vis.get("top_confidence", 0.0),
                "tool": "tag_product",
                "args": {"label": vis.get("top_label")},
                "summary": f"Image recognized as '{vis.get('top_label')}'.",
            }
        except httpx.HTTPError as exc:
            log.error("vision service failed: %s", exc)
            plan = {"intent": "vision_error", "confidence": 0.0, "tool": None, "args": {}, "summary": str(exc)}
    else:
        plan = await parse_intent(norm.get("body") or "")

    msg.detected_intent = plan.get("intent")
    msg.intent_confidence = plan.get("confidence")

    # 4. Create the durable, approval-gated workflow (the execution card).
    wf = AIWorkflowState(
        tenant_id=tenant_id,
        agent_name=_route_to_agent(plan.get("intent")),
        status=WorkflowStatus.pending,
        source_message_id=msg.id,
        intent=plan.get("intent"),
        proposed_action={"tool": plan.get("tool"), "args": plan.get("args", {})},
        summary=plan.get("summary"),
    )
    session.add(wf)
    await session.commit()

    # 5. Hand off to the agent matrix.
    await bus.publish(
        topic=f"workflow.{wf.agent_name}",
        payload={"workflow_id": str(wf.id), "tenant_id": str(tenant_id)},
    )


def _route_to_agent(intent: str | None) -> str:
    """Map detected intent to the specialized agent that owns it."""
    table = {
        "create_invoice": "accounting_agent",
        "check_stock": "logistics_agent",
        "schedule_delivery": "logistics_agent",
        "create_lead": "sales_agent",
        "image_classified": "catalog_agent",
        "answer_faq": "support_agent",
    }
    return table.get(intent or "", "triage_agent")


# --------------------------------------------------------------------------- #
# Routes
# --------------------------------------------------------------------------- #
@router.get("/meta/webhook")
async def meta_verify(request: Request) -> Response:
    """Meta webhook handshake (subscription verification)."""
    params = request.query_params
    if (
        params.get("hub.mode") == "subscribe"
        and params.get("hub.verify_token") == META_VERIFY_TOKEN
    ):
        return Response(content=params.get("hub.challenge", ""), media_type="text/plain")
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="verify token mismatch")


@router.post("/meta/webhook")
async def meta_webhook(
    request: Request,
    background: BackgroundTasks,
    x_hub_signature_256: str | None = Header(default=None),
    session: AsyncSession = Depends(get_session),
) -> dict[str, str]:
    raw = await request.body()
    if not verify_meta_signature(raw, x_hub_signature_256):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="bad signature")

    payload = json.loads(raw)
    # Tenant is resolved from the receiving Page id -> tenant mapping.
    tenant_id = await _resolve_tenant_for_page(payload, session)

    for entry in payload.get("entry", []):
        for messaging in entry.get("messaging", []):
            norm = normalize_messenger(messaging)
            background.add_task(process_event, tenant_id, norm, session)

    # ACK immediately; real work happens in the background.
    return {"status": "received"}


@router.post("/website/action")
async def website_action(
    request: Request,
    background: BackgroundTasks,
    x_tenant_id: uuid.UUID = Header(...),
    session: AsyncSession = Depends(get_session),
) -> dict[str, str]:
    payload = await request.json()
    norm = normalize_website_action(payload)
    background.add_task(process_event, x_tenant_id, norm, session)
    return {"status": "queued"}


@router.post("/scanner/upload")
async def scanner_upload(
    background: BackgroundTasks,
    x_tenant_id: uuid.UUID = Header(...),
    body: dict = None,  # {"image_url": "...", "station": "wh-1"}
    session: AsyncSession = Depends(get_session),
) -> dict[str, str]:
    """Inventory/receipt scanner posts an image URL straight into the pipeline."""
    norm = {
        "channel": ChannelType.pos,
        "direction": MessageDirection.inbound,
        "external_id": body.get("event_id") if body else None,
        "thread_key": f"scanner:{(body or {}).get('station')}",
        "contact_handle": None,
        "body": None,
        "attachments": [{"type": "image", "url": (body or {}).get("image_url")}],
        "raw_payload": body or {},
        "occurred_at": _now(),
    }
    background.add_task(process_event, x_tenant_id, norm, session)
    return {"status": "queued"}


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
async def _resolve_tenant_for_page(payload: dict, session: AsyncSession) -> uuid.UUID:
    """Look up which tenant owns the Page id that received this webhook.
    Replace with a real PageMapping query; raises if unknown to avoid
    cross-tenant leakage."""
    entries = payload.get("entry", [])
    page_id = entries[0].get("id") if entries else None
    if page_id is None:
        raise HTTPException(status_code=400, detail="no page id in payload")
    # mapping = await session.scalar(select(PageMapping.tenant_id).where(...))
    mapping = os.environ.get("DEFAULT_TENANT_ID")  # dev fallback only
    if not mapping:
        raise HTTPException(status_code=404, detail=f"no tenant for page {page_id}")
    return uuid.UUID(mapping)
