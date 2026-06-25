"""
Aegis OS — Core Database Schema (SQLAlchemy 2.0, async)
=======================================================

PostgreSQL-backed. Uses Postgres-native types throughout: JSONB for flexible
payloads, ARRAY for tags, ENUM for state machines, and pgvector (`Vector`) for
semantic search / reconciliation embeddings.

Design rules followed here:
  * Every external touchpoint (DM, email, webhook, website event) lands in ONE
    table: `unified_message_stream`. Channels differ only by `channel` + payload.
  * Every AI action is a durable, replayable row in `ai_workflow_state` so an
    operator can audit, retry, or roll back a "one-click execution card".
  * Image classifications are first-class rows (`image_classification`) linked
    polymorphically to whatever entity triggered them (product, message, expense).
  * The ledger is append-only double-entry; balances are derived, never stored.

Requires:
    sqlalchemy>=2.0, asyncpg, pgvector
    CREATE EXTENSION IF NOT EXISTS vector;
    CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
"""

from __future__ import annotations

import enum
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
)


# --------------------------------------------------------------------------- #
# Base + shared mixins
# --------------------------------------------------------------------------- #
class Base(DeclarativeBase):
    pass


def _uuid_pk() -> Mapped[uuid.UUID]:
    return mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )


def _now() -> datetime:
    return datetime.now(timezone.utc)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_now,
        onupdate=_now,
        server_default=func.now(),
    )


class TenantMixin:
    """Multi-tenant isolation. Every operational row carries a tenant_id.
    Enforce with Postgres Row-Level Security in production."""

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenant.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )


# --------------------------------------------------------------------------- #
# Enums (state machines)
# --------------------------------------------------------------------------- #
class ChannelType(str, enum.Enum):
    whatsapp = "whatsapp"
    telegram = "telegram"
    instagram = "instagram"
    messenger = "messenger"
    twitter_x = "twitter_x"
    linkedin = "linkedin"
    tiktok = "tiktok"
    sms = "sms"
    email = "email"
    website = "website"
    pos = "pos"


class MessageDirection(str, enum.Enum):
    inbound = "inbound"
    outbound = "outbound"


class WorkflowStatus(str, enum.Enum):
    pending = "pending"          # AI parsed intent, awaiting human approval
    approved = "approved"        # operator clicked the execution card
    executing = "executing"
    completed = "completed"
    failed = "failed"
    rejected = "rejected"        # operator dismissed the card
    rolled_back = "rolled_back"


class LedgerSide(str, enum.Enum):
    debit = "debit"
    credit = "credit"


class UserRole(str, enum.Enum):
    owner = "owner"
    admin = "admin"
    operator = "operator"
    agent = "agent"              # an autonomous AI actor, not a human
    viewer = "viewer"


# --------------------------------------------------------------------------- #
# Tenant + UserEntity
# --------------------------------------------------------------------------- #
class Tenant(Base, TimestampMixin):
    __tablename__ = "tenant"

    id: Mapped[uuid.UUID] = _uuid_pk()
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    slug: Mapped[str] = mapped_column(String(80), unique=True, nullable=False)
    base_currency: Mapped[str] = mapped_column(String(3), default="USD")
    locale: Mapped[str] = mapped_column(String(16), default="en-US")
    settings: Mapped[dict] = mapped_column(JSONB, default=dict)

    users: Mapped[list["UserEntity"]] = relationship(back_populates="tenant")


class UserEntity(Base, TimestampMixin, TenantMixin):
    """A human OR an autonomous agent. Agents get role=agent and a null
    password_hash; they authenticate via service credentials, not login."""

    __tablename__ = "user_entity"
    __table_args__ = (
        UniqueConstraint("tenant_id", "email", name="uq_user_tenant_email"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    display_name: Mapped[str] = mapped_column(String(160), nullable=False)
    role: Mapped[UserRole] = mapped_column(
        Enum(UserRole, name="user_role"), default=UserRole.operator
    )
    password_hash: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    # When role == agent, points at the LangGraph node name driving it.
    agent_identifier: Mapped[str | None] = mapped_column(String(80))

    tenant: Mapped["Tenant"] = relationship(back_populates="users")


# --------------------------------------------------------------------------- #
# UnifiedMessageStream — the single inbox for the whole platform
# --------------------------------------------------------------------------- #
class UnifiedMessageStream(Base, TimestampMixin, TenantMixin):
    __tablename__ = "unified_message_stream"
    __table_args__ = (
        # Idempotency: a provider message id is unique per channel per tenant.
        UniqueConstraint(
            "tenant_id",
            "channel",
            "external_id",
            name="uq_stream_external_id",
        ),
        Index("ix_stream_contact_time", "contact_handle", "occurred_at"),
        Index("ix_stream_thread", "thread_key"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    channel: Mapped[ChannelType] = mapped_column(
        Enum(ChannelType, name="channel_type"), nullable=False
    )
    direction: Mapped[MessageDirection] = mapped_column(
        Enum(MessageDirection, name="message_direction"), nullable=False
    )

    # Provider-side id (FB mid, tweet id, email Message-ID, etc.) for dedupe.
    external_id: Mapped[str | None] = mapped_column(String(256))
    # Stable conversation key so cross-channel timelines can be stitched.
    thread_key: Mapped[str | None] = mapped_column(String(256), index=True)

    # Who we're talking to. Channel-scoped handle (PSID, phone, @user, email).
    contact_handle: Mapped[str | None] = mapped_column(String(320))
    contact_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("contact.id", ondelete="SET NULL")
    )

    body: Mapped[str | None] = mapped_column(Text)
    # Raw provider payload kept verbatim for audit + reprocessing.
    raw_payload: Mapped[dict] = mapped_column(JSONB, default=dict)
    attachments: Mapped[list] = mapped_column(JSONB, default=list)

    # Filled by the AI dispatcher.
    detected_intent: Mapped[str | None] = mapped_column(String(120))
    intent_confidence: Mapped[float | None] = mapped_column(Numeric(4, 3))
    embedding: Mapped[list[float] | None] = mapped_column(Vector(1536))

    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now, index=True
    )

    contact: Mapped["Contact"] = relationship(back_populates="messages")
    workflows: Mapped[list["AIWorkflowState"]] = relationship(
        back_populates="source_message"
    )


class Contact(Base, TimestampMixin, TenantMixin):
    """One human/brand, deduplicated across every channel. The Unified
    Context Window joins messages -> contact to build a cross-channel timeline."""

    __tablename__ = "contact"

    id: Mapped[uuid.UUID] = _uuid_pk()
    display_name: Mapped[str | None] = mapped_column(String(200))
    # Map of channel -> handle, e.g. {"whatsapp": "+8801...", "email": "x@y.z"}.
    handles: Mapped[dict] = mapped_column(JSONB, default=dict)
    lead_score: Mapped[int] = mapped_column(Integer, default=0)
    tags: Mapped[list[str]] = mapped_column(ARRAY(String), default=list)
    attributes: Mapped[dict] = mapped_column(JSONB, default=dict)

    messages: Mapped[list["UnifiedMessageStream"]] = relationship(
        back_populates="contact"
    )


# --------------------------------------------------------------------------- #
# AIWorkflowState — durable, auditable, replayable agent actions
# --------------------------------------------------------------------------- #
class AIWorkflowState(Base, TimestampMixin, TenantMixin):
    """Each row is one proposed-or-executed agent action. The "execution card"
    the operator sees is a render of `proposed_action`. Approving flips status
    and runs `proposed_action` against the real services; `result` + `reverse_op`
    make the action auditable and reversible."""

    __tablename__ = "ai_workflow_state"
    __table_args__ = (
        Index("ix_workflow_status_time", "status", "created_at"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    agent_name: Mapped[str] = mapped_column(String(80), nullable=False)
    status: Mapped[WorkflowStatus] = mapped_column(
        Enum(WorkflowStatus, name="workflow_status"),
        default=WorkflowStatus.pending,
        nullable=False,
    )

    source_message_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("unified_message_stream.id", ondelete="SET NULL"),
    )

    intent: Mapped[str | None] = mapped_column(String(120))
    # Structured plan the LLM produced: {"tool": "...", "args": {...}}.
    proposed_action: Mapped[dict] = mapped_column(JSONB, default=dict)
    # Natural-language summary rendered on the execution card.
    summary: Mapped[str | None] = mapped_column(Text)
    # Inverse operation captured at execution time for one-click rollback.
    reverse_op: Mapped[dict | None] = mapped_column(JSONB)
    result: Mapped[dict | None] = mapped_column(JSONB)
    error: Mapped[str | None] = mapped_column(Text)

    # LangGraph checkpoint id, so a paused graph can resume from this state.
    checkpoint_id: Mapped[str | None] = mapped_column(String(120))
    approved_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("user_entity.id", ondelete="SET NULL")
    )

    source_message: Mapped["UnifiedMessageStream"] = relationship(
        back_populates="workflows"
    )


# --------------------------------------------------------------------------- #
# WebsiteNode — AI-generated headless pages
# --------------------------------------------------------------------------- #
class WebsiteNode(Base, TimestampMixin, TenantMixin):
    """A page/section in the multi-website matrix. Self-referential tree:
    a site is a root node, pages are children, sections are grandchildren.
    `block_tree` holds the editable drag-and-drop snippet JSON the AI emits."""

    __tablename__ = "website_node"
    __table_args__ = (
        UniqueConstraint("tenant_id", "path", name="uq_website_path"),
        Index("ix_website_parent", "parent_id"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    parent_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("website_node.id", ondelete="CASCADE")
    )
    node_type: Mapped[str] = mapped_column(String(24), default="page")  # site|page|section
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    path: Mapped[str] = mapped_column(String(400), nullable=False)

    # Drag-and-drop grid: list of block dicts the Next.js renderer hydrates.
    block_tree: Mapped[list] = mapped_column(JSONB, default=list)
    seo: Mapped[dict] = mapped_column(JSONB, default=dict)
    is_published: Mapped[bool] = mapped_column(Boolean, default=False)
    # SSG cache key; bump to invalidate the statically generated artifact.
    build_hash: Mapped[str | None] = mapped_column(String(64))

    children: Mapped[list["WebsiteNode"]] = relationship(
        backref="parent", remote_side=[id]
    )


# --------------------------------------------------------------------------- #
# IntegratedLedger — append-only double-entry accounting
# --------------------------------------------------------------------------- #
class Account(Base, TimestampMixin, TenantMixin):
    __tablename__ = "account"
    __table_args__ = (
        UniqueConstraint("tenant_id", "code", name="uq_account_code"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    code: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    # asset | liability | equity | income | expense
    account_type: Mapped[str] = mapped_column(String(16), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), default="USD")


class IntegratedLedger(Base, TimestampMixin, TenantMixin):
    """Header for a balanced journal entry. The sum of its lines must be zero
    per currency — enforced in the service layer and by a DB trigger. Entries
    are immutable; corrections are new reversing entries, never UPDATEs."""

    __tablename__ = "integrated_ledger"
    __table_args__ = (
        Index("ix_ledger_posted", "posted_at"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    reference: Mapped[str | None] = mapped_column(String(120))
    memo: Mapped[str | None] = mapped_column(Text)
    currency: Mapped[str] = mapped_column(String(3), default="USD")
    posted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_now
    )
    # If this entry was machine-generated (e.g. a sale auto-posting COGS),
    # link back to the originating workflow for traceability.
    origin_workflow_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ai_workflow_state.id", ondelete="SET NULL"),
    )
    # Reconciliation embedding: lets the Smart Reconciliation Engine match
    # this entry against fuzzy bank-feed descriptions by cosine distance.
    recon_embedding: Mapped[list[float] | None] = mapped_column(Vector(384))

    lines: Mapped[list["LedgerLine"]] = relationship(
        back_populates="entry", cascade="all, delete-orphan"
    )


class LedgerLine(Base):
    __tablename__ = "ledger_line"
    __table_args__ = (
        CheckConstraint("amount >= 0", name="ck_line_amount_nonneg"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    entry_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("integrated_ledger.id", ondelete="CASCADE"),
        index=True,
    )
    account_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("account.id"), index=True
    )
    side: Mapped[LedgerSide] = mapped_column(
        Enum(LedgerSide, name="ledger_side"), nullable=False
    )
    amount: Mapped[Decimal] = mapped_column(Numeric(20, 4), nullable=False)

    entry: Mapped["IntegratedLedger"] = relationship(back_populates="lines")


# --------------------------------------------------------------------------- #
# ImageClassification — vision pipeline output, polymorphic owner
# --------------------------------------------------------------------------- #
class ImageClassification(Base, TimestampMixin, TenantMixin):
    """Output of the fastai/PyTorch `cap-recognizer` microservice. Stored as a
    durable row so a product/message/expense can be re-tagged or audited.
    `owner_type` + `owner_id` is a loose polymorphic FK (validated in service
    layer) so the same table serves storefront uploads, scanner shots, and
    receipt OCR triggers."""

    __tablename__ = "image_classification"
    __table_args__ = (
        Index("ix_imgcls_owner", "owner_type", "owner_id"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    image_url: Mapped[str] = mapped_column(Text, nullable=False)
    owner_type: Mapped[str] = mapped_column(String(40))   # product|message|expense
    owner_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))

    model_name: Mapped[str] = mapped_column(String(80), default="cap-recognizer")
    model_version: Mapped[str | None] = mapped_column(String(40))
    # Ranked label -> probability, e.g. {"snapback": 0.91, "beanie": 0.04}.
    predictions: Mapped[dict] = mapped_column(JSONB, default=dict)
    top_label: Mapped[str | None] = mapped_column(String(120), index=True)
    top_confidence: Mapped[float | None] = mapped_column(Numeric(4, 3))
    # CLIP/ResNet feature vector enabling visual similarity search.
    feature_vector: Mapped[list[float] | None] = mapped_column(Vector(512))


# --------------------------------------------------------------------------- #
# Product (kept lean; image classifications hook in here)
# --------------------------------------------------------------------------- #
class Product(Base, TimestampMixin, TenantMixin):
    __tablename__ = "product"
    __table_args__ = (
        UniqueConstraint("tenant_id", "sku", name="uq_product_sku"),
    )

    id: Mapped[uuid.UUID] = _uuid_pk()
    sku: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(240), nullable=False)
    price: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("0"))
    currency: Mapped[str] = mapped_column(String(3), default="USD")
    stock_on_hand: Mapped[int] = mapped_column(BigInteger, default=0)
    reorder_point: Mapped[int] = mapped_column(Integer, default=0)
    attributes: Mapped[dict] = mapped_column(JSONB, default=dict)
    # Auto-filled when the vision model tags a storefront/scanner image.
    auto_tags: Mapped[list[str]] = mapped_column(ARRAY(String), default=list)
