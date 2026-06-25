"""Central config. Reads from environment / .env. No secrets in code."""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    # Postgres (asyncpg driver). docker-compose provides this default.
    DATABASE_URL: str = os.environ.get(
        "DATABASE_URL",
        "postgresql+asyncpg://aegis:aegis@localhost:5432/aegis",
    )
    SQL_ECHO: bool = os.environ.get("SQL_ECHO", "0") == "1"

    # LLM (Groq by default — same provider Alap uses).
    LLM_API_URL: str = os.environ.get(
        "LLM_API_URL", "https://api.groq.com/openai/v1/chat/completions"
    )
    LLM_API_KEY: str = os.environ.get("LLM_API_KEY", "")
    LLM_MODEL: str = os.environ.get("LLM_MODEL", "llama-3.3-70b-versatile")

    # Vision microservice (cap-recognizer).
    VISION_SERVICE_URL: str = os.environ.get(
        "VISION_SERVICE_URL", "http://cap-recognizer:8501/classify"
    )

    # Meta webhook.
    META_APP_SECRET: str = os.environ.get("META_APP_SECRET", "")
    META_VERIFY_TOKEN: str = os.environ.get("META_VERIFY_TOKEN", "aegis_verify")

    # Dev only: single-tenant fallback so webhooks resolve without a mapping.
    DEFAULT_TENANT_ID: str = os.environ.get("DEFAULT_TENANT_ID", "")


settings = Settings()
