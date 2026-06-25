"""Seed a dev tenant so local rows have a valid tenant_id.

Run once after the DB is up:
    python -m app.seed
"""

from __future__ import annotations

import asyncio
import uuid

from sqlalchemy import select

from .database import SessionLocal, init_db
from .models import Tenant

DEV_TENANT_ID = uuid.uuid5(uuid.NAMESPACE_DNS, "dev.aegis.local")


async def main() -> None:
    await init_db()
    async with SessionLocal() as s:
        existing = await s.get(Tenant, DEV_TENANT_ID)
        if existing:
            print("dev tenant already exists:", DEV_TENANT_ID)
            return
        s.add(
            Tenant(
                id=DEV_TENANT_ID,
                name="Victory Footwear",
                slug="victory-footwear",
                base_currency="BDT",
                locale="bn-BD",
            )
        )
        await s.commit()
        print("seeded dev tenant:", DEV_TENANT_ID)


if __name__ == "__main__":
    asyncio.run(main())
