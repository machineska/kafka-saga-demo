"""Setup SQLAlchemy async engine, session factory, dan init_db() dengan retry."""
import asyncio
import logging

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from .config import settings

logger = logging.getLogger(settings.SERVICE_NAME)


class Base(DeclarativeBase):
    pass


engine = create_async_engine(settings.DATABASE_URL, echo=False, pool_pre_ping=True)
SessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def init_db() -> None:
    """Buat skema tabel (create_all) dengan retry menunggu DB siap."""
    from . import models  # noqa: F401  -- pastikan model ter-register di metadata

    last_err: Exception | None = None
    for attempt in range(1, settings.RETRY_ATTEMPTS + 1):
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            logger.info("[%s] Database siap (tabel ter-inisialisasi)", settings.SERVICE_NAME)
            return
        except Exception as err:  # noqa: BLE001
            last_err = err
            logger.warning(
                "[%s] DB belum siap (percobaan %s/%s): %s",
                settings.SERVICE_NAME, attempt, settings.RETRY_ATTEMPTS, err,
            )
            await asyncio.sleep(settings.RETRY_DELAY)

    raise RuntimeError(f"Gagal konek database setelah {settings.RETRY_ATTEMPTS} percobaan: {last_err}")
