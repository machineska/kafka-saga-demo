"""Payment Service: konsumsi order-events, simulasikan transaksi, publish hasil."""
import asyncio
import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from . import kafka_client
from .config import settings
from .database import SessionLocal, init_db
from .models import Payment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(settings.SERVICE_NAME)


async def _process_order_created(event: dict) -> None:
    order_id = event["order_id"]
    amount = float(event["amount"])
    logger.info("[%s] Received OrderCreated %s amount=%s", settings.SERVICE_NAME, order_id, amount)

    order_uuid = uuid.UUID(order_id)

    async with SessionLocal() as session:
        # Idempotency: kalau order_id sudah pernah diproses, skip
        existing = await session.scalar(
            select(Payment).where(Payment.order_id == order_uuid)
        )
        if existing is not None:
            logger.info(
                "[%s] Order %s sudah diproses (%s), skip",
                settings.SERVICE_NAME, order_id, existing.status,
            )
            return

        # Logika simulasi transaksi
        if amount > settings.FAIL_THRESHOLD:
            status, reason = "FAILED", "Saldo tidak cukup (amount melebihi limit)"
        else:
            status, reason = "SUCCESS", None

        payment = Payment(order_id=order_uuid, amount=amount, status=status, reason=reason)
        session.add(payment)
        try:
            await session.commit()
            await session.refresh(payment)
        except IntegrityError:
            # Race: event duplikat diproses bersamaan -> unique constraint menang
            await session.rollback()
            logger.info("[%s] Order %s duplikat (race), skip", settings.SERVICE_NAME, order_id)
            return

    logger.info("[%s] Order %s payment %s", settings.SERVICE_NAME, order_id, status)

    if status == "SUCCESS":
        result_event = {
            "event_type": "PaymentSuccess",
            "order_id": order_id,
            "payment_id": str(payment.id),
        }
    else:
        result_event = {
            "event_type": "PaymentFailed",
            "order_id": order_id,
            "reason": reason,
        }
    await kafka_client.publish(settings.PAYMENT_EVENTS_TOPIC, order_id, result_event)


async def consume_order_events() -> None:
    """Loop konsumsi order-events (Event OrderCreated)."""
    consumer = await kafka_client.create_consumer(
        settings.ORDER_EVENTS_TOPIC, settings.CONSUMER_GROUP
    )
    try:
        async for msg in consumer:
            event = msg.value
            if event.get("event_type") != "OrderCreated":
                continue
            try:
                await _process_order_created(event)
            except Exception:  # noqa: BLE001
                logger.exception(
                    "[%s] Gagal memproses event %s", settings.SERVICE_NAME, event
                )
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await kafka_client.start_producer()
    consumer_task = asyncio.create_task(consume_order_events())
    logger.info("[%s] Service started", settings.SERVICE_NAME)
    try:
        yield
    finally:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
        await kafka_client.stop_producer()
        logger.info("[%s] Service stopped", settings.SERVICE_NAME)


app = FastAPI(title="Payment Service", lifespan=lifespan)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "payment-service"}
