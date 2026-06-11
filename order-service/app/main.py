"""Order Service: REST endpoint + konsumsi payment-events (commit/rollback Saga)."""
import asyncio
import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from . import kafka_client
from .config import settings
from .database import SessionLocal, init_db
from .models import Order
from .schemas import CreateOrderRequest, OrderResponse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(settings.SERVICE_NAME)

FINAL_STATUSES = {"SUCCESS", "CANCELLED"}


async def consume_payment_events() -> None:
    """Loop konsumsi payment-events: update status order (commit / kompensasi)."""
    consumer = await kafka_client.create_consumer(
        settings.PAYMENT_EVENTS_TOPIC, settings.CONSUMER_GROUP
    )
    try:
        async for msg in consumer:
            event = msg.value
            event_type = event.get("event_type")
            order_id = event.get("order_id")
            logger.info("[%s] Received %s for order %s", settings.SERVICE_NAME, event_type, order_id)

            async with SessionLocal() as session:
                order = await session.get(Order, uuid.UUID(order_id))
                if order is None:
                    logger.warning("[%s] Order %s tidak ditemukan, skip", settings.SERVICE_NAME, order_id)
                    continue

                # Idempotency: jika sudah final, abaikan (at-least-once safety)
                if order.status in FINAL_STATUSES:
                    logger.info(
                        "[%s] Order %s sudah final (%s), skip",
                        settings.SERVICE_NAME, order_id, order.status,
                    )
                    continue

                if event_type == "PaymentSuccess":
                    order.status = "SUCCESS"   # Global Commit
                elif event_type == "PaymentFailed":
                    order.status = "CANCELLED"  # Rollback / Kompensasi
                else:
                    logger.warning("[%s] Event tidak dikenal: %s, skip", settings.SERVICE_NAME, event_type)
                    continue

                await session.commit()
                logger.info(
                    "[%s] Order %s status updated to %s",
                    settings.SERVICE_NAME, order_id, order.status,
                )
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await kafka_client.start_producer()
    consumer_task = asyncio.create_task(consume_payment_events())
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


app = FastAPI(title="Order Service", lifespan=lifespan)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "order-service"}


@app.post("/api/v1/orders", response_model=OrderResponse, status_code=201)
async def create_order(req: CreateOrderRequest) -> Order:
    async with SessionLocal() as session:
        order = Order(customer_id=req.customer_id, amount=req.amount, status="PENDING")
        session.add(order)
        await session.commit()
        await session.refresh(order)

    logger.info(
        "[%s] Created order %s amount=%s status=PENDING",
        settings.SERVICE_NAME, order.id, order.amount,
    )

    event = {
        "event_type": "OrderCreated",
        "order_id": str(order.id),
        "amount": float(order.amount),
        "customer_id": order.customer_id,
    }
    await kafka_client.publish(settings.ORDER_EVENTS_TOPIC, str(order.id), event)
    return order


@app.get("/api/v1/orders/{order_id}", response_model=OrderResponse)
async def get_order(order_id: uuid.UUID) -> Order:
    async with SessionLocal() as session:
        order = await session.get(Order, order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        return order
