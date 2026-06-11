"""Wrapper aiokafka: producer & consumer dengan retry + (de)serialisasi JSON."""
import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from .config import settings

logger = logging.getLogger(settings.SERVICE_NAME)

_producer: AIOKafkaProducer | None = None


def _value_serializer(value: dict) -> bytes:
    return json.dumps(value).encode("utf-8")


def _value_deserializer(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def _key_serializer(key: str | None) -> bytes | None:
    return key.encode("utf-8") if key is not None else None


async def start_producer() -> None:
    """Start producer global dengan retry menunggu broker siap."""
    global _producer
    last_err: Exception | None = None
    for attempt in range(1, settings.RETRY_ATTEMPTS + 1):
        try:
            _producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=_value_serializer,
                key_serializer=_key_serializer,
                enable_idempotence=True,
            )
            await _producer.start()
            logger.info("[%s] Kafka producer started", settings.SERVICE_NAME)
            return
        except Exception as err:  # noqa: BLE001
            last_err = err
            logger.warning(
                "[%s] Producer belum bisa konek (percobaan %s/%s): %s",
                settings.SERVICE_NAME, attempt, settings.RETRY_ATTEMPTS, err,
            )
            await asyncio.sleep(settings.RETRY_DELAY)
    raise RuntimeError(f"Gagal start Kafka producer: {last_err}")


async def stop_producer() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish(topic: str, key: str, value: dict) -> None:
    if _producer is None:
        raise RuntimeError("Producer belum di-start")
    await _producer.send_and_wait(topic, value=value, key=key)
    logger.info(
        "[%s] Published %s -> topic=%s key=%s",
        settings.SERVICE_NAME, value.get("event_type"), topic, key,
    )


async def create_consumer(topic: str, group_id: str) -> AIOKafkaConsumer:
    """Buat & start consumer dengan retry menunggu broker siap."""
    last_err: Exception | None = None
    for attempt in range(1, settings.RETRY_ATTEMPTS + 1):
        try:
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                group_id=group_id,
                value_deserializer=_value_deserializer,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            await consumer.start()
            logger.info(
                "[%s] Kafka consumer started -> topic=%s group=%s",
                settings.SERVICE_NAME, topic, group_id,
            )
            return consumer
        except Exception as err:  # noqa: BLE001
            last_err = err
            logger.warning(
                "[%s] Consumer belum bisa konek (percobaan %s/%s): %s",
                settings.SERVICE_NAME, attempt, settings.RETRY_ATTEMPTS, err,
            )
            await asyncio.sleep(settings.RETRY_DELAY)
    raise RuntimeError(f"Gagal start Kafka consumer: {last_err}")
