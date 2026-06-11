"""Konfigurasi service dari environment variable (satu sumber kebenaran)."""
import os


class Settings:
    SERVICE_NAME: str = os.getenv("SERVICE_NAME", "PAYMENT")

    DATABASE_URL: str = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://payment:payment@payment-db:5432/payment_db",
    )

    KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    ORDER_EVENTS_TOPIC: str = os.getenv("ORDER_EVENTS_TOPIC", "order-events")
    PAYMENT_EVENTS_TOPIC: str = os.getenv("PAYMENT_EVENTS_TOPIC", "payment-events")
    CONSUMER_GROUP: str = os.getenv("CONSUMER_GROUP", "payment-service")

    # Ambang simulasi: amount > threshold -> pembayaran GAGAL
    FAIL_THRESHOLD: float = float(os.getenv("FAIL_THRESHOLD", "500000"))

    # Startup retry/backoff (menunggu Postgres & Kafka siap)
    RETRY_ATTEMPTS: int = int(os.getenv("RETRY_ATTEMPTS", "10"))
    RETRY_DELAY: float = float(os.getenv("RETRY_DELAY", "3"))


settings = Settings()
