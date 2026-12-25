"""Kafka consumer: reads trades from two topics and feeds the service.

Messages that fail validation go to a dead-letter topic with the error, so a
bad record never blocks the partition. Offsets are committed only after the
trade is stored (at-least-once). A redelivered trade hits ``UNIQUE (source,
trade_ref)`` and is classified ``DUPLICATE``; a redelivered Kafka record whose
``(topic, partition, offset)`` was already stored is ignored.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

from pydantic import ValidationError

from .models import Trade
from .service import ReconService, service_from_env

log = logging.getLogger("recon.consumer")

TOPICS = ("trades.internal", "trades.external")
DLQ = "trades.dlq"


def handle_message(service: ReconService, raw: bytes) -> tuple[bool, str | None]:
    """Process one message. Returns (ok, error). Pure function, easy to test."""
    try:
        trade = Trade.model_validate_json(raw)
    except ValidationError as exc:
        return False, exc.json()
    service.ingest(trade)
    return True, None


def handle_record(
    service: ReconService,
    raw: bytes,
    *,
    topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
) -> tuple[bool, str | None]:
    """Handle a Kafka record, skipping offsets already stored after a previous commit."""
    if topic is not None and partition is not None and offset is not None:
        if service.repo.already_consumed(topic, partition, offset):
            return True, None
    ok, error = handle_message(service, raw)
    if ok and topic is not None and partition is not None and offset is not None:
        service.repo.mark_consumed(topic, partition, offset)
    return ok, error


async def run(service: ReconService) -> None:  # pragma: no cover - needs a broker
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

    servers = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    consumer = AIOKafkaConsumer(
        *TOPICS,
        bootstrap_servers=servers,
        group_id="trade-recon",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(bootstrap_servers=servers)
    await consumer.start()
    await producer.start()
    try:
        async for msg in consumer:
            ok, error = handle_record(
                service,
                msg.value,
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
            )
            if not ok:
                log.warning("invalid trade on %s offset %s", msg.topic, msg.offset)
                dead_letter = {"topic": msg.topic, "raw": msg.value.decode(errors="replace"), "error": error}
                await producer.send_and_wait(DLQ, json.dumps(dead_letter).encode())
            await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(service_from_env()))
