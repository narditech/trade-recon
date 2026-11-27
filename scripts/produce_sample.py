"""Publish a small, deliberately messy day of trades to the local Kafka.

Usage (with `docker compose up` running):
    python scripts/produce_sample.py
"""

import asyncio
import json
import os

from aiokafka import AIOKafkaProducer

BASE = {
    "isin": "US0378331005",
    "side": "BUY",
    "currency": "USD",
    "counterparty": "BROKER-A",
    "trade_date": "2026-11-26",
    "settlement_date": "2026-11-27",
    "executed_at": "2026-11-26T14:30:00Z",
}

INTERNAL = [
    {**BASE, "trade_ref": "OUR-1", "quantity": "100", "price": "189.25"},
    {**BASE, "trade_ref": "OUR-2", "quantity": "250", "price": "189.30"},  # broker prices it differently
    {**BASE, "trade_ref": "OUR-3", "quantity": "75", "price": "189.10"},  # broker never confirms
]
EXTERNAL = [
    {**BASE, "trade_ref": "BRK-881", "quantity": "100", "price": "189.25"},  # different ref, same economics
    {**BASE, "trade_ref": "BRK-882", "quantity": "250", "price": "189.60"},
    {**BASE, "trade_ref": "BRK-883", "quantity": "10", "price": "189.00", "isin": "US5949181045"},  # we missed it
    {"trade_ref": "BROKEN", "price": 1.5},  # goes to the DLQ
]


async def main() -> None:
    producer = AIOKafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    await producer.start()
    try:
        for t in INTERNAL:
            await producer.send_and_wait("trades.internal", json.dumps({**t, "source": "INTERNAL"}).encode())
        for t in EXTERNAL:
            await producer.send_and_wait("trades.external", json.dumps({**t, "source": "EXTERNAL"}).encode())
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
