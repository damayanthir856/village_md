"""Fake upstream services. Do not modify this file.

Every function is async and slow. Some of them fail or hang.
`CALLS` counts how many times each upstream was called.
`FAULTS` controls the behaviour: in random mode (the default) faults happen
at random, the way they would in production. The tests switch random mode
off and turn on specific faults.
"""

import asyncio
import random
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

CALLS: Counter[str] = Counter()


@dataclass
class Faults:
    random_mode: bool = True          # random latency and random faults
    provider_hang: bool = False       # provider_messages never returns
    billing_fail: bool = False        # billing_messages raises
    sender_hang: bool = False         # get_sender never returns
    sender_fail_once: set[str] = field(default_factory=set)  # these IDs fail on their next call only


FAULTS = Faults()

_BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)

_SENDER_NAMES = {
    "dr0": "Dr. Ada Okafor",
    "dr1": "Dr. Luis Romero",
    "dr2": "Dr. Mei Tanaka",
    "billing-office": "Billing Office",
    "system": "Clinic Notifications",
}


def _msg(patient_id: str, source: str, i: int, sender_id: str, minutes: int) -> dict:
    return {
        "id": f"{source}-{patient_id}-{i}",
        "sender_id": sender_id,
        "subject": f"{source} message {i} for {patient_id}",
        "sent_at": (_BASE + timedelta(minutes=minutes)).isoformat(),
    }


async def provider_messages(patient_id: str) -> list[dict]:
    """Messages from the care team. Slow, and hangs about 10% of the time."""
    CALLS["provider"] += 1
    if FAULTS.provider_hang or (FAULTS.random_mode and random.random() < 0.10):
        await asyncio.sleep(3600)
    await asyncio.sleep(random.uniform(0.10, 0.60) if FAULTS.random_mode else 0.30)
    return [_msg(patient_id, "provider", i, f"dr{i % 3}", i * 10) for i in range(5)]


async def billing_messages(patient_id: str) -> list[dict]:
    """Billing messages. Fails about 20% of the time."""
    CALLS["billing"] += 1
    await asyncio.sleep(random.uniform(0.05, 0.25) if FAULTS.random_mode else 0.25)
    if FAULTS.billing_fail or (FAULTS.random_mode and random.random() < 0.20):
        raise ConnectionError("billing service unavailable")
    return [_msg(patient_id, "billing", i, "billing-office", i * 10 + 3) for i in range(2)]


async def system_notifications(patient_id: str) -> list[dict]:
    """System notifications. Reliable."""
    CALLS["system"] += 1
    await asyncio.sleep(random.uniform(0.02, 0.05) if FAULTS.random_mode else 0.20)
    return [_msg(patient_id, "system", i, "system", i * 10 + 7) for i in range(2)]


async def get_sender(sender_id: str) -> dict:
    """Sender directory: one sender per call. Slow, and fails about 5% of the time."""
    CALLS["sender"] += 1
    if FAULTS.sender_hang:
        await asyncio.sleep(3600)
    await asyncio.sleep(0.15)
    if sender_id in FAULTS.sender_fail_once:
        FAULTS.sender_fail_once.discard(sender_id)
        raise ConnectionError(f"directory lookup failed for {sender_id}")
    if FAULTS.random_mode and random.random() < 0.05:
        raise ConnectionError(f"directory lookup failed for {sender_id}")
    return {"id": sender_id, "name": _SENDER_NAMES.get(sender_id, sender_id)}
