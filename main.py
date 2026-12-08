
import asyncio
import time
from typing import Any

from fastapi import FastAPI

import upstreams


MESSAGE_TIMEOUT = 0.72
SENDER_TIMEOUT = 0.20
SENDER_WAITER_TIMEOUT = 0.22


def create_app(sender_ttl_seconds: float = 300.0) -> FastAPI:
    app = FastAPI()

    # Sender cache: sender_id -> (sender_data, expiry_time)
    sender_cache: dict[str, tuple[dict[str, Any], float]] = {}

    # Shared tasks for sender lookups
    in_flight: dict[str, asyncio.Task] = {}

    async def fetch_sender(sender_id: str) -> dict | None:
        """Fetch sender with timeout and cache successful results."""
        try:
            result = await asyncio.wait_for(
                upstreams.get_sender(sender_id),
                timeout=SENDER_TIMEOUT,
            )

            if sender_ttl_seconds > 0:
                sender_cache[sender_id] = (
                    dict(result),
                    time.monotonic() + sender_ttl_seconds,
                )

            return dict(result)

        except Exception:
            return None

    def cleanup_task(sender_id: str, task: asyncio.Task):
        """Remove completed task only if it is still the current task."""
        if in_flight.get(sender_id) is task:
            in_flight.pop(sender_id, None)

    async def get_sender_cached(sender_id: str):
        """Resolve sender using TTL cache and single-flight."""

        now = time.monotonic()

        # 1. Check cache
        cached = sender_cache.get(sender_id)

        print(cached,'=============cached')

        if cached is not None:
            sender, expires_at = cached

            if now < expires_at:
                return dict(sender)

            # Remove expired entry
            sender_cache.pop(sender_id, None)

        # 2. Check existing in-flight task
        task = in_flight.get(sender_id)


        # 3. Create task if no lookup exists
        if task is None:
            task = asyncio.create_task(fetch_sender(sender_id))
            in_flight[sender_id] = task

            task.add_done_callback(
                lambda completed: cleanup_task(
                    sender_id, completed
                )
            )

        # 4. Wait without cancelling shared task
        try:
            result = await asyncio.wait_for(
                asyncio.shield(task),
                timeout=SENDER_WAITER_TIMEOUT,
            )

            if result is None:
                return {"id": sender_id, "name": None}

            return {
                "id": sender_id,
                "name": result.get("name"),
            }

        except Exception:
            return {"id": sender_id, "name": None}

    async def fetch_source(source_name: str, fetcher, patient_id: str):
        """Fetch messages with an independent timeout."""

        try:
            messages = await asyncio.wait_for(
                fetcher(patient_id),
                timeout=MESSAGE_TIMEOUT,
            )

            return source_name, messages, False

        except Exception:
            return source_name, [], True

    @app.get("/inbox/{patient_id}")
    async def inbox(patient_id: str) -> dict:

        # 1. Fetch all three sources concurrently
        source_results = await asyncio.gather(
            fetch_source(
                "provider",
                upstreams.provider_messages,
                patient_id,
            ),
            fetch_source(
                "billing",
                upstreams.billing_messages,
                patient_id,
            ),
            fetch_source(
                "system",
                upstreams.system_notifications,
                patient_id,
            ),
        )

        all_messages = []
        failed_sources = []

        # 2. Merge successful messages
        for source_name, messages, failed in source_results:

            if failed:
                failed_sources.append(source_name)
                continue

            for msg in messages:
                item = dict(msg)
                item["source"] = source_name
                all_messages.append(item)

        # 3. Get distinct sender IDs
        sender_ids = list(dict.fromkeys(
            msg["sender_id"] for msg in all_messages
        ))

        # 4. Resolve all senders concurrently
        sender_results = await asyncio.gather(
            *[
                get_sender_cached(sender_id)
                for sender_id in sender_ids
            ]
        )

        sender_map = dict(zip(sender_ids, sender_results))

        # 5. Attach sender details
        response_messages = []

        for msg in all_messages:

            sender_id = msg["sender_id"]
            sender = sender_map[sender_id]

            response_messages.append({
                "id": msg["id"],
                "source": msg["source"],
                "subject": msg["subject"],
                "sent_at": msg["sent_at"],
                "sender": {
                    "id": sender_id,
                    "name": sender["name"],
                },
            })

        # 6. Sort newest first
        response_messages.sort(
            key=lambda msg: msg["sent_at"],
            reverse=True,
        )

        # 7. Return response
        return {
            "messages": response_messages,
            "partial": bool(failed_sources),
            "failed_sources": failed_sources,
        }

    return app


app = create_app()
