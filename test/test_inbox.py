
import asyncio

import httpx
import pytest

import upstreams
from main import create_app


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def reset_upstreams():
    """Reset upstream behavior before every test."""
    upstreams.CALLS.clear()
    upstreams.FAULTS = upstreams.Faults(random_mode=False)
    yield


async def make_request(app, patient_id="pat-1"):
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test"
    ) as client:
        return await client.get(f"/inbox/{patient_id}")


# Test successful response
async def test_inbox_returns_merged_messages():

    response = await make_request(create_app())

    assert response.status_code == 200

    body = response.json()

    assert body["partial"] is False
    assert body["failed_sources"] == []
    assert len(body["messages"]) == 9

    assert all(
        message["sender"]["name"]
        for message in body["messages"]
    )


# Test message sorting
async def test_messages_sorted_newest_first():

    response = await make_request(create_app())

    messages = response.json()["messages"]

    timestamps = [
        message["sent_at"]
        for message in messages
    ]

    assert timestamps == sorted(
        timestamps,
        reverse=True
    )


#Test billing service failure
async def test_billing_failure_returns_partial_response():

    upstreams.FAULTS.billing_fail = True

    response = await make_request(create_app())

    body = response.json()

    assert body["partial"] is True
    assert body["failed_sources"] == ["billing"]

    assert len(body["messages"]) == 7


#Test provider service timeout
async def test_provider_timeout():

    upstreams.FAULTS.provider_hang = True

    response = await make_request(create_app())

    body = response.json()

    assert body["partial"] is True
    assert body["failed_sources"] == ["provider"]

    assert len(body["messages"]) == 4


# Test sender lookup failure
async def test_sender_failure_returns_null_name():

    upstreams.FAULTS.sender_fail_once.add("dr0")

    response = await make_request(create_app())

    body = response.json()

    assert body["partial"] is False

    dr0_messages = [
        message
        for message in body["messages"]
        if message["sender"]["id"] == "dr0"
    ]

    assert dr0_messages

    assert all(
        message["sender"]["name"] is None
        for message in dr0_messages
    )

# Test sender caching
async def test_sender_cache_across_requests():

    app = create_app(sender_ttl_seconds=300)

    await make_request(app, "pat-1")

    first_call_count = upstreams.CALLS["sender"]

    await make_request(app, "pat-2")

    assert first_call_count == 5
    assert upstreams.CALLS["sender"] == 5


# Test concurrent requests
async def test_concurrent_requests_share_sender_lookup():

    app = create_app(sender_ttl_seconds=300)

    await asyncio.gather(
        make_request(app, "pat-1"),
        make_request(app, "pat-2"),
        make_request(app, "pat-3"),
    )

    assert upstreams.CALLS["sender"] == 5



