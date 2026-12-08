import httpx
import pytest

import upstreams
from main import create_app

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


async def test_inbox_returns_merged_messages():
    upstreams.FAULTS = upstreams.Faults(random_mode=False)   # no random faults
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r = await client.get("/inbox/pat-1")
    assert r.status_code == 200
    body = r.json()
    assert body["partial"] is False
    assert len(body["messages"]) == 9
    assert all(m["sender"]["name"] for m in body["messages"])
