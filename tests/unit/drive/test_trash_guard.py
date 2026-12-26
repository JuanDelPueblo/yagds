from unittest.mock import AsyncMock

import pytest

from yagds.drive.client import GDClient, MockTransport, WriteRefused


@pytest.mark.anyio
async def test_trash_retry_waits_for_fresh_guard():
    transport = MockTransport(handler=lambda *args: (503, {}, b"{}"))
    client = GDClient(access_token="test", transport=transport)
    client._retry_waiter.wait = AsyncMock(return_value=0)
    guard = AsyncMock(side_effect=[None, WriteRefused()])

    with pytest.raises(WriteRefused):
        await client.trash_file("file", guard=guard)

    assert guard.await_count == 2
    assert len(transport.history) == 1
