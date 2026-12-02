from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

pytestmark = pytest.mark.redis


@pytest.mark.parametrize(
    "client_kind", ["standalone", "cluster", "listener"], ids=["standalone", "cluster", "listener"]
)
@pytest.mark.parametrize("has_aclose", [False, True], ids=["legacy", "modern"])
async def test_backend_close_uses_supported_client_method(monkeypatch, client_kind, has_aclose):
    pytest.importorskip("redis.asyncio")
    from cashews.backends.redis import Redis
    from cashews.backends.redis.client_side import BcastClientSide

    client = SimpleNamespace(
        initialize=AsyncMock(),
        close=AsyncMock(),
        connection_pool=SimpleNamespace(disconnect=AsyncMock()),
    )
    if has_aclose:
        client.aclose = AsyncMock()

    if client_kind == "listener":
        backend = BcastClientSide("redis://localhost:6379")
        backend._listen_client = client
    else:
        backend = Redis("redis://localhost:6379", cluster=client_kind == "cluster")
        monkeypatch.setattr(backend, "_create_client", Mock(return_value=client))
        await backend.init()

    await backend.close()

    if has_aclose:
        client.aclose.assert_awaited_once_with()
        client.close.assert_not_called()
    else:
        client.close.assert_awaited_once_with()

    if client_kind == "cluster":
        client.connection_pool.disconnect.assert_not_called()
    else:
        client.connection_pool.disconnect.assert_awaited_once_with()
    if client_kind == "listener":
        assert backend._listen_client is None
    assert not backend.is_init
