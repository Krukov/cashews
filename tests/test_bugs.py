import asyncio

from cashews import Cache, default_formatter
from cashews.commands import Command


async def test_issue_382():
    cache = Cache()
    cache.setup("mem://")

    @cache(ttl=60, key="item:{item_id}")
    async def get_item(item_id: int):
        return f"item_{item_id}"

    def sync_get_item(item_id: int):
        return asyncio.run(get_item(item_id))

    await asyncio.get_running_loop().run_in_executor(None, sync_get_item, 123)


async def test_control_mixin_cross_context():
    """Test that ControlMixin's ContextVar works across different async contexts.

    This simulates the FastAPI lifespan pattern where cache.setup() is called in one
    context (lifespan) and cache operations are called in different contexts (HTTP requests).
    """
    cache = Cache()

    # Setup cache in one context (simulating FastAPI lifespan)
    cache.setup("mem://")
    cache.enable()  # This calls self.__disable.get() internally

    @cache(ttl=60, key="test:{value}")
    async def cached_func(value: int):
        return f"result_{value}"

    # Test in a different async context (simulating HTTP request)
    async def test_in_new_context():
        # This should not raise LookupError when checking if cache is enabled/disabled
        result = await cached_func(123)
        assert result == "result_123"

        # Test disable/enable in new context
        cache.disable(Command.SET)
        assert cache.is_disable(Command.SET)

        cache.enable(Command.SET)
        assert cache.is_enable(Command.SET)

        return result

    def sync_runner():
        return asyncio.run(test_in_new_context())

    # Run in executor with new event loop (different context)
    result = await asyncio.get_running_loop().run_in_executor(None, sync_runner)
    assert result == "result_123"


async def test_issue_397_tags_with_nested_attributes():
    """
    Regression test for tags with multiple nested attributes from same object.
    Issue #397: Tags fail when key template uses nested attributes like {data.first}:{data.second}
    Error was: re.error: redefinition of group name 'data' as group 2; was group 1
    """
    cache = Cache()
    cache.setup("mem://")

    class Data:
        def __init__(self, first, second):
            self.first = first
            self.second = second

    # This should NOT raise re.error during decoration
    @cache(ttl="5m", key="f:{data.first}:s:{data.second}", tags=["computed"])
    async def mult(data: Data):
        return data.first * data.second

    result = await mult(Data(3, 5))
    assert result == 15

    # Verify caching works
    cached_result = await mult(Data(3, 5))
    assert cached_result == 15

    # Verify tag deletion works
    await cache.delete_tags("computed")


async def test_issue_429():
    cache = Cache()
    cache.setup("mem://")

    @default_formatter.register("sorted_elements_hang", preformat=False)
    def sorted_elements_hang(value):  # noqa: ANN001
        return str(sorted(set(value)))

    @cache(ttl="1h", key="hang:{ids:sorted_elements_hang}", tags=["demo_table"])
    async def load_hang(ids: list[int]) -> dict[int, str]:
        return {i: f"v{i}" for i in ids}

    await load_hang([1, 2, 3])


async def test_issue_422():
    cache = Cache()
    cache.setup("mem://")

    class A:
        @staticmethod
        @cache(ttl="15d")
        async def test(a):
            return "A"

    class B:
        @staticmethod
        @cache(ttl="15d")
        async def test(a):
            return "B"

    assert await A.test(0) != await B.test(0)


async def test_issue_456_redis_pool_disconnected_once():
    """Ensure Redis connection pools are disconnected exactly once on shutdown."""
    from unittest.mock import AsyncMock

    from cashews.backends.redis.backend import _Redis
    from cashews.backends.redis.client_side import BcastClientSide

    # Modern redis-py path: client created via from_pool owns the pool
    backend = _Redis("redis://localhost:6379")
    client = backend._create_client(**backend._kwargs)
    assert getattr(client, "auto_close_connection_pool", False) is True
    disconnect_spy = AsyncMock(wraps=client.connection_pool.disconnect)
    client.connection_pool.disconnect = disconnect_spy
    backend._client = client
    backend._Redis__is_init = True

    await backend.close()
    assert disconnect_spy.await_count == 1

    # Legacy construction path (connection_pool passed directly, auto_close_connection_pool=False)
    legacy_backend = _Redis("redis://localhost:6379")
    pool = legacy_backend._pool_class.from_url("redis://localhost:6379", **legacy_backend._kwargs)
    legacy_client = legacy_backend._client_class(connection_pool=pool)
    assert getattr(legacy_client, "auto_close_connection_pool", False) is False
    legacy_disconnect_spy = AsyncMock(wraps=pool.disconnect)
    pool.disconnect = legacy_disconnect_spy
    legacy_backend._client = legacy_client
    legacy_backend._Redis__is_init = True

    await legacy_backend.close()
    assert legacy_disconnect_spy.await_count == 1

    # Client-side listener client also disconnects its pool exactly once
    bcast = BcastClientSide("redis://localhost:6379")
    await bcast._local_cache.init()
    await bcast._recently_update.init()
    main_client = bcast._create_client(**bcast._kwargs)
    listen_client = bcast._create_client(**bcast._kwargs)
    main_disconnect = AsyncMock(wraps=main_client.connection_pool.disconnect)
    listen_disconnect = AsyncMock(wraps=listen_client.connection_pool.disconnect)
    main_client.connection_pool.disconnect = main_disconnect
    listen_client.connection_pool.disconnect = listen_disconnect
    bcast._client = main_client
    bcast._Redis__is_init = True
    bcast._listen_client = listen_client

    await bcast.close()
    assert main_disconnect.await_count == 1
    assert listen_disconnect.await_count == 1
