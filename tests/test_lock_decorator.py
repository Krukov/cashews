import asyncio
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cashews import Cache, decorators
from cashews.backends.memory import Memory
from cashews.exceptions import LockedError
from cashews.serialize import Serializer


async def test_lock_cache_parallel(cache):
    mock = Mock()

    @cache.locked(key="key", wait=False, ttl=10)
    async def func():
        await asyncio.sleep(0.1)
        mock()

    for _ in range(2):
        await asyncio.gather(*[func() for _ in range(10)], return_exceptions=True)

    assert mock.call_count == 2


async def test_lock_cache_parallel_with_ttl(cache):
    mock = Mock()

    @cache.locked(key="key", ttl=1, wait=True)
    async def func():
        await asyncio.sleep(0.01)
        mock()

    for _ in range(2):
        await asyncio.gather(*[func() for _ in range(10)])

    assert mock.call_count == 20


async def test_lock_cache_parallel_check_interval(cache):
    mock = Mock()
    mock_middleware = Mock()

    async def middleware(call, cmd, backend, *args, **kwargs):
        mock_middleware()
        return await call(*args, **kwargs)

    cache.add_middleware(middleware)

    @cache.locked(key="key", ttl=1, wait=True, check_interval=0.05)
    async def func_interval():
        await asyncio.sleep(0.01)
        mock()

    for _ in range(2):
        await asyncio.gather(*[func_interval() for _ in range(2)])

    assert mock.call_count == 4
    assert mock_middleware.call_count == 12


async def test_lock_cache_iterator(cache):
    mock = Mock()
    chunks = range(10)

    @cache.locked(key="key", ttl=10)
    async def func():
        for chunk in chunks:
            mock()
            await asyncio.sleep(0)
            yield chunk

    async for _ in func():
        pass
    assert mock.call_count == 10


async def test_lock_cache_broken_backend():
    class BrokenMemoryBackend(Memory):
        async def ping(self, message=None) -> bytes:
            raise Exception("broken")

    backend = Mock(wraps=BrokenMemoryBackend())

    @decorators.locked(backend, key="key")
    async def func(resp=b"ok"):
        await asyncio.sleep(0.01)
        return resp

    with pytest.raises(Exception):
        await asyncio.gather(*[func() for _ in range(10)])


async def test_thunder_protection():
    mock = Mock()

    @decorators.thunder_protection(key="key")
    async def func(resp=b"ok"):
        await asyncio.sleep(0.01)
        mock()
        return resp

    for _ in range(2):
        await asyncio.gather(*[func() for _ in range(10)])

    assert mock.call_count == 2


async def test_expired_memory_lock_does_not_release_new_owner(monkeypatch):
    now = 100.0
    monkeypatch.setattr("cashews.backends.memory.time", SimpleNamespace(time=lambda: now))
    cache = Cache()
    cache.setup("mem://?check_interval=0")
    try:
        async with AsyncExitStack() as expired:
            await expired.enter_async_context(cache.lock("lock", expire=1, wait=False))
            now += 2
            async with cache.lock("lock", expire=10, wait=False):
                await expired.aclose()
                assert await cache.is_locked("lock")
                with pytest.raises(LockedError):
                    async with cache.lock("lock", expire=10, wait=False):
                        pytest.fail("A third caller should not acquire the replacement lock")
            assert not await cache.is_locked("lock")
    finally:
        await cache.close()


async def test_memory_unlock_with_wrong_value():
    cache = Cache()
    cache.setup("mem://?check_interval=0")
    try:
        assert await cache.set_lock("lock", "owner", expire=10)
        assert not await cache.unlock("lock", "non-owner")
        assert await cache.is_locked("lock")
        assert await cache.unlock("lock", "owner")
        assert not await cache.unlock("lock", "owner")
    finally:
        await cache.close()


async def test_memory_unlock_does_not_remove_replacement_during_decode(monkeypatch):
    now = 100.0
    monkeypatch.setattr("cashews.backends.memory.time", SimpleNamespace(time=lambda: now))
    decoding = asyncio.Event()
    resume_decode = asyncio.Event()

    class WaitingSerializer(Serializer):
        async def decode(self, backend, key, value, default):
            if value == "old":
                decoding.set()
                await resume_decode.wait()
            return await super().decode(backend, key, value, default)

    backend = Memory(check_interval=0, serializer=WaitingSerializer())
    assert await backend.set_lock("lock", "old", expire=1)
    unlock_task = asyncio.create_task(backend.unlock("lock", "old"))
    try:
        await asyncio.sleep(0)
        assert decoding.is_set()
        now += 2
        assert await backend.set_lock("lock", "new", expire=10)
    finally:
        resume_decode.set()
        unlock_result = await unlock_task
    assert not unlock_result
    assert await backend.is_locked("lock")
    assert await backend.unlock("lock", "new")
