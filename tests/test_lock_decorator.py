import asyncio
import importlib
from unittest.mock import ANY, AsyncMock, Mock

import pytest

from cashews import Cache, decorators
from cashews.backends.memory import Memory
from cashews.key import get_cache_key as _orig_get_cache_key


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


def _spy_get_cache_key(monkeypatch):
    rendered = []

    def spy(*args, **kwargs):
        result = _orig_get_cache_key(*args, **kwargs)
        rendered.append(result)
        return result

    locked_module = importlib.import_module("cashews.decorators.locked")
    simple_module = importlib.import_module("cashews.decorators.cache.simple")
    monkeypatch.setattr("cashews.key.get_cache_key", spy)
    monkeypatch.setattr(locked_module, "get_cache_key", spy)
    monkeypatch.setattr(simple_module, "get_cache_key", spy)
    return rendered


@pytest.mark.parametrize("protected", (True, False))
async def test_locked_and_cache_stacked_same_template_renders_once(cache, target, monkeypatch, protected):
    rendered = _spy_get_cache_key(monkeypatch)
    calls = Mock()

    @cache.locked(ttl=5, key="test:{item}")
    @cache(ttl=5, key="test:{item}", protected=protected)
    async def func(item):
        calls(item)
        return f"val:{item}"

    assert await func(42) == "val:42"
    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="locked:test:42", value=ANY, expire=5)
    target.set.assert_called_once_with(key="test:42", value="val:42", expire=5, exist=None)

    rendered.clear()
    target.reset_mock()

    assert await func(42) == "val:42"
    assert rendered == ["test:42"]
    assert calls.call_count == 1
    target.set_lock.assert_called_once_with(key="locked:test:42", value=ANY, expire=5)
    target.get.assert_called_once_with(key="test:42", default=ANY)
    target.set.assert_not_called()


async def test_locked_and_cache_custom_templates_unchanged(cache, target, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)

    @cache.locked(ttl=5, key="custom_lock:{item}")
    @cache(ttl=5, key="test:{item}", protected=False)
    async def func(item):
        return f"val:{item}"

    assert await func(42) == "val:42"
    assert rendered == ["locked:custom_lock:42", "test:42"]
    target.set_lock.assert_called_once_with(key="locked:custom_lock:42", value=ANY, expire=5)
    target.set.assert_called_once_with(key="test:42", value="val:42", expire=5, exist=None)


async def test_thunder_locked_cache_memory_stack_counts_and_distinct_keys(monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)
    backend = Memory()
    await backend.init()
    wrapped_backend = Mock(wraps=backend, is_full_disable=False)
    local_cache = Cache()
    local_cache._add_backend(wrapped_backend)
    calls = []

    try:

        @decorators.thunder_protection(key="test:{base_key}")
        @decorators.locked(local_cache, ttl=5, key="test:{base_key}")
        @decorators.cache(local_cache, ttl=5, key="test:{base_key}")
        async def func(base_key):
            calls.append(base_key)
            await asyncio.sleep(0.01)
            return f"val:{base_key}"

        assert await func(base_key=42) == "val:42"
        assert rendered == ["test:42"]
        assert calls == [42]
        wrapped_backend.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)
        wrapped_backend.set.assert_called_once_with(key="test:42", value="val:42", expire=5, exist=None)

        rendered.clear()
        wrapped_backend.reset_mock()

        assert await func(base_key=42) == "val:42"
        assert rendered == ["test:42"]
        assert calls == [42]
        wrapped_backend.set_lock.assert_called_once_with(key="lock:test:42", value=ANY, expire=5)

        rendered.clear()
        calls.clear()
        same_results = await asyncio.gather(*(func(base_key=77) for _ in range(4)))
        assert same_results == ["val:77"] * 4
        assert calls == [77]
        assert rendered == ["test:77"] * 4

        rendered.clear()
        calls.clear()
        results = await asyncio.gather(*(func(base_key=i) for i in range(4)))
        assert results == [f"val:{i}" for i in range(4)]
        assert sorted(calls) == [0, 1, 2, 3]
        assert sorted(rendered) == [f"test:{i}" for i in range(4)]

        rendered.clear()

        @decorators.thunder_protection(key="tp:{item}")
        @decorators.locked(wrapped_backend, ttl=5, key="lk:{item}")
        async def mismatched(item):
            return item

        assert await mismatched(9) == 9
        assert rendered == ["tp:9", "lock:lk:9"]
    finally:
        await backend.close()


async def test_locked_and_thunder_support_mocks_and_falsy_prefix(cache, target, monkeypatch):
    rendered = _spy_get_cache_key(monkeypatch)

    async_mock = AsyncMock(return_value="from-async-mock")
    locked_async = cache.locked(ttl=5, key="mock:async")(async_mock)
    assert await locked_async() == "from-async-mock"
    async_mock.assert_awaited_once()
    target.set_lock.assert_called_once_with(key="locked:mock:async", value=ANY, expire=5)

    target.reset_mock()
    rendered.clear()

    async def _impl():
        return "from-mock"

    plain_mock = Mock(side_effect=_impl)
    thunder_mock = decorators.thunder_protection(key="mock:plain")(plain_mock)
    assert await thunder_mock() == "from-mock"
    plain_mock.assert_called_once()
    assert rendered == ["mock:plain"]

    async def malformed_attr_func():
        return "malformed"

    malformed_attr_func._cashews_shared_key = ("not-a-weakref", "mock:bad", lambda *_: None)
    assert await decorators.thunder_protection(key="mock:bad")(malformed_attr_func)() == "malformed"

    class _SlottedDynamicAttrCallable:
        __slots__ = ()

        def __getattr__(self, name):
            if name.startswith("__") and name.endswith("__"):
                raise AttributeError(name)
            return object()

        async def __call__(self):
            return "from-slotted"

    assert await decorators.thunder_protection(key="mock:slotted")(_SlottedDynamicAttrCallable())() == "from-slotted"

    target.reset_mock()
    rendered.clear()

    @cache.locked(ttl=5, key="test:{item}", prefix=None)
    @cache(ttl=5, key="test:{item}", prefix="val", protected=False)
    async def none_prefix_func(item):
        return f"val:{item}"

    assert await none_prefix_func(42) == "val:42"
    assert rendered == ["test:42"]
    target.set_lock.assert_called_once_with(key="test:42", value=ANY, expire=5)
    target.set.assert_called_once_with(key="val:test:42", value="val:42", expire=5, exist=None)
